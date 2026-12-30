"""Observable event-maker scheduling and lifecycle checks without network IO."""
import asyncio
from collections import defaultdict
from decimal import Decimal as D
from types import SimpleNamespace as NS
import time
import unittest
from unittest.mock import AsyncMock, Mock, patch

from event_maker import EventMaker
from gui_strategies import Context, MutationUncertain, QuoteRejected, validate_settings, pause_job, resume_job, cancel_all_job


class MakerHarness:
    """Only execution reports change the authoritative fake order state."""
    def __init__(self, symbols=('aaa_usdt', 'bbb_usdt'), tick='.1', bands=None, capacity=10000, max_in_flight=32):
        self.symbols = list(symbols)
        self.settings = validate_settings(dict(
            symbols=self.symbols, max_open_orders=capacity, max_in_flight=max_in_flight, duration_seconds=60,
            max_filled_quote='1000000000', max_mid_move_bps='300',
            bands=bands or [dict(percent=p, bid_target=t, ask_target=t)
                            for p, t in [('0.5', '100'), ('1', '200'), ('2', '300')]]))
        self.refs = {s:D(100) for s in self.symbols}
        markets = {s:NS(symbol=s, market_id=s, tick=D(tick), lot=D('.01'),
                        min_notional=D(1), reserve_fee_bps=D(0), paused=False,
                        base_token=s.split('_')[0], quote_token='usdt') for s in self.symbols}
        self.job = dict(id='job', name='Test grid', settings=self.settings, status='running',
                        cycles=0, depth={}, message='Starting')
        self.service = NS(
            fix=NS(markets=markets, sub_names={'gui':'subscription'}, failure=None,
                   cfg={'max_application_messages_per_second':4}),
            # An acknowledged subscribed empty book remains valid without updates.
            books={s:NS(updated=time.monotonic()-60, bids={}, asks={}) for s in self.symbols},
            book_errors={}, orders={}, jobs={'job':self.job}, job_tasks={}, operations={},
            stop_events={'job':asyncio.Event()}, urgent_markets=set(), dirty_orders=defaultdict(set),
            prices=NS(get=lambda symbol,*args:self.refs[symbol],
                      row=lambda symbol,*args:dict(price=str(self.refs[symbol]), eligible=True,
                                                  provider='Test external source', status='ready'),
                      refresh=AsyncMock(), allow_daily_reference=False),
            funds=NS(available=Mock(return_value=D('1000000000000')), refresh=AsyncMock(), tokens={}),
            refresh_orders=AsyncMock(), command=AsyncMock(), require_connected=Mock(),
            save=Mock(), log=Mock())
        self.service.open_orders = self.open_orders
        self.context = Context(self.service, self.job)
        self.maker = EventMaker(self.context, self.settings)
        self.maker.execute = self.execute
        self.calls = []
        self.sequence = 0
        self.failure = None
        self.task = None

    def open_orders(self, owner=None):
        return [o for o in self.service.orders.values()
                if o['status'] not in ('2','4','8','C') and o.get('listed_open', True)
                and (owner is None or o['owner']==owner)]

    def signal(self, order):
        self.service.dirty_orders[order['symbol']].add(order['order_id'])
        self.service.urgent_markets.add(order['symbol'])
        self.service.maker_wakeup.set()

    async def execute(self, kind, payload):
        self.calls.append((kind, dict(payload)))
        # Yield while an ACK is in flight so lifecycle requests can race it.
        await asyncio.sleep(0)
        if self.failure:
            raise self.failure
        return self.acknowledge(kind, payload)

    def acknowledge(self, kind, payload):
        if kind == 'order':
            self.sequence += 1
            order = dict(payload, order_id='order-'+str(self.sequence), owner='job',
                         side='1' if payload['side']=='buy' else '2', status='0',
                         leaves=payload['quantity'], filled='0', listed_open=True)
            self.service.orders[order['order_id']] = order
        elif kind == 'cancel':
            order = self.service.orders[payload['order_id']]
            order.update(status='4', leaves='0', listed_open=False)
            self.signal(order)
        else:
            raise AssertionError('Unexpected mutation: '+kind)
        return {'status':'completed', 'phase':'acknowledged', 'ack_ms':1}

    def fill(self, order_id, quantity=None):
        order = self.service.orders[order_id]
        quantity = D(order['leaves']) if quantity is None else D(quantity)
        leaves = D(order['leaves'])-quantity
        assert leaves >= 0
        order.update(leaves=str(leaves), filled=str(D(order['filled'])+quantity),
                     avg_price=order['price'], status='2' if leaves==0 else '1', listed_open=leaves>0)
        self.signal(order)

    async def turn(self):
        symbol, urgent = self.maker.choose_market()
        before = len(self.calls)
        result = await self.maker.market_turn(symbol, urgent)
        # Existing planner/fairness tests inspect settled turns. Pipeline tests
        # call market_turn/run directly and control response timing separately.
        await self.maker.drain()
        assert len(self.calls)-before <= 1, 'A scheduler turn must perform at most one mutation'
        return symbol, urgent, result

    def start(self):
        self.task = asyncio.create_task(self.maker.run())
        self.service.job_tasks['job'] = self.task
        return self.task

    async def stop(self):
        if self.task and not self.task.done():
            self.context.stop.set()
            self.service.maker_wakeup.set()
            await asyncio.wait_for(self.task, 1)

    async def until(self, predicate):
        for _ in range(1000):
            if predicate(): return
            if self.task and self.task.done():
                await self.task
                raise AssertionError('Maker ended before the expected observation')
            await asyncio.sleep(0)
        raise AssertionError('Expected scheduler observation was not reached')


class DeferredHarness(MakerHarness):
    """Wire requests are recorded immediately; each response is released by its test."""
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.responses = []

    async def execute(self, kind, payload):
        self.calls.append((kind, dict(payload)))
        response = asyncio.get_running_loop().create_future()
        self.responses.append(response)
        await response
        return self.acknowledge(kind, payload)

    async def stop(self):
        self.context.stop.set()
        self.service.maker_wakeup.set()
        for response in self.responses:
            if not response.done():response.set_result(None)
        if self.task and not self.task.done():
            await asyncio.wait_for(self.task, 1)
        else:
            await self.maker.drain(raise_errors=False)


class CancelResultHarness(MakerHarness):
    """Exercise real strategy action handling of classified dispatch outcomes."""
    def __init__(self, terminal_confirmed):
        super().__init__()
        self.terminal_confirmed = terminal_confirmed
        self.service.tasks = {}
        self.service.enqueue = self.enqueue
        self.maker.execute = EventMaker.execute.__get__(self.maker, EventMaker)

    def enqueue(self, request_id, kind, payload, job_id=None):
        operation = dict(id=request_id, kind=kind, payload=dict(payload), job_id=job_id,
                         status='running', phase='sending')
        self.service.operations[request_id] = operation
        self.service.tasks[request_id] = asyncio.create_task(self.perform(operation))
        return operation

    async def perform(self, operation):
        kind, payload = operation['kind'], operation['payload']
        self.calls.append((kind, dict(payload)))
        await asyncio.sleep(0)
        if kind == 'cancel':
            # The backend retains the original reject and latency even when a
            # matching authoritative terminal report makes cancellation a no-op.
            operation.update(fix_response=dict(type='9', text='already_closed',
                             order_id=payload['order_id']), ack_ms=0.5)
            if self.terminal_confirmed:
                self.fill(payload['order_id'])
                operation.update(status='completed', phase='already_terminal',
                                 result=dict(already_terminal=True))
            else:
                operation.update(status='unknown', phase='confirming',
                                 error='already_closed without confirmed terminal state')
        else:
            self.acknowledge(kind, payload)
            operation.update(status='completed', phase='acknowledged', ack_ms=1)


class EventMakerTests(unittest.IsolatedAsyncioTestCase):
    @staticmethod
    def live_crossing_guard(h):
        def crosses(symbol, side, price):
            return any(row['symbol']==symbol and
                ((side=='buy' and row['side']=='2' and price>=D(row['price'])) or
                 (side=='sell' and row['side']=='1' and price<=D(row['price'])))
                for row in h.open_orders())
        h.service.crossing_own_order = Mock(side_effect=crosses)

    async def test_first_quote_does_not_wait_for_review_timer_after_recent_boot(self):
        h = MakerHarness()
        with patch('event_maker.time.monotonic', return_value=1):
            h.start()
            try:
                await h.until(lambda:bool(h.open_orders('job')))
                self.assertGreaterEqual(len(h.calls), 1)
                self.assertLessEqual(h.job['peak_in_flight'], h.settings['max_in_flight'])
            finally:
                await h.stop()

    async def test_one_mutation_turns_are_fair_and_do_not_poll_account_orders(self):
        h = MakerHarness(('aaa_usdt','bbb_usdt','ccc_usdt'))
        h.maker.review()
        selected = [(await h.turn())[0] for _ in range(6)]
        self.assertEqual(selected, h.symbols*2)
        self.assertEqual([p['symbol'] for kind,p in h.calls], h.symbols*2)
        self.assertEqual(len(h.open_orders('job')), 6)
        h.service.refresh_orders.assert_not_awaited()
        h.service.command.assert_not_awaited()
        h.service.prices.refresh.assert_not_awaited()
        h.service.funds.refresh.assert_not_awaited()

    async def test_partial_fill_repairs_its_exact_tick_before_unrelated_initial_grid(self):
        h = MakerHarness()
        h.maker.review(); await h.turn()
        original = h.open_orders('job')[0]
        original_price, original_side = original['price'], original['side']
        h.fill(original['order_id'], D(original['leaves'])/2)
        symbol, urgent, _ = await h.turn()
        self.assertEqual(symbol, 'aaa_usdt'); self.assertTrue(urgent)
        self.assertEqual(h.calls[-1][1]['price'], original_price)
        self.assertEqual(h.calls[-1][1]['side'], 'buy' if original_side=='1' else 'sell')
        target = D(h.maker.states[symbol]['plan'].quote_at(original_side, original_price)['quantity'])
        actual = sum((D(o['leaves']) for o in h.open_orders('job')
                      if o['symbol']==symbol and o['price']==original_price and o['side']==original_side), D(0))
        self.assertGreaterEqual(actual, target)
        self.assertFalse(any(o['symbol']=='bbb_usdt' for o in h.open_orders('job')))

    async def test_two_filled_ticks_are_both_repaired_without_reference_change(self):
        h = MakerHarness()
        h.maker.review()
        await h.maker.market_turn('aaa_usdt'); await h.maker.market_turn('aaa_usdt')
        await h.maker.drain()
        original = list(h.open_orders('job'))
        self.assertEqual(len({(o['side'],o['price']) for o in original}), 2)
        for order in original: h.fill(order['order_id'])
        for _ in range(2):
            symbol, urgent, _ = await h.turn()
            self.assertEqual(symbol, 'aaa_usdt'); self.assertTrue(urgent)
        replacements = {(o['side'],o['price']) for o in h.open_orders('job')}
        self.assertTrue({(o['side'],o['price']) for o in original}.issubset(replacements))
        self.assertEqual(h.refs['aaa_usdt'], D(100))
        self.assertFalse(h.service.dirty_orders['aaa_usdt'])

    async def test_small_reference_move_keeps_valid_orders_and_progresses_outward(self):
        h = MakerHarness(('aaa_usdt',))
        h.maker.review()
        for _ in range(8): await h.turn()
        original = {o['order_id'] for o in h.open_orders('job')}
        frontiers = dict(h.maker.states['aaa_usdt']['frontiers'])
        h.refs['aaa_usdt'] = D('100.01')
        h.maker.review()
        before = len(h.calls)
        for _ in range(8): await h.turn()
        new_calls = h.calls[before:]
        self.assertFalse(any(kind=='cancel' for kind,p in new_calls))
        self.assertTrue(original.issubset({o['order_id'] for o in h.open_orders('job')}))
        self.assertTrue(any(kind=='order' and p['side']=='buy' and D(p['price'])<frontiers['buy'] for kind,p in new_calls))
        self.assertTrue(any(kind=='order' and p['side']=='sell' and D(p['price'])>frontiers['sell'] for kind,p in new_calls))

    async def test_empty_subscribed_market_and_impossible_inner_band_keep_outer_ticks(self):
        bands = [dict(percent=p,bid_target=t,ask_target=t) for p,t in [('0.1','10'),('0.5','50'),('2','100')]]
        h = MakerHarness(('aaa_usdt',), tick='1', bands=bands)
        h.maker.review()
        plan = h.maker.states['aaa_usdt']['plan']
        self.assertEqual(plan.count, 4)
        self.assertFalse(plan.bands[0]['bid_met'])
        self.assertTrue(plan.bands[-1]['bid_met'])
        for _ in range(4): await h.turn()
        self.assertEqual({D(o['price']) for o in h.open_orders('job')}, {D(98),D(99),D(101),D(102)})
        self.assertFalse(h.service.books['aaa_usdt'].bids)
        self.assertFalse(h.service.books['aaa_usdt'].asks)

    async def test_adapter_error_recovers_recorded_unknown_operation_before_retrying(self):
        h = MakerHarness(('aaa_usdt',), max_in_flight=1)
        h.maker.review()
        operation = dict(id='unknown-adapter', job_id='job', kind='order', status='unknown', phase='sending',
                         payload=dict(symbol='aaa_usdt'))
        h.service.operations[operation['id']] = operation
        h.service._unresolved = {operation['id']}
        h.failure = RuntimeError('Unknown OE outcome: reconcile before retrying')
        h.start()
        try:
            await h.until(lambda:bool(h.maker.states['aaa_usdt']['blocked_operations']))
            await h.maker.drain()
            count = len(h.calls)
            for _ in range(20):await asyncio.sleep(0)
            self.assertEqual(len(h.calls), count)
            self.assertFalse(h.task.done())
            self.assertFalse(h.context.stop.is_set())
            self.assertEqual(h.open_orders('job'), [])
            operation.update(status='completed', phase='reconciled')
            h.failure = None
            h.service.maker_wakeup.set()
            await h.until(lambda:bool(h.open_orders('job')))
            self.assertGreater(len(h.calls), count)
        finally:await h.stop()

    async def test_unsent_enqueue_failure_retries_and_other_market_continues(self):
        h = CancelResultHarness(True)
        enqueue = h.service.enqueue
        failed = False
        def transient_enqueue(request_id, kind, payload, job_id=None):
            nonlocal failed
            if payload.get('symbol')=='aaa_usdt' and not failed:
                failed = True
                raise OSError('Temporary operation storage failure before enqueue')
            return enqueue(request_id, kind, payload, job_id)
        h.service.enqueue = transient_enqueue
        h.maker.review()
        await h.turn()
        await h.turn()
        self.assertTrue(any(o['symbol']=='bbb_usdt' for o in h.open_orders()))
        self.assertFalse(h.maker.states['aaa_usdt']['blocked_operations'])
        self.assertFalse(h.context.stop.is_set())
        h.maker.states['aaa_usdt']['retry_at'] = 0
        await h.turn()
        self.assertTrue(any(o['symbol']=='aaa_usdt' for o in h.open_orders()))

    async def test_cancelled_waiter_keeps_wire_task_and_pause_drains_before_ack(self):
        h = CancelResultHarness(True)
        entered, release = asyncio.Event(), asyncio.Event()
        original = h.perform
        async def delayed(operation):
            entered.set()
            await release.wait()
            await original(operation)
        h.perform = delayed
        h.maker.review()
        await h.maker.market_turn('aaa_usdt')
        await entered.wait()
        waiter = next(iter(h.maker.in_flight))
        backend = next(iter(h.service.tasks.values()))
        waiter.cancel()
        await asyncio.gather(waiter, return_exceptions=True)
        self.assertFalse(backend.done())
        self.assertTrue(h.maker.states['aaa_usdt']['blocked_operations'])
        self.assertFalse(await h.maker.market_turn('aaa_usdt'))
        h.maker.pause.set()
        control = asyncio.create_task(h.maker.controls())
        for _ in range(5):await asyncio.sleep(0)
        self.assertFalse(h.maker.control_ack.is_set())
        self.assertFalse(control.done())
        release.set()
        await h.until(lambda:h.maker.control_ack.is_set())
        h.service.maker_wakeup.set()
        await control
        self.assertEqual(len(h.open_orders()), 1)
        self.assertEqual(h.job['status'], 'paused')
        self.assertTrue(h.maker.market_available('aaa_usdt'))
        self.assertFalse(h.context.stop.is_set())

    async def test_missing_market_metadata_does_not_block_other_market_quotes(self):
        h = MakerHarness()
        market = h.service.fix.markets.pop('aaa_usdt')
        h.maker.review()
        self.assertFalse(await h.maker.market_turn('aaa_usdt'))
        self.assertTrue(await h.maker.market_turn('bbb_usdt'))
        await h.maker.drain()
        self.assertEqual([o['symbol'] for o in h.open_orders()], ['bbb_usdt'])
        h.service.fix.markets['aaa_usdt'] = market
        h.maker.review()
        self.assertTrue(await h.maker.market_turn('aaa_usdt'))
        await h.maker.drain()
        self.assertEqual({o['symbol'] for o in h.open_orders()}, set(h.symbols))

    async def test_large_grid_is_not_blocked_by_removed_profile_order_cap(self):
        h = MakerHarness(tick='.0001', capacity=1)
        h.maker.review()
        self.assertGreater(h.maker.total_desired, 10000)
        self.assertNotIn('max_open_orders', h.settings)
        for _ in range(6): self.assertTrue((await h.turn())[2])
        self.assertEqual(len(h.calls), 6)
        self.assertEqual({p['symbol'] for kind,p in h.calls}, set(h.symbols))

    async def test_pause_retains_orders_and_resume_continues_same_run(self):
        h = MakerHarness()
        h.maker.review()
        h.start(); self.addAsyncCleanup(h.stop)
        await h.until(lambda:len(h.open_orders('job'))>=2)
        result = await asyncio.wait_for(pause_job(h.service, 'job'), 1)
        self.assertEqual(result['status'], 'paused')
        retained = {o['order_id'] for o in h.open_orders('job')}
        self.assertTrue(retained)
        count = len(h.calls)
        for _ in range(10): await asyncio.sleep(0)
        self.assertEqual(len(h.calls), count)
        self.assertEqual({o['order_id'] for o in h.open_orders('job')}, retained)
        await asyncio.wait_for(resume_job(h.service, 'job'), 1)
        await h.until(lambda:len(h.calls)>count)
        self.assertEqual(h.job['id'], 'job')
        self.assertTrue(retained.issubset({o['order_id'] for o in h.open_orders('job')}))

    async def test_cancel_all_drains_only_owned_orders_and_remains_paused(self):
        h = MakerHarness()
        h.service.orders['manual'] = dict(order_id='manual',owner='manual',symbol='aaa_usdt',
            side='1',price='50',quantity='1',leaves='1',filled='0',status='0',listed_open=True)
        h.maker.review()
        h.start(); self.addAsyncCleanup(h.stop)
        await h.until(lambda:len(h.open_orders('job'))>=3)
        result = await asyncio.wait_for(cancel_all_job(h.service, 'job'), 1)
        self.assertEqual(result['status'], 'paused')
        self.assertEqual(h.open_orders('job'), [])
        self.assertEqual(h.service.orders['manual']['status'], '0')
        cancels = [p['order_id'] for kind,p in h.calls if kind=='cancel']
        self.assertTrue(cancels); self.assertNotIn('manual', cancels)
        h.service.refresh_orders.assert_awaited_once()
        count = len(h.calls)
        for _ in range(10): await asyncio.sleep(0)
        self.assertEqual(len(h.calls), count)
        self.assertTrue(h.service.pause_events['job'].is_set())

    async def test_window_sends_multiple_requests_before_first_ack_and_handles_out_of_order(self):
        h = DeferredHarness(max_in_flight=3)
        h.start(); self.addAsyncCleanup(h.stop)
        await h.until(lambda:len(h.responses)==3)
        self.assertEqual(h.open_orders('job'), [])
        self.assertEqual(h.job['in_flight_count'], 3)
        self.assertEqual(h.job['peak_in_flight'], 3)
        self.assertEqual([p['symbol'] for kind,p in h.calls], ['aaa_usdt','bbb_usdt','aaa_usdt'])
        for _ in range(20):await asyncio.sleep(0)
        self.assertEqual(len(h.calls), 3)
        second_payload = h.calls[1][1]
        h.responses[1].set_result(None)
        await h.until(lambda:len(h.responses)==4)
        self.assertEqual(len(h.open_orders('job')), 1)
        acknowledged = h.open_orders('job')[0]
        self.assertEqual(acknowledged['symbol'], second_payload['symbol'])
        self.assertEqual(acknowledged['price'], second_payload['price'])
        self.assertEqual(h.job['in_flight_count'], 3)
        self.assertEqual(h.job['peak_in_flight'], 3)

    async def test_pending_ticks_survive_replans_and_dirty_events_without_duplicate_submission(self):
        h = DeferredHarness(('aaa_usdt',), max_in_flight=4)
        self.addAsyncCleanup(h.stop)
        h.maker.review()
        for _ in range(4):
            await h.maker.market_turn('aaa_usdt', urgent=True)
        await h.until(lambda:len(h.responses)==4)
        h.refs['aaa_usdt'] = D('100.001'); h.maker.review()
        for _ in range(20):
            self.assertFalse(await h.maker.market_turn('aaa_usdt', urgent=True))
        keys = [(p['symbol'],p['side'],D(p['price'])) for kind,p in h.calls]
        self.assertEqual(len(keys), len(set(keys)))
        self.assertEqual(len(h.maker.pending_quantities), 4)
        for response in reversed(h.responses):response.set_result(None)
        await h.maker.drain()
        self.assertEqual(h.maker.pending_quantities, {})
        self.assertEqual(h.job['in_flight_count'], 0)
        self.assertEqual(len(h.open_orders('job')), 4)

    async def test_second_partial_fill_only_adds_quantity_missing_beyond_pending_repair(self):
        h = DeferredHarness(('aaa_usdt',), max_in_flight=3)
        self.addAsyncCleanup(h.stop)
        h.maker.review(); await h.maker.market_turn('aaa_usdt')
        await h.until(lambda:len(h.responses)==1)
        h.responses[0].set_result(None); await h.maker.drain()
        original = h.open_orders('job')[0]
        target = D(h.maker.states['aaa_usdt']['plan'].quote_at(original['side'], original['price'])['quantity'])
        h.fill(original['order_id'], D('.1'))
        await h.maker.market_turn('aaa_usdt', urgent=True)
        await h.until(lambda:len(h.responses)==2)
        h.fill(original['order_id'])
        await h.maker.market_turn('aaa_usdt', urgent=True)
        await h.until(lambda:len(h.responses)==3)
        key = 'aaa_usdt', 'buy', D(original['price'])
        self.assertEqual(h.maker.pending_quantities[key], target)
        h.signal(original)
        await h.maker.market_turn('aaa_usdt', urgent=True)
        await asyncio.sleep(0)
        repairs = [p for kind,p in h.calls[1:] if p['side']=='buy' and p['price']==original['price']]
        self.assertEqual(len(repairs), 2)
        self.assertEqual(sum(D(p['quantity']) for p in repairs), target)

    async def test_pause_ack_waits_for_every_in_flight_request_and_stops_new_launches(self):
        h = DeferredHarness(max_in_flight=3)
        h.start(); self.addAsyncCleanup(h.stop)
        await h.until(lambda:len(h.responses)==3)
        pause = asyncio.create_task(pause_job(h.service, 'job'))
        await h.until(lambda:h.service.pause_events['job'].is_set())
        for _ in range(10):await asyncio.sleep(0)
        self.assertFalse(pause.done()); self.assertEqual(len(h.calls), 3)
        h.responses[2].set_result(None)
        for _ in range(10):await asyncio.sleep(0)
        self.assertFalse(pause.done())
        h.responses[0].set_result(None); h.responses[1].set_result(None)
        result = await asyncio.wait_for(pause, 1)
        self.assertEqual(result['status'], 'paused')
        self.assertEqual(h.job['in_flight_count'], 0)
        self.assertEqual(len(h.open_orders('job')), 3)
        for _ in range(20):await asyncio.sleep(0)
        self.assertEqual(len(h.calls), 3)

    async def test_stop_drains_outstanding_acks_before_returning_to_owner_cleanup(self):
        h = DeferredHarness(max_in_flight=3)
        h.start(); self.addAsyncCleanup(h.stop)
        await h.until(lambda:len(h.responses)==3)
        h.context.stop.set(); h.service.maker_wakeup.set()
        for _ in range(10):await asyncio.sleep(0)
        self.assertFalse(h.task.done())
        h.responses[1].set_result(None)
        for _ in range(10):await asyncio.sleep(0)
        self.assertFalse(h.task.done())
        h.responses[0].set_result(None); h.responses[2].set_result(None)
        await asyncio.wait_for(h.task, 1)
        self.assertEqual(h.job['in_flight_count'], 0)
        self.assertEqual(h.maker.pending_quantities, {})
        self.assertEqual(len(h.open_orders('job')), 3)
        self.assertEqual(len(h.calls), 3)

    async def test_unknown_market_waits_for_reconciliation_while_other_market_keeps_quoting(self):
        h = DeferredHarness(max_in_flight=3)
        h.start(); self.addAsyncCleanup(h.stop)
        await h.until(lambda:len(h.responses)==3)
        operation = dict(id='uncertain', status='unknown', phase='sending', kind='order',
                         job_id='job', payload=h.calls[0][1])
        h.service.operations[operation['id']] = operation
        h.responses[0].set_exception(MutationUncertain('Unknown OE outcome', operation))
        await h.until(lambda:bool(h.maker.states['aaa_usdt']['blocked_operations']))
        await h.until(lambda:len(h.responses)==4)
        self.assertFalse(h.task.done())
        self.assertFalse(h.context.stop.is_set())
        self.assertEqual(h.calls[3][1]['symbol'], 'bbb_usdt')
        self.assertEqual(sum(payload['symbol']=='aaa_usdt' for kind,payload in h.calls), 2)
        operation.update(status='completed', phase='reconciled')
        before = len(h.calls)
        for response in h.responses:
            if not response.done():response.set_result(None)
        h.service.maker_wakeup.set()
        await h.until(lambda:any(payload['symbol']=='aaa_usdt' for kind,payload in h.calls[before:]))
        repaired = next(payload for kind,payload in h.calls[before:] if payload['symbol']=='aaa_usdt')
        self.assertEqual((repaired['side'], repaired['price']), (h.calls[0][1]['side'], h.calls[0][1]['price']))
        self.assertFalse(h.maker.states['aaa_usdt']['blocked_operations'])
        self.assertFalse(h.context.stop.is_set())

    async def test_cancel_all_pipelines_distinct_owned_orders_and_verifies_after_all_acks(self):
        h = DeferredHarness(('aaa_usdt',), max_in_flight=2)
        for index, price in enumerate(('99.9','100.1')):
            h.acknowledge('order', dict(symbol='aaa_usdt', side='buy' if index==0 else 'sell',
                                      price=price, quantity='1'))
        h.service.pause_events['job'].set()
        h.start(); self.addAsyncCleanup(h.stop)
        await h.until(lambda:h.job['status']=='paused')
        cancel = asyncio.create_task(cancel_all_job(h.service, 'job'))
        await h.until(lambda:len(h.responses)==2)
        self.assertEqual({kind for kind,p in h.calls}, {'cancel'})
        self.assertEqual(len(h.maker.pending_cancels), 2)
        self.assertEqual(len({p['order_id'] for kind,p in h.calls}), 2)
        self.assertFalse(cancel.done())
        h.service.refresh_orders.assert_not_awaited()
        h.responses[1].set_result(None)
        for _ in range(10):await asyncio.sleep(0)
        self.assertFalse(cancel.done()); self.assertEqual(len(h.calls), 2)
        h.responses[0].set_result(None)
        result = await asyncio.wait_for(cancel, 1)
        self.assertEqual(result['status'], 'paused')
        self.assertEqual(h.open_orders('job'), [])
        self.assertEqual(h.maker.pending_cancels, set())
        h.service.refresh_orders.assert_awaited_once()

    async def test_definitive_reject_backs_off_only_its_market(self):
        h = MakerHarness()
        h.maker.review(); h.failure = QuoteRejected('Post-only rejected')
        await h.maker.market_turn('aaa_usdt'); await h.maker.drain()
        self.assertEqual(h.maker.states['aaa_usdt']['status'], 'blocked')
        self.assertGreater(h.maker.states['aaa_usdt']['retry_at'], time.monotonic())
        self.assertFalse(await h.maker.market_turn('aaa_usdt'))
        h.failure = None
        self.assertTrue(await h.maker.market_turn('bbb_usdt'))
        await h.maker.drain()
        self.assertEqual([p['symbol'] for kind,p in h.calls], ['aaa_usdt','bbb_usdt'])

    async def test_existing_job_over_legacy_fill_limit_starts_both_markets_without_cleanup(self):
        h = MakerHarness()
        # Already-running or restored job settings need not pass validation
        # again before EventMaker sees the historical field.
        h.settings['max_filled_quote'] = '0.01'
        h.acknowledge('order', dict(symbol='aaa_usdt', side='buy', price='99.9', quantity='1'))
        h.fill('order-1')
        self.assertEqual(h.context.filled('aaa_usdt'), D('99.9'))
        h.start()
        try:
            await h.until(lambda:{row['symbol'] for row in h.open_orders('job')}==set(h.symbols))
            self.assertFalse(h.task.done())
            self.assertFalse(h.context.stop.is_set())
            self.assertIsNone(h.maker.fatal_error)
            self.assertTrue(all(kind=='order' for kind, _ in h.calls))
            h.service.refresh_orders.assert_not_awaited()
            self.assertEqual(h.context.filled('aaa_usdt'), D('99.9'))
        finally:
            await h.stop()

    async def test_fills_over_legacy_limit_keep_replenishing_and_other_market_progressing(self):
        h = MakerHarness()
        h.settings['max_filled_quote'] = '1'
        h.start()
        try:
            await h.until(lambda:{row['symbol'] for row in h.open_orders('job')}==set(h.symbols))
            first = next(row for row in h.open_orders('job') if row['symbol']=='aaa_usdt')
            key = first['symbol'], first['side'], first['price']
            target = D(first['leaves'])

            def remaining(tick):
                return sum((D(row['leaves']) for row in h.open_orders('job')
                    if (row['symbol'], row['side'], row['price'])==tick), D(0))

            other_before = sum(payload.get('symbol')=='bbb_usdt' for kind,payload in h.calls if kind=='order')
            h.fill(first['order_id'], '.1')
            self.assertGreater(h.context.filled('aaa_usdt'), D('1'))
            await h.until(lambda:remaining(key)>=target and
                sum(payload.get('symbol')=='bbb_usdt' for kind,payload in h.calls if kind=='order')>other_before)
            partial_notional = h.context.filled('aaa_usdt')
            h.fill(first['order_id'])
            await h.until(lambda:remaining(key)>=target)
            self.assertGreater(h.context.filled('aaa_usdt'), partial_notional)
            second = next(row for row in h.open_orders('job') if row['symbol']=='bbb_usdt')
            second_key = second['symbol'], second['side'], second['price']
            second_target = D(second['leaves'])
            h.fill(second['order_id'])
            await h.until(lambda:remaining(second_key)>=second_target)
            self.assertGreater(h.context.filled('bbb_usdt'), D('1'))
            self.assertFalse(h.task.done())
            self.assertFalse(h.context.stop.is_set())
            self.assertIsNone(h.maker.fatal_error)
            self.assertTrue(all(kind=='order' for kind, _ in h.calls))
            h.service.refresh_orders.assert_not_awaited()
        finally:
            await h.stop()

    async def test_old_duration_and_large_reference_move_do_not_end_the_same_job(self):
        h = MakerHarness(('aaa_usdt',))
        h.settings.update(duration_seconds=0, max_mid_move_bps='0.01')
        h.start()
        try:
            await h.until(lambda:bool(h.open_orders('job')))
            h.refs['aaa_usdt'] = D('110')
            h.service.maker_wakeup.set()
            await h.until(lambda:any(kind=='order' and D(payload.get('planned_reference', '0'))==D('110')
                                     for kind,payload in h.calls))
            self.assertFalse(h.task.done())
            self.assertFalse(h.context.stop.is_set())
            self.assertEqual(h.job['id'], 'job')
        finally:await h.stop()

    async def test_disconnect_waits_pause_works_offline_and_same_job_resumes_after_recovery(self):
        h = MakerHarness()
        h.start()
        try:
            await h.until(lambda:len(h.open_orders('job'))>=2)
            h.service.require_connected.side_effect = ValueError('FIX disconnected')
            h.service.maker_wakeup.set()
            await h.until(lambda:h.job['status']=='waiting' and 'disconnected' in h.job['message'])
            await h.maker.drain()
            sends = len(h.calls)
            for _ in range(10):await asyncio.sleep(0)
            self.assertEqual(len(h.calls), sends)
            self.assertFalse(h.task.done())
            self.assertFalse(h.context.stop.is_set())
            paused = await asyncio.wait_for(pause_job(h.service, 'job'), 1)
            self.assertEqual(paused['status'], 'paused')
            h.service._recovering = True
            h.service.require_connected.side_effect = None
            await asyncio.wait_for(resume_job(h.service, 'job'), 1)
            await h.until(lambda:h.job['status']=='waiting' and 'reconnection' in h.job['message'])
            self.assertEqual(len(h.calls), sends)
            h.service._recovering = False
            h.service.maker_wakeup.set()
            await h.until(lambda:len(h.calls)>sends)
            self.assertFalse(h.task.done())
            self.assertFalse(h.context.stop.is_set())
            self.assertTrue(all(kind=='order' for kind, _ in h.calls))
            h.service.refresh_orders.assert_not_awaited()
        finally:await h.stop()

    async def test_unavailable_reference_waits_only_its_market_then_recovers(self):
        h = MakerHarness()
        unavailable = {'aaa_usdt'}
        def reference(symbol, *args):
            if symbol in unavailable:raise ValueError('Reference temporarily unavailable')
            return h.refs[symbol]
        h.service.prices.get = reference
        h.start()
        try:
            await h.until(lambda:any(row['symbol']=='bbb_usdt' for row in h.open_orders('job')))
            self.assertFalse(any(row['symbol']=='aaa_usdt' for row in h.open_orders('job')))
            self.assertFalse(h.context.stop.is_set())
            unavailable.clear()
            h.service.maker_wakeup.set()
            await h.until(lambda:any(row['symbol']=='aaa_usdt' for row in h.open_orders('job')))
            self.assertFalse(h.task.done())
            self.assertFalse(h.context.stop.is_set())
        finally:await h.stop()

    async def test_reference_outage_keeps_depth_discards_old_cancels_and_recovers_same_reference(self):
        h = MakerHarness()
        for side, price in [('buy','99'), ('sell','101')]:
            h.acknowledge('order', dict(symbol='aaa_usdt', side=side, price=price, quantity='1'))
        original = {row['order_id'] for row in h.open_orders('job')}
        h.maker.review()
        h.refs['aaa_usdt'] = D(110)
        h.maker.review()
        self.assertEqual(set(h.maker.states['aaa_usdt']['invalid_orders']), original)

        unavailable = {'aaa_usdt'}
        def reference(symbol, *args):
            if symbol in unavailable:raise ValueError('Reference temporarily unavailable')
            return h.refs[symbol]
        h.service.prices.get = reference
        for _ in range(3):
            h.maker.review()
            self.assertFalse(await h.maker.market_turn('aaa_usdt'))
            self.assertTrue(await h.maker.market_turn('bbb_usdt'))
            await h.maker.drain()
        self.assertTrue(original.issubset({row['order_id'] for row in h.open_orders('job')}))
        self.assertTrue(all(kind=='order' and payload['symbol']=='bbb_usdt' for kind,payload in h.calls))
        self.assertFalse(h.maker.states['aaa_usdt']['invalid_orders'])
        self.assertNotIn('aaa_usdt', h.maker.risk_cancels)
        self.assertFalse(h.context.stop.is_set())
        h.service.log.assert_called_once()
        self.assertIn('retaining existing orders', h.service.log.call_args.args[1])

        h.refs['aaa_usdt'] = D(100)
        unavailable.clear()
        h.maker.review()
        self.assertFalse(h.maker.states['aaa_usdt']['invalid_orders'])
        self.assertTrue(await h.maker.market_turn('aaa_usdt'))
        await h.maker.drain()
        h.maker.review()
        self.assertTrue(original.issubset({row['order_id'] for row in h.open_orders('job')}))
        self.assertTrue(all(kind=='order' for kind,_ in h.calls))
        self.assertEqual(h.service.log.call_count, 2)
        self.assertIn('reference recovered at 100', h.service.log.call_args.args[1])

    async def test_outage_recovery_with_changed_reference_cancels_only_obsolete_prices(self):
        h = MakerHarness(('aaa_usdt',))
        for side, price in [('buy','99'), ('sell','101')]:
            h.acknowledge('order', dict(symbol='aaa_usdt', side=side, price=price, quantity='1'))
        h.maker.review()
        h.service.prices.get = Mock(side_effect=ValueError('Reference temporarily unavailable'))
        h.maker.review()
        self.assertFalse(await h.maker.market_turn('aaa_usdt'))
        self.assertEqual(len(h.open_orders('job')), 2)
        h.refs['aaa_usdt'] = D(101)
        h.service.prices.get = lambda symbol,*args:h.refs[symbol]
        h.maker.review()
        self.assertEqual(list(h.maker.states['aaa_usdt']['invalid_orders']), ['order-2'])
        self.assertTrue(await h.maker.market_turn('aaa_usdt'))
        await h.maker.drain()
        self.assertEqual(h.calls, [('cancel', {'order_id':'order-2', 'cancel_reason':'reprice'})])
        self.assertEqual([row['order_id'] for row in h.open_orders('job')], ['order-1'])
        self.assertTrue(await h.maker.market_turn('aaa_usdt'))
        await h.maker.drain()
        self.assertEqual(h.calls[-1][0], 'order')

    async def test_book_or_metadata_outage_retains_existing_depth(self):
        for failure in ('missing_snapshot', 'book_error', 'missing_metadata', 'paused_market'):
            with self.subTest(failure=failure):
                h = MakerHarness(('aaa_usdt',))
                h.acknowledge('order', dict(symbol='aaa_usdt', side='buy', price='99', quantity='1'))
                h.maker.review()
                if failure=='missing_snapshot':h.service.books['aaa_usdt'].updated = 0
                elif failure=='book_error':h.service.book_errors['aaa_usdt'] = 'Snapshot invalid'
                elif failure=='missing_metadata':h.service.fix.markets.pop('aaa_usdt')
                else:h.service.fix.markets['aaa_usdt'].paused = True
                for _ in range(2):
                    h.maker.review()
                    self.assertFalse(await h.maker.market_turn('aaa_usdt'))
                self.assertEqual(h.calls, [])
                self.assertEqual(len(h.open_orders('job')), 1)
                self.assertFalse(h.maker.states['aaa_usdt']['invalid_orders'])
                self.assertEqual(h.maker.states['aaa_usdt']['status'], 'reference_unavailable')
                h.service.log.assert_called_once()

    async def test_scheduled_automatic_cancel_rechecks_reference_before_execution(self):
        for change in ('unavailable', 'now_valid'):
            with self.subTest(change=change):
                h = MakerHarness(('aaa_usdt',))
                h.acknowledge('order', dict(symbol='aaa_usdt', side='buy', price='97', quantity='1'))
                h.maker.review()
                self.assertTrue(await h.maker.market_turn('aaa_usdt'))
                self.assertEqual(h.maker.pending_cancels, {'order-1'})
                if change=='unavailable':
                    h.service.prices.get = Mock(side_effect=ValueError('Reference temporarily unavailable'))
                else:h.refs['aaa_usdt'] = D(98)
                await h.maker.drain()
                self.assertEqual(h.calls, [])
                self.assertEqual(len(h.open_orders('job')), 1)
                self.assertFalse(h.maker.pending_cancels)
                h.maker.review()
                self.assertFalse(h.maker.states['aaa_usdt']['invalid_orders'])

    async def test_explicit_cancel_all_still_works_during_reference_outage(self):
        h = MakerHarness(('aaa_usdt',))
        for side, price in [('buy','99'), ('sell','101')]:
            h.acknowledge('order', dict(symbol='aaa_usdt', side=side, price=price, quantity='1'))
        h.service.prices.get = Mock(side_effect=ValueError('Reference temporarily unavailable'))
        h.start()
        try:
            await h.until(lambda:h.maker.states['aaa_usdt']['status']=='reference_unavailable')
            self.assertEqual(len(h.open_orders('job')), 2)
            result = await asyncio.wait_for(cancel_all_job(h.service, 'job'), 1)
            self.assertEqual(result['status'], 'paused')
            self.assertEqual(h.open_orders('job'), [])
            self.assertEqual(len(h.calls), 2)
            self.assertTrue(all(kind=='cancel' and 'cancel_reason' not in payload for kind,payload in h.calls))
            self.assertFalse(h.context.stop.is_set())
        finally:await h.stop()

    async def test_order_acknowledged_during_outage_is_retained(self):
        h = DeferredHarness(('aaa_usdt',))
        h.maker.review()
        self.assertTrue(await h.maker.market_turn('aaa_usdt'))
        await h.until(lambda:len(h.responses)==1)
        h.service.prices.get = Mock(side_effect=ValueError('Reference temporarily unavailable'))
        h.maker.review()
        h.responses[0].set_result(None)
        await h.maker.drain()
        h.maker.review()
        self.assertFalse(await h.maker.market_turn('aaa_usdt'))
        self.assertEqual(len(h.open_orders('job')), 1)
        self.assertEqual([kind for kind,_ in h.calls], ['order'])
        self.assertFalse(h.maker.states['aaa_usdt']['invalid_orders'])
        self.assertFalse(h.maker.pending_quantities)

    async def test_already_sent_cancel_settles_during_outage_without_new_cancels(self):
        h = DeferredHarness(('aaa_usdt',))
        for price in ('97','96'):
            h.acknowledge('order', dict(symbol='aaa_usdt', side='buy', price=price, quantity='1'))
        h.maker.review()
        self.assertTrue(await h.maker.market_turn('aaa_usdt'))
        await h.until(lambda:len(h.responses)==1)
        h.service.prices.get = Mock(side_effect=ValueError('Reference temporarily unavailable'))
        h.maker.review()
        self.assertFalse(await h.maker.market_turn('aaa_usdt'))
        h.responses[0].set_result(None)
        await h.maker.drain()
        h.maker.review()
        self.assertEqual(len(h.calls), 1)
        self.assertEqual(h.service.orders['order-1']['status'], '4')
        self.assertEqual([row['order_id'] for row in h.open_orders('job')], ['order-2'])
        self.assertFalse(h.maker.pending_cancels)
        self.assertFalse(h.maker.states['aaa_usdt']['blocked_operations'])

    async def test_confirmed_already_closed_cancel_keeps_scheduler_and_other_markets_running(self):
        h = CancelResultHarness(terminal_confirmed=True)
        h.acknowledge('order', dict(symbol='aaa_usdt', side='buy', price='97', quantity='1'))
        h.maker.review()
        self.assertTrue(await h.maker.market_turn('aaa_usdt'))
        await h.maker.drain()
        cancelled = next(iter(h.service.operations.values()))
        self.assertEqual((cancelled['status'], cancelled['phase']), ('completed', 'already_terminal'))
        self.assertEqual(cancelled['fix_response']['text'], 'already_closed')
        self.assertEqual(h.job['last_ack_ms'], 0.5)
        self.assertEqual(h.service.orders['order-1']['status'], '2')
        self.assertEqual(h.service.orders['order-1']['leaves'], '0')
        self.assertIsNone(h.maker.fatal_error)
        self.assertFalse(h.context.stop.is_set())
        self.assertEqual(h.maker.pending_cancels, set())
        self.assertTrue(await h.maker.market_turn('bbb_usdt'))
        await h.maker.drain()
        self.assertTrue(await h.maker.market_turn('aaa_usdt', urgent=True))
        await h.maker.drain()
        self.assertEqual([kind for kind, _ in h.calls], ['cancel', 'order', 'order'])
        self.assertEqual({row['symbol'] for row in h.open_orders('job')}, set(h.symbols))
        self.assertIsNone(h.maker.fatal_error)
        self.assertFalse(h.context.stop.is_set())

    async def test_unconfirmed_already_closed_waits_without_stopping_other_market(self):
        h = CancelResultHarness(terminal_confirmed=False)
        h.acknowledge('order', dict(symbol='aaa_usdt', side='buy', price='97', quantity='1'))
        h.maker.review()
        self.assertTrue(await h.maker.market_turn('aaa_usdt'))
        await h.maker.drain()
        self.assertFalse(h.context.stop.is_set())
        self.assertIsNone(h.maker.fatal_error)
        self.assertEqual(h.service.orders['order-1']['status'], '0')
        self.assertEqual(h.maker.pending_cancels, set())
        self.assertFalse(await h.maker.market_turn('aaa_usdt'))
        self.assertTrue(await h.maker.market_turn('bbb_usdt'))
        await h.maker.drain()
        self.assertEqual([kind for kind, _ in h.calls], ['cancel', 'order'])

    async def test_reprice_waits_for_opposite_cancel_ack_but_safe_quotes_and_other_markets_continue(self):
        h = DeferredHarness(max_in_flight=4)
        self.live_crossing_guard(h)
        h.acknowledge('order', dict(symbol='aaa_usdt', side='sell', price='100.1', quantity='1'))
        h.refs['aaa_usdt'] = D('100.2')
        h.maker.review()
        desired_count = h.maker.states['aaa_usdt']['plan'].count
        self.assertTrue(await h.maker.market_turn('aaa_usdt'))
        await h.until(lambda:len(h.responses)==1)
        self.assertEqual(h.calls[0][0], 'cancel')
        self.assertTrue(await h.maker.market_turn('aaa_usdt'))
        self.assertTrue(await h.maker.market_turn('bbb_usdt'))
        self.assertTrue(await h.maker.market_turn('aaa_usdt'))
        await h.until(lambda:len(h.responses)==4)
        self.assertEqual(h.service.orders['order-1']['status'], '0')
        self.assertIn('order-1', h.maker.pending_cancels)
        self.assertTrue(any(kind=='order' and payload['symbol']=='bbb_usdt' for kind,payload in h.calls))
        safe_buys = [payload for kind,payload in h.calls if kind=='order'
                     and payload['symbol']=='aaa_usdt' and payload['side']=='buy']
        self.assertTrue(safe_buys)
        self.assertTrue(all(D(payload['price']) < D('100.1') for payload in safe_buys))
        self.assertEqual(h.maker.states['aaa_usdt']['plan'].count, desired_count)
        h.responses[0].set_result(None)
        await h.until(lambda:not h.maker.pending_cancels)
        self.assertTrue(await h.maker.market_turn('aaa_usdt'))
        await h.until(lambda:len(h.responses)==5)
        self.assertEqual(h.calls[-1][1]['side'], 'buy')
        self.assertEqual(D(h.calls[-1][1]['price']), D('100.1'))
        await h.stop()

    async def test_reprice_keeps_not_yet_acknowledged_opposite_orders_in_crossing_guard(self):
        h = DeferredHarness(('aaa_usdt',), max_in_flight=4)
        self.live_crossing_guard(h)
        h.maker.review()
        old_quote = h.maker.states['aaa_usdt']['plan'].quote_at('sell', D('100.1'))
        self.assertTrue(h.maker.launch('order', old_quote, 'aaa_usdt'))
        await h.until(lambda:len(h.responses)==1)
        self.assertEqual(h.open_orders(), [])
        h.refs['aaa_usdt'] = D('100.2')
        h.maker.review()
        self.assertTrue(await h.maker.market_turn('aaa_usdt'))
        self.assertTrue(await h.maker.market_turn('aaa_usdt'))
        await h.until(lambda:len(h.responses)==3)
        self.assertFalse(any(payload['side']=='buy' and D(payload['price'])>=D('100.1')
                             for kind,payload in h.calls if kind=='order'))
        h.responses[0].set_result(None)
        await h.until(lambda:len(h.open_orders())==1 and len(h.maker.in_flight)==2)
        h.maker.review()
        self.assertTrue(await h.maker.market_turn('aaa_usdt'))
        await h.until(lambda:len(h.responses)==4)
        self.assertEqual(h.calls[-1][0], 'cancel')
        self.assertEqual(h.calls[-1][1]['order_id'], 'order-1')
        await h.stop()

    async def test_crossing_boundary_skips_million_blocked_ticks_and_restores_them_without_sparse_plan(self):
        h = DeferredHarness(('aaa_usdt',), tick='.000001', max_in_flight=4)
        h.service.crossing_own_order = Mock(side_effect=lambda symbol,side,price: side=='buy' and price>=D('99'))
        h.maker.review()
        plan = h.maker.states['aaa_usdt']['plan']
        self.assertGreater(plan.count, 1000000)
        self.assertTrue(await h.maker.market_turn('aaa_usdt'))
        await h.until(lambda:len(h.responses)==1)
        self.assertEqual(D(h.calls[-1][1]['price']), D('98.999999'))
        self.assertLess(h.service.crossing_own_order.call_count, 64)
        self.assertIs(h.maker.states['aaa_usdt']['plan'], plan)
        h.responses[0].set_result(None)
        await h.maker.drain()
        self.assertEqual(h.maker.states['aaa_usdt']['frontiers']['buy'], D('98.999999'))
        h.service.crossing_own_order.side_effect = None
        h.service.crossing_own_order.return_value = False
        self.assertTrue(await h.maker.market_turn('aaa_usdt'))
        await h.until(lambda:len(h.responses)==2)
        self.assertEqual(D(h.calls[-1][1]['price']), D('99.999999'))
        self.assertIs(h.maker.states['aaa_usdt']['plan'], plan)
        await h.stop()

    async def test_blocked_buy_and_sell_ticks_are_all_restored_after_terminal_confirmation(self):
        for blocked_side, boundary in (('buy', D('99.8')), ('sell', D('100.2'))):
            with self.subTest(side=blocked_side):
                h = MakerHarness(('aaa_usdt',))
                h.service.crossing_own_order = Mock(side_effect=lambda symbol,side,price:
                    side==blocked_side and (price>=boundary if side=='buy' else price<=boundary))
                h.maker.review()
                plan = h.maker.states['aaa_usdt']['plan']
                for _ in range(plan.count*3):
                    _, _, acted = await h.turn()
                    if not acted:break
                else:self.fail('The temporarily blocked grid did not settle')
                self.assertLess(len(h.open_orders()), plan.count)
                self.assertEqual(h.maker.states['aaa_usdt']['status'], 'blocked')
                sends = len(h.calls)
                for _ in range(3):
                    self.assertFalse((await h.turn())[2])
                self.assertEqual(len(h.calls), sends, 'Waiting must not repeatedly submit crossing ticks')
                h.service.crossing_own_order.side_effect = None
                h.service.crossing_own_order.return_value = False
                for _ in range(plan.count*3):
                    _, _, acted = await h.turn()
                    if not acted:break
                else:self.fail('The restored grid did not settle')
                desired = {(quote['side'], D(quote['price'])) for quote in plan.iter_quotes()}
                actual = {('buy' if row['side']=='1' else 'sell', D(row['price'])) for row in h.open_orders()}
                self.assertEqual(actual, desired)
                self.assertEqual(len(h.open_orders()), plan.count)
                self.assertIsNone(h.maker.fatal_error)

    async def test_fill_before_ack_waiter_finishes_keeps_exact_far_tick_priority(self):
        h = DeferredHarness(('aaa_usdt',), tick='.00001', max_in_flight=2)
        h.maker.review()

        async def early_ack(kind, payload):
            h.calls.append((kind, dict(payload)))
            result = h.acknowledge(kind, payload)
            response = asyncio.get_running_loop().create_future()
            h.responses.append(response)
            await response
            return result

        h.maker.execute = early_ack
        plan = h.maker.states[h.symbols[0]]['plan']
        quote = plan.quote_at('buy', D('98'))
        self.assertTrue(h.maker.launch('order', quote, h.symbols[0]))
        await h.until(lambda:len(h.responses)==1)
        h.fill('order-1')
        # Pending coverage temporarily hides this fill. Preserve its exact
        # tick, avoiding a scan through 200,000 nearer native prices.
        await h.maker.market_turn(h.symbols[0], urgent=True)
        await h.until(lambda:len(h.responses)==2)
        self.assertIn((h.symbols[0], 'buy', D('98')), h.maker.deferred_dirty)
        for response in h.responses:response.set_result(None)
        await h.maker.drain()
        self.assertIn(h.symbols[0], h.service.urgent_markets)
        self.assertTrue(await h.maker.market_turn(h.symbols[0], urgent=True))
        await h.until(lambda:len(h.responses)==3)
        self.assertEqual(h.calls[-1][1]['side'], 'buy')
        self.assertEqual(D(h.calls[-1][1]['price']), D('98'))
        await h.stop()

    async def test_indexed_turns_and_unchanged_reviews_do_not_scan_open_orders(self):
        h = DeferredHarness(('aaa_usdt',), tick='.000001', max_in_flight=4)
        h.maker.review()
        self.assertGreater(h.maker.states[h.symbols[0]]['plan'].count, 1000000)
        h.service.own_quantity_at = Mock(return_value=D(0))
        h.service.open_orders = Mock(side_effect=AssertionError('Unexpected inventory scan'))
        with patch('gui_strategies.reference_for', return_value=(D(100), None, None)):
            for _ in range(4):
                h.maker.review()
                self.assertTrue(await h.maker.market_turn(h.symbols[0]))
        await h.until(lambda:len(h.responses)==4)
        h.service.open_orders.assert_not_called()
        self.assertLess(h.service.own_quantity_at.call_count, 20)
        self.assertEqual(len(h.maker.pending_quantities), 4)
        await h.stop()

    async def test_invalid_order_queue_is_consumed_without_rescanning_inventory(self):
        h = MakerHarness(('aaa_usdt',), max_in_flight=2)
        for price in ('97', '103'):
            h.acknowledge('order', dict(symbol=h.symbols[0], side='buy', price=price, quantity='1'))
        h.maker.review()
        # Production reference validation uses the account quantity index,
        # including when rechecking a scheduled cancel before execution.
        h.service.own_quantity_at = Mock(return_value=D(0))
        h.service.open_orders = Mock(side_effect=AssertionError('Unexpected inventory scan'))
        self.assertTrue(await h.maker.market_turn(h.symbols[0]))
        self.assertTrue(await h.maker.market_turn(h.symbols[0]))
        await h.maker.drain()
        with patch('gui_strategies.reference_for', return_value=(D(100), None, None)):
            h.maker.review()
        h.service.open_orders.assert_not_called()
        self.assertEqual([kind for kind, _ in h.calls], ['cancel', 'cancel'])
        self.assertEqual(len(h.open_orders('job')), 0)

    async def test_depth_and_persistence_telemetry_is_not_recomputed_per_launch(self):
        h = DeferredHarness(max_in_flight=4)
        with patch('gui_strategies.update_depth') as depth:
            h.start()
            try:
                await h.until(lambda:len(h.responses)==4)
                self.assertEqual(depth.call_count, 1)
                self.assertEqual(h.service.save.call_count, 1)
                self.assertEqual(h.job['in_flight_count'], 4)
            finally:
                await h.stop()


if __name__ == '__main__':
    unittest.main()
