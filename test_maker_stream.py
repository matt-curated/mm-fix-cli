"""Exercise the scheduler, GUI persistence and FIX writer together, without a network."""
import asyncio
from dataclasses import replace
from decimal import Decimal as D
import time
from types import SimpleNamespace as NS
import unittest
from unittest.mock import AsyncMock

from event_maker import EventMaker
from fix_codec import Message
from gui_strategies import Context, cleanup, validate_settings
from test_gui_pipeline import make_service, wait_until
from test_send_together import BatchWire


class MakerStreamTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.s, _ = make_service('10000000')
        s = self.s
        s.tasks, s.job_tasks, s._order_barriers = {}, {}, set()
        s.refresh_orders = AsyncMock()
        self.wire = BatchWire('OE', s.fix.queue)
        self.wire.saved = lambda: {op.get('request_cl_ord_id'): op.get('phase')
                                   for op in s.store.saved.get('operations', {}).values()}
        s.fix.make = lambda *args: self.wire
        s.fix.timeout = 5
        market = replace(s.fix.markets['btc_usdt'], tick=D('.01'), lot=D('.01'))
        s.fix.markets[market.symbol] = market
        s.fix.sub_names = {'gui': 'test'}
        s.books[market.market_id] = NS(updated=time.monotonic(), bids={}, asks={})
        s.prices.row = lambda *args: dict(price='100', eligible=True)
        self.job = s.jobs['maker-one']
        self.job.update(cycles=0, settings=validate_settings(dict(symbols=['btc_usdt'],
            bands=[dict(percent='0.48', bid_target='1000', ask_target='1000')])))
        self.ctx = Context(s, self.job)
        self.maker = EventMaker(self.ctx, self.job['settings'])
        self.tasks = []

    async def asyncTearDown(self):
        self.ctx.stop.set()
        self.s.maker_wakeup.set()
        if self.wire.hold:self.wire.hold.set()
        self.s.fix.fail('end of offline test', announce=False)
        await asyncio.gather(*self.tasks, return_exceptions=True)
        await self.s.fix.close()

    def launch(self, coroutine):
        task = asyncio.create_task(coroutine)
        self.tasks.append(task)
        return task

    def reply(self, request, index, cancel=False):
        cl = request.get(11)
        oid = request.get(37) if cancel else '0x' + format(index, '064x')
        status = '4' if cancel else '0'
        row = self.s.orders.get(oid, {})
        quantity = row.get('quantity') or request.get(38)
        report = Message([(35,'8'), (11,cl), (37,oid), (55,'btc_usdt'), (54,request.get(54)),
                          (38,quantity), (44,row.get('price') or request.get(44)), (39,status),
                          (150,status), (14,'0'), (151,'0' if cancel else quantity), (17,'exec-'+cl)])
        report.received_at_ns = time.perf_counter_ns()
        self.s.fix.queue.put_nowait(('OE', report))

    async def test_multiple_native_batches_before_first_ack_and_streaming_stop(self):
        self.assertEqual(self.job['settings']['max_in_flight'], 0)
        task = self.launch(self.maker.run())
        await self.wire.wait_sent(96)
        self.assertGreater(len(self.wire.batches), 1)
        self.assertEqual(len({(r.get(54), r.get(44)) for r in self.wire.sent}), 96)
        self.assertEqual(len(self.maker.in_flight), 96)
        self.assertFalse(self.s.open_orders())
        self.assertFalse(self.s._order_barriers)
        await wait_until(lambda: all(op.get('sent_at_ns') for op in self.s.operations.values()))
        self.wire.sent_at_ns.clear()  # Simulate a long wait across adapter history rollover.
        for i, request in reversed(list(enumerate(self.wire.sent))):
            self.reply(request, i)
        await wait_until(lambda: not self.maker.in_flight)
        self.assertEqual(len(self.s.open_orders()), 96)
        self.assertEqual(len(self.wire.sent), 96)
        self.assertTrue(all(op['ack_ms'] is not None for op in self.s.operations.values()))
        self.assertFalse(self.maker.pending_levels)
        self.ctx.stop.set()
        self.s.maker_wakeup.set()
        await task
        stop = self.launch(cleanup(self.s, self.job))
        await self.wire.wait_sent(192)
        self.assertFalse(stop.done())
        self.assertEqual(len({r.get(37) for r in self.wire.sent[96:]}), 96)
        for request in reversed(self.wire.sent[96:]):
            self.assertEqual(request.msg_type, 'F')
            self.reply(request, 0, cancel=True)
        await stop
        self.assertFalse(self.s.open_orders())
        self.assertFalse(self.s.fix.pending_requests)
        self.assertFalse(self.s._unresolved)

    async def test_stalled_writer_does_not_materialize_the_grid_and_pause_still_works(self):
        self.wire.hold = asyncio.Event()
        m = self.s.fix.markets['btc_usdt']
        self.s.fix.markets[m.symbol] = replace(m, tick=D('.000001'))
        self.launch(self.maker.run())
        await wait_until(lambda: self.wire.batches and self.maker.writer.waiting and self.s.fix._outgoing)
        self.assertGreater(self.job['grid_order_count'], 900000)
        self.assertLessEqual(len(self.s.operations), len(self.wire.batches[0]) + self.s.fix.write_batch)
        self.maker.pause.set()
        self.s.maker_wakeup.set()
        self.wire.hold.set()
        await self.wire.wait_sent(len(self.wire.batches[0]))
        for i, request in enumerate(self.wire.sent):
            self.reply(request, i)
        await wait_until(lambda: self.job['status'] == 'paused')
        self.assertEqual(len(self.wire.sent), len(self.wire.batches[0]))
        self.assertFalse(self.maker.in_flight)
        self.assertEqual(self.maker.writer.waiting, 0)
        self.assertFalse(self.s._order_barriers)
        self.assertEqual(len(self.s.open_orders()), len(self.wire.sent))

    async def test_unknown_outcome_freezes_only_affected_market_before_next_save(self):
        op = self.s.operations['id'] = dict(id='id', kind='order', status='running',
                                             payload={'symbol':'btc_usdt'})
        self.s.mark_dirty('operations', 'id')
        self.s.check_order_barrier('btc_usdt')
        op.update(status='unknown', phase='sending')
        self.s.mark_dirty('operations', 'id')
        with self.assertRaisesRegex(ValueError, 'unknown'):
            self.s.check_order_barrier('btc_usdt')
        self.s.check_order_barrier('eth_usdt')
        op.update(status='completed', phase='acknowledged')
        self.s.mark_dirty('operations', 'id')
        self.s.check_order_barrier('btc_usdt')

    def test_window_can_be_uncapped_or_explicitly_set(self):
        for value in (0, 1, 32, 1000000):
            settings = validate_settings(dict(symbols=['btc_usdt'], max_in_flight=value))
            self.assertEqual(settings['max_in_flight'], value)
        for value in (-1, True, '1.2'):
            with self.assertRaises(ValueError):
                validate_settings(dict(symbols=['btc_usdt'], max_in_flight=value))
