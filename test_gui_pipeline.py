"""GUI submission pipeline tests: real core/CLI, deterministic fake FIX wire."""
import asyncio
from collections import deque
import copy
from datetime import datetime
from decimal import Decimal as D
import time
from types import SimpleNamespace as NS
import unittest
from unittest.mock import AsyncMock

from catalog import Market
from fix_codec import Message
from gui_core import Capture, COMMAND_SCOPE, GuiClient, OPERATION_SCOPE, Service
from quickfix_adapter import load_sdk
from test_cli_concurrency import FakeSession

load_sdk()
from curated_fix import messages


class MemoryStore:
    def __init__(self):
        self.saved = {}

    def save_changes(self, changes, logs=None):
        for collection, rows in changes.items():
            self.saved.setdefault(collection, {}).update(copy.deepcopy(rows))


class Wire(FakeSession):
    def __init__(self, *args):
        super().__init__(*args)
        self.sent_at_ns = {}

    async def send_request(self, request):
        self.sent_at_ns[request.get(11)] = time.perf_counter_ns()
        await super().send_request(request)


def make_service(balance='1000'):
    service = Service.__new__(Service)
    service.operations, service.jobs, service.profiles = {}, {}, {}
    service.orders, service.ownership = {}, {}
    service._dirty, service._small_cache, service._logs_dirty = {}, {}, False
    service._unresolved, service.logs, service.store = set(), deque(maxlen=1000), MemoryStore()
    service.fix_lock, service.reconcile_lock = asyncio.Lock(), asyncio.Lock()
    service.stop_events, service.pause_events, service.cancel_events = {}, {}, {}
    service.market_events, service.market_versions, service.market_signals = {}, {}, {}
    service.dirty_orders, service.urgent_markets = {}, set()
    service.maker_wakeup = asyncio.Event()
    service._order_refresh_versions = None
    service.books, service.book_errors = {}, {}
    service.current_operation = None
    service.funding_reservations = {}
    service.connected, service.closing = True, False
    service.capture = Capture(service)
    service.funds = NS(available=lambda token: D(balance), balances_snapshot_started_monotonic=None)
    service.reference = D('100')
    service.prices = NS(get=lambda symbol, allow_daily=False: service.reference)
    for identity in ('maker-one', 'maker-two'):
        service.jobs[identity] = dict(id=identity, status='running', settings={
            'bands': [{'percent': '0.1', 'target': '10000'}], 'allow_daily_reference': False})
        service.stop_events[identity] = asyncio.Event()
        service.pause_events[identity] = asyncio.Event()
    client = GuiClient.__new__(GuiClient)
    client.service = service
    client.cfg = {'connection': {'sender_comp_id': 'TEST'}, 'max_application_messages_per_second': 0}
    client.names, client.m = NS(name=lambda tag: str(tag)), messages
    client.output = service.capture
    client.journal = NS(record=lambda *args: None, record_all=lambda rows: None, close=lambda: None)
    client.journal_path = 'memory'
    client.queue, client.history = asyncio.Queue(), deque(maxlen=1000)
    client.sessions, client.waiters, client.known_orders, client.aliases = {}, [], [], {}
    client.pending_requests = set()
    client.failure, client.closing, client.watching, client.last_send = None, False, None, 0
    client.send_lock, client.connect_locks, client.timeout = asyncio.Lock(), {}, 1
    market = Market('0x' + '1' * 64, 'btc_usdt', 'BTC', 'USDT', 'btc', 'usdt', 'USDT',
                    D('1'), D('1'), D('1'), D('0'), D('0'), False, ())
    client.markets = {market.symbol: market}
    wire = Wire('OE', client.queue)
    client.make = lambda role, *_: wire
    client.pump_task = asyncio.create_task(client.pump())
    service.fix = client
    service._rebuild_order_indexes()
    return service, wire


def operation(service, identity, job='maker-one', price='100', quantity='1', kind='order', payload=None):
    row = dict(id=identity, kind=kind, job_id=job, status='queued', payload=payload or {
        'symbol': 'btc_usdt', 'side': 'buy', 'quantity': quantity,
        'price': price, 'planned_reference': '100', 'post_only': True})
    service.operations[identity] = row
    service.mark_dirty('operations', identity)
    service.save()
    return row


async def wait_until(predicate):
    async def wait():
        while not predicate():
            await asyncio.sleep(0)
    await asyncio.wait_for(wait(), 1)


class GuiPipelineTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.service, self.wire = make_service()
        self.tasks = []

    async def asyncTearDown(self):
        for task in self.tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        await self.service.fix.close()

    def start(self, op, perform=False):
        if perform:
            call = self.service.perform(op)
        else:
            op['status'] = 'running'
            call = self.service.command(['order', 'btc_usdt', 'buy', op['payload']['quantity'],
                '--price', op['payload']['price'], '--post-only'], op)
        task = asyncio.create_task(call)
        self.tasks.append(task)
        return task

    async def ack(self, op, status='0', filled='0', leaves=None):
        payload = op['payload']
        cl = op['request_cl_ord_id']
        msg = Message([(35, '8'), (11, cl), (37, 'order-' + op['id']), (55, payload['symbol']),
                       (54, '1'), (38, payload['quantity']), (44, payload['price']),
                       (39, status), (150, '0' if status == '0' else 'F'), (14, filled),
                       (151, leaves or payload['quantity']), (17, 'exec-' + op['id']),
                       (6, payload['price']), (40, '2')])
        msg.received_at_ns = time.perf_counter_ns()
        await self.service.fix.queue.put(('OE', msg))

    async def test_service_commands_send_concurrently_with_isolated_out_of_order_results(self):
        first = operation(self.service, 'first')
        second = operation(self.service, 'second', 'maker-two')
        task1, task2 = self.start(first), self.start(second)
        await self.wire.wait_sent(2)
        self.assertFalse(task1.done())
        self.assertFalse(task2.done())
        self.assertFalse(self.service.fix_lock.locked())
        self.assertIsNone(self.service.current_operation)
        await self.ack(second)
        rows2 = await task2
        self.assertFalse(task1.done())
        await self.ack(first)
        rows1 = await task1
        for op, rows in ((first, rows1), (second, rows2)):
            fix_rows = [row for row in rows if row['event'] == 'fix']
            self.assertEqual(len(fix_rows), 1)
            fields = {field['tag']: field['value'] for field in fix_rows[0]['fields']}
            self.assertEqual(fields[11], op['cl_ord_id'])
            self.assertEqual(op['fix_response']['order_id'], 'order-' + op['id'])
            self.assertEqual(op['phase'], 'acknowledged')
            self.assertEqual(self.service.ownership[op['cl_ord_id']], op['job_id'])
        self.assertIsNone(COMMAND_SCOPE.get())
        self.assertIsNone(self.service.current_operation)

    async def test_perform_persists_correct_committed_reservations_after_context_reset(self):
        first = operation(self.service, 'first')
        second = operation(self.service, 'second', 'maker-two')
        task1, task2 = self.start(first, True), self.start(second, True)
        await self.wire.wait_sent(2)
        await self.ack(second)
        await task2
        await self.ack(first)
        await task1
        for op in (first, second):
            saved = self.service.store.saved['operations'][op['id']]
            self.assertEqual(saved['status'], 'completed')
            self.assertEqual(saved['ack_outcome'], 'accepted')
            self.assertIsNotNone(datetime.fromisoformat(saved['ack_at']).tzinfo)
            self.assertLessEqual(saved['ack_at'], saved['finished_at'])
            self.assertEqual(saved['funding_reservation']['status'], 'committed')
            self.assertEqual(saved['cl_ord_id'], op['cl_ord_id'])
            self.assertIsNotNone(saved['funding_reservation']['committed_at'])
        self.assertEqual(self.service.available_for_maker('usdt'), D('800'))
        self.assertIsNone(OPERATION_SCOPE.get())
        self.assertIsNone(COMMAND_SCOPE.get())
        self.assertIsNone(self.service.current_operation)

    async def test_shared_funds_prevent_two_jobs_spending_same_balance_before_ack(self):
        self.service.funds.available = lambda token: D('100')
        first = operation(self.service, 'first', price='60')
        second = operation(self.service, 'second', 'maker-two', price='60')
        task1 = self.start(first, True)
        await self.wire.wait_sent(1)
        task2 = self.start(second, True)
        await task2
        self.assertEqual(second['status'], 'failed')
        self.assertEqual(second['phase'], 'not_sent')
        self.assertIn('pending account-wide reservations', second['error'])
        self.assertEqual(len(self.wire.sent), 1)
        self.assertEqual(self.service.available_for_maker('usdt'), D('40'))
        await self.ack(first)
        await task1

    async def test_correlated_reject_releases_only_its_operation_reservation(self):
        first = operation(self.service, 'rejected')
        second = operation(self.service, 'accepted', 'maker-two')
        task1, task2 = self.start(first, True), self.start(second, True)
        await self.wire.wait_sent(2)
        reject = Message([(35, 'j'), (372, 'D'), (379, first['request_cl_ord_id']),
                          (380, '0'), (58, 'rate_limited')])
        reject.received_at_ns = time.perf_counter_ns()
        await self.service.fix.queue.put(('OE', reject))
        await task1
        self.assertEqual(first['status'], 'failed')
        self.assertEqual(first['phase'], 'rejected')
        self.assertEqual(first['ack_outcome'], 'rejected')
        self.assertIsNotNone(first['ack_at'])
        self.assertEqual(first['funding_reservation']['status'], 'released')
        self.assertFalse(task2.done())
        self.assertEqual(second['phase'], 'sending')
        self.assertEqual(self.service.available_for_maker('usdt'), D('900'))
        await self.ack(second)
        await task2
        saved = self.service.store.saved['operations']
        self.assertEqual(saved['rejected']['funding_reservation']['status'], 'released')
        self.assertEqual(saved['accepted']['funding_reservation']['status'], 'committed')

    async def test_pause_is_rechecked_after_actual_rate_queue_and_releases_unsent_funds(self):
        self.service.fix.cfg['max_application_messages_per_second'] = 5
        self.service.fix.last_send = time.monotonic()
        op = operation(self.service, 'paused')
        task = self.start(op, True)
        await wait_until(lambda: bool(op.get('cl_ord_id')))
        self.service.pause_events['maker-one'].set()
        await task
        self.assertEqual(op['phase'], 'not_sent')
        self.assertEqual(op['status'], 'failed')
        self.assertIn('paused', op['error'])
        self.assertFalse(self.wire.sent)
        self.assertFalse(self.service.fix.pending_requests)
        self.assertFalse(self.service.funding_reservations)
        self.assertEqual(self.service.store.saved['operations']['paused']['funding_reservation']['status'], 'released')

    async def test_unknown_outcome_added_in_rate_queue_prevents_send(self):
        self.service.fix.cfg['max_application_messages_per_second'] = 5
        self.service.fix.last_send = time.monotonic()
        op = operation(self.service, 'queued')
        task = self.start(op, True)
        await wait_until(lambda: bool(op.get('cl_ord_id')))
        unknown = operation(self.service, 'unknown')
        unknown.update(status='unknown', phase='sending')
        self.service.mark_dirty('operations', unknown['id'])
        self.service.save()
        await task
        self.assertEqual(op['phase'], 'not_sent')
        self.assertIn('outcome is unknown', op['error'])
        self.assertFalse(self.wire.sent)
        self.assertFalse(self.service.funding_reservations)

    async def test_reference_change_in_rate_queue_prevents_send(self):
        self.service.fix.cfg['max_application_messages_per_second'] = 5
        self.service.fix.last_send = time.monotonic()
        op = operation(self.service, 'moved')
        task = self.start(op, True)
        await wait_until(lambda: bool(op.get('cl_ord_id')))
        self.service.reference = D('101')
        await task
        self.assertEqual(op['phase'], 'not_sent')
        self.assertIn('reference moved', op['error'])
        self.assertFalse(self.wire.sent)

    def test_owner_quantity_fill_notional_and_terminal_removal_update_incrementally(self):
        service = self.service
        one = dict(order_id='one', owner='maker-one', symbol='btc_usdt', side='1', price='100',
                   quantity='10', leaves='10', filled='0', status='0', listed_open=True)
        other = dict(one, order_id='other', owner='maker-two', quantity='5', leaves='5')
        sell = dict(one, order_id='sell', side='2', price='101', quantity='4', leaves='4')
        for row in (one, other, sell):
            service.replace_order(row['order_id'], row)
        self.assertEqual(service.own_quantity_at('maker-one', 'btc_usdt', 'buy', '100'), D('10'))
        service.replace_order('one', dict(one, filled='2', leaves='8', status='1', avg_price='101'))
        self.assertEqual(service.own_quantity_at('maker-one', 'btc_usdt', 'buy', '100'), D('8'))
        self.assertEqual(service.filled_notional('maker-one', 'btc_usdt'), D('202'))
        service.replace_order('sell', dict(sell, filled='4', leaves='0', status='2', avg_price='101'))
        self.assertEqual(service.own_quantity_at('maker-one', 'btc_usdt', 'sell', '101'), D('0'))
        self.assertEqual(service.filled_notional('maker-one', 'btc_usdt'), D('606'))
        service.replace_order('one', dict(service.orders['one'], status='4', leaves='0', listed_open=False))
        self.assertEqual(service.open_order_count('maker-one'), 0)
        self.assertEqual(service.open_order_count(), 1)
        self.assertEqual(service.own_quantity_at('maker-two', 'btc_usdt', 'buy', '100'), D('5'))
        self.assertEqual(service.filled_notional('maker-one', 'btc_usdt'), D('606'))
        self.assertEqual(service.open_orders('maker-two', 'btc_usdt'), [other])

    def test_partial_failed_mass_cancel_remains_in_barrier_index(self):
        op = operation(self.service, 'mass', kind='script_mass_cancel', payload={'ticket': 'used'})
        op.update(status='failed', phase='partial', mass_cancel={'markets': ['btc_usdt'], 'requires_reconciliation': True})
        self.service.mark_dirty('operations', op['id'])
        self.service.save()
        with self.assertRaisesRegex(ValueError, 'requires reconciliation'):
            self.service.check_order_barrier('btc_usdt')
        self.service.check_order_barrier('eth_usdt')

    async def test_reconciliation_persists_previous_operation_and_committed_funds(self):
        previous = operation(self.service, 'previous')
        previous.update(status='unknown', phase='sending', request_cl_ord_id='previous-cl',
                        fix_response={'order_id': 'previous-oid'}, reservation_id='previous')
        previous['funding_reservation'] = dict(token='usdt', amount='100', status='pending', committed_at=None)
        self.service.funding_reservations['previous'] = previous['funding_reservation']
        self.service.fix.pending_requests.add('previous-cl')
        self.service.replace_order('previous-oid', dict(order_id='previous-oid', cl_ord_id='previous-cl',
            owner='maker-one', symbol='btc_usdt', side='1', price='100', leaves='1', filled='0', status='0'))
        self.service.mark_dirty('operations', previous['id'])
        self.service.save()
        current = operation(self.service, 'reconcile', kind='reconcile', payload={'operation_id': previous['id']})
        self.service.refresh_orders = AsyncMock()
        self.service.command = AsyncMock(return_value=[{'event':'fix', 'fields':[
            {'tag':tag,'value':value} for tag,value in {
                35:'8',150:'I',37:'previous-oid',11:'previous-cl',
                55:'btc_usdt',54:'1',39:'0',151:'1'}.items()]}])
        await self.service.perform(current)
        self.assertEqual(current['status'], 'completed', current.get('error'))
        stored = self.service.store.saved['operations']['previous']
        self.assertEqual(stored['status'], 'completed')
        self.assertEqual(stored['funding_reservation']['status'], 'committed')
        self.assertFalse(self.service.fix.pending_requests)
        self.assertIsNone(OPERATION_SCOPE.get())


if __name__ == '__main__':
    unittest.main()
