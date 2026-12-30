"""Multiple in-flight FIX requests, without a network or exchange account."""
import asyncio
from collections import deque
import importlib.util
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from cli import Client, CommandError, top
from fix_codec import Message
from fix_runtime import Halt, Journal
from quickfix_adapter import create_session_factory, load_sdk, request_identity, refresh_transact_time

load_sdk()
from curated_fix.messages import Request


class Capture:
    def __init__(self):
        self.rows = []

    def emit(self, event, **data):
        self.rows.append((event, data))


class FakeSession:
    def __init__(self, role, queue):
        self.role, self.queue = role, queue
        self.sent, self.sequences = [], {}
        self.changed = asyncio.Condition()
        self.start_count = 0
        self.ready = asyncio.Event()
        self.ready.set()
        self.client = SimpleNamespace(logged_on=False)
        self.on_send = None

    async def start(self):
        self.start_count += 1
        await self.ready.wait()
        self.client.logged_on = True

    async def send_request(self, request):
        if not self.client.logged_on:
            raise AssertionError('send raced Logon')
        self.sent.append(request)
        self.sequences[request_identity(request)] = len(self.sent) + 10
        async with self.changed:
            self.changed.notify_all()
        if self.on_send:
            await self.on_send(request)

    def request_sequence(self, request):
        return self.sequences.get(request_identity(request))

    async def wait_sent(self, count):
        async with self.changed:
            await asyncio.wait_for(self.changed.wait_for(lambda: len(self.sent) >= count), 1)

    async def close(self):
        self.client.logged_on = False


class ConcurrentClientTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.client = c = Client.__new__(Client)
        c.cfg = {'connection': {'sender_comp_id': 'TEST'}, 'max_application_messages_per_second': 0}
        c.output, c.names = Capture(), SimpleNamespace(name=lambda tag: str(tag))
        c.journal = SimpleNamespace(record=lambda *args: None, record_all=lambda rows: None, close=lambda: None)
        c.journal_path = 'memory'
        c.queue, c.history = asyncio.Queue(), deque(maxlen=100)
        c.sessions, c.waiters, c.known_orders, c.pending_requests = {}, [], [], set()
        c.failure, c.closing, c.watching, c.last_send = None, False, None, 0
        c.send_lock, c.connect_locks, c.timeout = asyncio.Lock(), {}, 1
        self.sessions = {role: FakeSession(role, c.queue) for role in ('OE', 'DC', 'MD')}
        c.make = lambda role, *_: self.sessions[role]
        c.pump_task = asyncio.create_task(c.pump())
        self.tasks = []

    async def asyncTearDown(self):
        for task in self.tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        await self.client.close()

    def exchange(self, identity, kind='D', role='OE', accept=None, done=lambda rows: True):
        tag = {'D': 11, 'F': 11, 'G': 11, 'AF': 584, 'V': 262, 'H': 790, 'x': 320}[kind]
        request = Request(kind, ((tag, identity),))
        if accept is None:
            accept = lambda msg: top(msg, 35) == '8' and top(msg, tag) == identity
        task = asyncio.create_task(self.client.exchange(role, request, accept, done))
        self.tasks.append(task)
        return task, request

    async def reply(self, role='OE', **fields):
        await self.client.queue.put((role, Message([(int(tag), value) for tag, value in fields.items()])))
        await asyncio.sleep(0)

    async def test_three_sends_before_ack_and_out_of_order_ack(self):
        tasks = [self.exchange(identity)[0] for identity in ('one', 'two', 'three')]
        await self.sessions['OE'].wait_sent(3)
        self.assertTrue(all(not task.done() for task in tasks))
        await self.reply(**{'35': '8', '11': 'three', '150': '0'})
        self.assertEqual(top((await tasks[2])[0], 11), 'three')
        self.assertFalse(tasks[0].done())
        self.assertFalse(tasks[1].done())
        await self.reply(**{'35': '8', '11': 'one', '150': '0'})
        await self.reply(**{'35': '8', '11': 'two', '150': '0'})
        await asyncio.gather(*tasks)
        self.assertFalse(self.client.pending_requests)

    async def test_reversed_order_burst_visits_only_matching_waiters_and_clears_indexes(self):
        self.client.timeout = 5
        count, probes = 160, []
        def start(i):
            identity = 'request-' + str(i)
            kind = ('D', 'F', 'G')[i % 3]
            def accept(msg):
                probes.append(identity)
                return top(msg, 11) == identity and top(msg, 150) not in ('A', '6')
            return self.exchange(identity, kind, accept=accept)[0]
        tasks = [start(i) for i in range(count)]
        await self.sessions['OE'].wait_sent(count)
        self.assertTrue(all(not task.done() for task in tasks))
        for i in reversed(range(count)):
            identity = 'request-' + str(i)
            for role, status in [('DC','0'), ('OE','A'), ('OE','0')]:
                self.client.queue.put_nowait((role, Message([(35, '8'), (11, identity), (150, status)])))
        results = await asyncio.gather(*tasks)
        self.assertEqual(len(probes), 2 * count)
        for i, rows in enumerate(results):
            self.assertEqual([(top(row, 11), top(row, 150)) for row in rows], [('request-' + str(i), '0')])
        self.assertFalse(self.client.waiters)
        self.assertFalse(self.client.waiters.buckets)
        self.assertFalse(self.client.pending_requests)

    async def test_status_target_reject_is_ambiguous_until_sequence_identifies_one_query(self):
        requests = [Request('H', ((790, identity), (11, 'original'))) for identity in ('first', 'second')]
        def collect(request):
            return self.client.exchange('DC', request, lambda msg: top(msg, 790) == request.get(790))
        first, second = [asyncio.create_task(collect(request)) for request in requests]
        self.tasks.extend([first, second])
        wire = self.sessions['DC']
        await wire.wait_sent(2)
        await self.reply('DC', **{'35': 'j', '372': 'H', '379': 'original'})
        self.assertEqual(self.client.output.rows[-1][0], 'unmatched-reject')
        self.assertFalse(first.done())
        self.assertFalse(second.done())
        await self.reply('DC', **{'35': 'j', '372': 'H', '379': 'original',
                                  '45': str(wire.request_sequence(requests[1]))})
        self.assertEqual(top((await second)[0], 35), 'j')
        self.assertFalse(first.done())
        await self.reply('DC', **{'35': '8', '790': 'first'})
        self.assertEqual(top((await first)[0], 790), 'first')
        self.assertFalse(self.client.waiters.buckets)

    async def test_list_cancel_by_orig_id_does_not_consume_other_order_or_leg_replies(self):
        request = Request('F', ((11, 'cancel-list'), (41, 'list-a')))
        def matches_list(msg):
            return top(msg, 35) == 'N' and top(msg, 66) == 'list-a' and top(msg, 431) == '6'
        cancel = asyncio.create_task(self.client.exchange('OE', request, matches_list))
        self.tasks.append(cancel)
        new, _ = self.exchange('leg')
        await self.sessions['OE'].wait_sent(2)
        for list_id in ('list-b', 'list-a'):
            await self.reply(**{'35':'N','66':list_id,'431':'6','73':'1','11':'leg','39':'4'})
        self.assertEqual(top((await cancel)[0], 66), 'list-a')
        self.assertFalse(new.done())
        await self.reply(**{'35':'8','11':'leg'})
        await new
        self.assertFalse(self.client.waiters.buckets)

    async def test_sequence_only_reject_after_transmit_uses_role_and_preserves_other_requests(self):
        first, _ = self.exchange('one')
        second, request = self.exchange('two', 'F')
        await self.sessions['OE'].wait_sent(2)
        sequence = str(self.sessions['OE'].request_sequence(request))
        await self.reply('DC', **{'35':'3','45':sequence})
        self.assertEqual(self.client.output.rows[-1][0], 'unmatched-reject')
        await self.reply('OE', **{'35':'3','45':sequence})
        self.assertEqual(top((await second)[0], 35), '3')
        self.assertFalse(first.done())
        await self.reply('OE', **{'35':'8','11':'one'})
        await first
        self.assertFalse(self.client.waiters.buckets)

    async def test_business_reject_by_id_only_isolated_from_other_order(self):
        first, _ = self.exchange('one')
        second, _ = self.exchange('two')
        await self.sessions['OE'].wait_sent(2)
        await self.reply(**{'35': 'j', '372': 'D', '379': 'two', '380': '0', '58': 'rate_limited'})
        self.assertEqual(top((await second)[-1], 35), 'j')
        self.assertFalse(first.done())
        self.assertEqual(self.client.pending_requests, {'one'})
        with self.assertRaises(CommandError):
            self.client.report(second.result())
        await self.reply(**{'35': '8', '11': 'one'})
        await first

    async def test_session_reject_by_wire_sequence_before_send_returns(self):
        arrived = asyncio.Event()
        async def immediate_reject(request):
            if request.get(11) == 'two':
                await self.reply(**{'35': '3', '45': str(self.sessions['OE'].request_sequence(request)), '372': 'D', '373': '5'})
                arrived.set()
        self.sessions['OE'].on_send = immediate_reject
        first, _ = self.exchange('one')
        second, _ = self.exchange('two')
        await asyncio.wait_for(arrived.wait(), 1)
        self.assertEqual(top((await second)[0], 35), '3')
        self.assertFalse(first.done())
        await self.reply(**{'35': '8', '11': 'one'})
        await first

    async def test_unknown_conflicting_and_type_only_rejects_never_fan_out(self):
        first, _ = self.exchange('one')
        second, _ = self.exchange('two')
        await self.sessions['OE'].wait_sent(2)
        for fields in ({'35': 'j', '372': 'D', '380': '0'},
                       {'35': 'j', '45': '999', '372': 'D', '379': 'one'},
                       {'35': 'j', '45': '11', '372': 'D', '379': 'two'},
                       {'35': 'j', '45': '11', '372': 'F', '379': 'one'}):
            await self.reply(**fields)
        self.assertFalse(first.done())
        self.assertFalse(second.done())
        self.assertEqual(sum(event == 'unmatched-reject' for event, _ in self.client.output.rows), 4)
        await self.reply(**{'35': '8', '11': 'two'})
        await self.reply(**{'35': '8', '11': 'one'})
        await asyncio.gather(first, second)

    async def test_timeout_does_not_cancel_other_request_or_retry(self):
        self.client.timeout = .03
        first, _ = self.exchange('missing')
        second, _ = self.exchange('confirmed')
        await self.sessions['OE'].wait_sent(2)
        await self.reply(**{'35': '8', '11': 'confirmed'})
        await second
        with self.assertRaisesRegex(Halt, 'outcome may be unknown'):
            await first
        self.assertEqual(self.client.pending_requests, {'missing'})
        self.assertEqual(len(self.sessions['OE'].sent), 2)
        self.assertFalse(self.client.waiters)
        self.assertFalse(self.client.waiters.buckets)
        retry, _ = self.exchange('missing')
        with self.assertRaisesRegex(CommandError, 'outcome is unresolved'):
            await retry
        self.assertEqual(len(self.sessions['OE'].sent), 2)

    async def test_late_reject_after_timeout_does_not_reject_new_request(self):
        self.client.timeout = .01
        old, _ = self.exchange('old')
        with self.assertRaises(Halt):
            await old
        self.client.timeout = 1
        current, _ = self.exchange('current')
        await self.sessions['OE'].wait_sent(2)
        await self.reply(**{'35': 'j', '45': '11', '372': 'D', '379': 'old', '380': '0'})
        self.assertFalse(current.done())
        await self.reply(**{'35': '8', '11': 'current'})
        await current
        self.assertEqual(self.client.pending_requests, {'old'})

    async def test_session_failure_releases_all_unresolved_waiters(self):
        first, _ = self.exchange('one')
        second, _ = self.exchange('two')
        await self.sessions['OE'].wait_sent(2)
        await self.client.queue.put(('ERROR', 'OE disconnected'))
        results = await asyncio.gather(first, second, return_exceptions=True)
        self.assertTrue(all(isinstance(result, Halt) for result in results))
        self.assertEqual(self.client.pending_requests, {'one', 'two'})
        self.assertFalse(self.client.waiters.buckets)

    async def test_simultaneous_connects_share_completed_logon(self):
        self.sessions['OE'].ready.clear()
        first, _ = self.exchange('one')
        second, _ = self.exchange('two')
        await asyncio.sleep(0)
        self.assertEqual(self.sessions['OE'].start_count, 1)
        self.assertFalse(self.sessions['OE'].sent)
        self.sessions['OE'].ready.set()
        await self.sessions['OE'].wait_sent(2)
        await self.reply(**{'35': '8', '11': 'one'})
        await self.reply(**{'35': '8', '11': 'two'})
        await asyncio.gather(first, second)

    async def test_af_fragments_and_md_snapshots_stay_with_their_request(self):
        af1, _ = self.exchange('af1', 'AF', 'DC', done=lambda rows: top(rows[-1], 912) == 'Y')
        af2, _ = self.exchange('af2', 'AF', 'DC', done=lambda rows: top(rows[-1], 912) == 'Y')
        md1, _ = self.exchange('md1', 'V', 'MD', accept=lambda msg: top(msg, 262) == 'md1')
        md2, _ = self.exchange('md2', 'V', 'MD', accept=lambda msg: top(msg, 262) == 'md2')
        await asyncio.gather(self.sessions['DC'].wait_sent(2), self.sessions['MD'].wait_sent(2))
        await self.reply('DC', **{'35': '8', '584': 'af1', '912': 'N'})
        await self.reply('DC', **{'35': '8', '584': 'af2', '912': 'Y'})
        await self.reply('MD', **{'35': 'W', '262': 'md2'})
        self.assertEqual(len(await af2), 1)
        await md2
        self.assertFalse(af1.done())
        self.assertFalse(md1.done())
        await self.reply('DC', **{'35': '8', '584': 'af1', '912': 'Y'})
        await self.reply('MD', **{'35': 'W', '262': 'md1'})
        self.assertEqual(len(await af1), 2)
        await md1

    async def test_long_answer_outlasts_the_timeout_while_it_keeps_arriving(self):
        self.client.timeout = .2
        af, _ = self.exchange('af', 'AF', 'DC', done=lambda rows: top(rows[-1], 912) == 'Y')
        await self.sessions['DC'].wait_sent(1)
        for _ in range(5):
            await asyncio.sleep(.1)
            await self.reply('DC', **{'35': '8', '584': 'af', '912': 'N'})
        await self.reply('DC', **{'35': '8', '584': 'af', '912': 'Y'})
        self.assertEqual(len(await af), 6)

    async def test_messages_that_arrived_together_share_a_commit_and_all_reach_the_answer(self):
        commits = []
        self.client.journal.record_all = lambda rows: commits.append(len(rows))
        af, _ = self.exchange('af', 'AF', 'DC', done=lambda rows: top(rows[-1], 912) == 'Y')
        await self.sessions['DC'].wait_sent(1)
        for index in range(6000):
            self.client.queue.put_nowait(('DC', Message([(35, '8'), (584, 'af'), (912, 'Y' if index == 5999 else 'N')])))
        self.assertEqual(len(await af), 6000)
        self.assertEqual(sum(commits), 6000)
        self.assertLessEqual(len(commits), 6000 // 256 + 2)

    async def test_reject_terminates_fragment_collector_without_final_flag(self):
        af, _ = self.exchange('af', 'AF', 'DC', done=lambda rows: top(rows[-1], 912) == 'Y')
        await self.sessions['DC'].wait_sent(1)
        await self.reply('DC', **{'35': 'j', '372': 'AF', '379': 'af', '380': '6'})
        self.assertEqual(top((await af)[-1], 35), 'j')

    async def test_zero_pacing_never_sleeps_and_positive_pacing_has_no_100_clamp(self):
        await self.client.connect('OE')
        with patch('cli.asyncio.sleep', new_callable=AsyncMock) as sleep:
            await asyncio.gather(*(self.client.send('OE', Request('D', ((11, str(i)),))) for i in range(3)))
            sleep.assert_not_awaited()
        clock = [100.0]
        delays = []
        original_sleep = asyncio.sleep
        async def advance(delay):
            delays.append(delay)
            clock[0] += delay
            await original_sleep(0)
        self.client.cfg['max_application_messages_per_second'] = 250
        self.client.last_send = 100
        with patch('cli.time', SimpleNamespace(monotonic=lambda: clock[0])), patch('cli.asyncio.sleep', side_effect=advance):
            await asyncio.gather(*(self.client.send('OE', Request('D', ((11, str(i + 3)),))) for i in range(3)))
        self.assertEqual(len(delays), 3)
        for delay in delays:
            self.assertAlmostEqual(delay, 1 / 250)

    async def test_send_hook_runs_after_pacing_and_can_stop_unsent_request(self):
        observed = []
        async def reject_before_send(role, request):
            observed.append(request.get(11))
            self.assertTrue(self.client.send_lock.locked())
            raise Halt('paused before wire send')
        self.client.before_send = reject_before_send
        task, _ = self.exchange('unsent')
        with self.assertRaisesRegex(Halt, 'paused before wire send'):
            await task
        self.assertEqual(observed, ['unsent'])
        self.assertFalse(self.sessions['OE'].sent)
        self.assertFalse(self.client.pending_requests)

    async def test_duplicate_inflight_request_identity_is_not_sent_twice(self):
        first, _ = self.exchange('one')
        await self.sessions['OE'].wait_sent(1)
        duplicate, _ = self.exchange('one')
        with self.assertRaisesRegex(CommandError, 'already in flight'):
            await duplicate
        self.assertEqual(len(self.sessions['OE'].sent), 1)
        await self.reply(**{'35': '8', '11': 'one'})
        await first


class WireMetadataTests(unittest.TestCase):
    def test_request_identity_uses_request_id_not_status_target_or_oco_leg(self):
        self.assertEqual(request_identity(Request('H', ((11, 'existing'), (790, 'query')))), ('H', 'query'))
        self.assertEqual(request_identity(Request('E', ((66, 'list'), (73, '2'), (11, 'leg')))), ('E', 'list'))
        self.assertEqual(request_identity(Message([(35, 'AF'), (34, '44'), (584, 'snapshot')])), ('AF', 'snapshot'))

    def test_queued_transact_time_refreshed_without_changing_economic_terms(self):
        request = Request('D', ((11, 'same-id'), (38, '10'), (44, '99'), (60, 'old')))
        with patch('curated_fix.messages.fix_time', return_value='20261223-00:00:00.000'):
            sent = refresh_transact_time(request)
        self.assertEqual(sent.get(60), '20261223-00:00:00.000')
        self.assertEqual([(tag, value) for tag, value in sent.fields if tag != 60],
                         [(tag, value) for tag, value in request.fields if tag != 60])
        self.assertEqual(request.get(60), 'old')


class KnownOrderIndexTests(unittest.TestCase):
    def client(self):
        client = Client.__new__(Client)
        client.known_orders, client.aliases = [], {}
        return client

    @staticmethod
    def order(cl, order_id=None, **extra):
        return {'ids': {cl}, 'cl_ord_id': cl, 'order_id': order_id,
                'symbol': 'btc_usdt', 'side': '1', 'status': '0', **extra}

    @staticmethod
    def target(client, identity):
        return client.target(SimpleNamespace(target=identity, symbol=None, side=None))

    def test_ten_thousand_reports_and_lookups_never_rescan_order_history(self):
        class ScanGuard(list):
            sealed, scans = False, 0
            def __iter__(self):
                self.scans += 1
                if self.sealed:
                    raise AssertionError('linear scan of complete order history')
                return super().__iter__()
        client = self.client()
        client.known_orders = ScanGuard(self.order(str(i)) for i in range(10000))
        # One lazy rebuild supports callers/tests that populated the old list.
        client._ensure_order_indexes()
        client.known_orders.sealed = True
        for i in range(10000):
            cl, oid = str(i), 'oid-' + str(i)
            client.track(Message([(35, '8'), (11, cl), (37, oid), (39, '0'), (14, '0')]))
            self.assertIs(self.target(client, oid), client.known_orders[i])
        self.assertEqual(client.known_orders.scans, 1)
        self.assertEqual(len(client._known_by_order), 10000)

    def test_cancel_replace_aliases_and_changed_order_ids_are_indexed(self):
        client = self.client()
        order = self.order('original', 'oid-original')
        client._append_known_order(order)
        client._bind_request_id(order, 'replace')
        client.track(Message([(35, '8'), (11, 'replace'), (37, 'oid-replaced'), (39, '0')]))
        order['cl_ord_id'] = 'replace'
        client._bind_request_id(order, 'cancel')
        client.track(Message([(35, '8'), (11, 'cancel'), (37, 'oid-replaced'), (39, '4')]))
        for identity in ('original', 'replace', 'cancel', 'oid-replaced'):
            self.assertIs(self.target(client, identity), order)
        self.assertNotIn('oid-original', client._known_by_order)
        self.assertEqual(order['status'], '4')
        self.assertEqual(len(client.known_orders), 1)

    def test_oco_reports_update_only_matching_list_and_generated_children_indexed(self):
        client = self.client()
        parent = self.order('list-one', list_id='list-one')
        one = self.order('leg-one', oco_list_id='list-one')
        two = self.order('leg-two', oco_list_id='list-one')
        outside = self.order('outside', 'oid-outside', oco_list_id='other-list')
        for order in (parent, one, two, outside):
            client._append_known_order(order)
        client.track(Message([(35, 'N'), (66, 'list-one'), (431, '7'), (73, '2'),
                              (11, 'leg-one'), (39, '8'), (11, 'leg-two'), (39, '8')]))
        self.assertEqual([order['status'] for order in (parent, one, two, outside)], ['8', '8', '8', '0'])
        client.track(Message([(35, '8'), (11, 'generated'), (37, 'oid-child'),
                              (21014, 'oid-outside'), (55, 'btc_usdt'), (54, '1'), (39, '0')]))
        child = self.target(client, 'oid-child')
        self.assertEqual(child['parent_order_id'], 'oid-outside')
        client.track(Message([(35, '8'), (11, 'generated'), (37, 'oid-child'), (39, '2'), (14, '5')]))
        self.assertIs(self.target(client, 'generated'), child)
        self.assertEqual(child['filled_quantity'], '5')
        self.assertEqual(len(client.known_orders), 5)

    def test_external_cancel_target_added_once_when_request_id_is_bound(self):
        client = self.client()
        external = self.order('external', 'oid-external')
        client._bind_request_id(external, 'cancel-external')
        client.track(Message([(35, '8'), (11, 'cancel-external'), (37, 'oid-external'), (39, '4')]))
        self.assertEqual(client.known_orders, [external])
        self.assertIs(self.target(client, 'cancel-external'), external)


@unittest.skipUnless(importlib.util.find_spec('quickfix'), 'QuickFIX is required')
class NativeOutboundMetadataTests(unittest.IsolatedAsyncioTestCase):
    async def test_native_out_callbacks_capture_each_role_sequence_and_admin_request(self):
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
        from cryptography.hazmat.primitives import serialization
        from curated_fix import logon
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            key = Ed25519PrivateKey.generate()
            (folder / 'key.pem').write_bytes(key.private_bytes(serialization.Encoding.PEM,
                serialization.PrivateFormat.PKCS8, serialization.NoEncryption()))
            cfg = {'connection': {'host': '127.0.0.1', 'port': 1, 'sender_comp_id': 'TEST',
                'private_key_file': 'key.pem', 'ca_file': 'ca.pem', 'heartbeat_seconds': 5,
                'api_key': logon.public_key_hex(key), 'certificate_sha256': '0' * 64}}
            journal = Journal(folder / 'journal.sqlite3')
            make = create_session_factory(cfg, folder, folder / 'run.sqlite3')
            sessions = {role: make(role, asyncio.Queue(), journal) for role in ('OE', 'DC', 'MD')}
            try:
                for role, kind, tag, seq in [('OE', 'D', 11, 21), ('OE', 'D', 11, 22),
                                             ('DC', 'AF', 584, 9), ('MD', 'V', 262, 4),
                                             ('OE', '1', 112, 23)]:
                    identity = 'req-' + str(seq)
                    request = Request(kind, ((tag, identity),))
                    sessions[role].client._record('OUT', f'35={kind}\x0134={seq}\x01{tag}={identity}\x01')
                    self.assertEqual(sessions[role].request_sequence(request), seq)
                    self.assertFalse(sessions[role].failed.is_set())
                self.assertEqual(sessions['OE'].request_sequence(Request('D', ((11, 'req-21'),))), 21)
                self.assertIn('req-21', sessions['OE'].sent_at_ns)
            finally:
                for session in sessions.values():
                    await session.close()
                journal.close()


if __name__ == '__main__':
    unittest.main()
