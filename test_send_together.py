"""Requests waiting at the same time share their checks, commits and send."""
import asyncio
import unittest
from unittest.mock import patch

from fix_runtime import Halt
from test_gui_pipeline import Wire, make_service, operation, wait_until


class BatchWire(Wire):
    """Records what was already saved when each batch went out."""
    def __init__(self, *args):
        super().__init__(*args)
        self.batches, self.errors, self.saved, self.hold = [], {}, None, None

    async def send_requests(self, requests):
        self.batches.append([r.get(11) for r in requests])
        self.durable = [(self.saved() or {}).get(r.get(11)) for r in requests]
        if self.hold:
            await self.hold.wait()
        results = []
        for request in requests:
            error = self.errors.get(request.get(44))
            if error is None:
                await self.send_request(request)
            results.append(error)
        return results


class SendTogetherTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.service, _ = make_service('100000')
        self.client = self.service.fix
        self.wire = BatchWire('OE', self.client.queue)
        self.wire.saved = lambda: {op.get('request_cl_ord_id'): op['phase']
                                   for op in self.service.store.saved.get('operations', {}).values()}
        self.client.make = lambda role, *_: self.wire
        self.tasks = []

    async def asyncTearDown(self):
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        self.client.pump_task.cancel()

    def start(self, count):
        ops = [operation(self.service, 'op%d' % i, price=str(100 + i)) for i in range(count)]
        tasks = [asyncio.create_task(self.service.perform(op)) for op in ops]
        self.tasks += tasks
        return ops, tasks

    async def test_one_batch_in_order_and_every_request_recorded_before_it_is_sent(self):
        ops, _ = self.start(5)
        await self.wire.wait_sent(5)
        self.assertEqual(self.wire.batches, [[op['request_cl_ord_id'] for op in ops]])
        self.assertEqual(self.wire.durable, ['sending'] * 5)

    async def test_a_request_stopped_by_its_own_check_does_not_hold_up_the_others(self):
        check = self.client.before_send
        async def only_even(role, request):
            if request.get(44) in ('101', '103'):
                raise ValueError('stopped')
            await check(role, request)
        self.client.before_send = only_even
        ops, tasks = self.start(4)
        await self.wire.wait_sent(2)
        await asyncio.gather(tasks[1], tasks[3])
        self.assertEqual([r.get(44) for r in self.wire.sent], ['100', '102'])
        self.assertEqual([op['phase'] for op in ops], ['sending', 'not_sent', 'sending', 'not_sent'])

    async def test_a_failed_send_is_unknown_for_that_request_only(self):
        self.wire.errors['101'] = Halt('refused locally')
        ops, tasks = self.start(3)
        await tasks[1]
        self.assertEqual((ops[1]['status'], ops[1]['error']), ('unknown', 'refused locally'))
        self.assertEqual([ops[0]['status'], ops[2]['status']], ['running', 'running'])

    async def test_cancelled_while_its_batch_is_sent_it_is_unknown_and_the_rest_go_on(self):
        self.wire.hold = asyncio.Event()
        ops, tasks = self.start(3)
        await wait_until(lambda: self.wire.batches)
        tasks[0].cancel()
        with self.assertRaises(asyncio.CancelledError):
            await tasks[0]
        self.wire.hold.set()
        await self.wire.wait_sent(3)
        self.assertEqual([op['status'] for op in ops], ['unknown', 'running', 'running'])

    async def test_nothing_is_sent_if_it_cannot_be_recorded(self):
        ops, tasks = self.start(2)
        with patch.object(self.service.store, 'save_changes', side_effect=OSError('disk full')):
            await wait_until(lambda: hasattr(self.client, '_sender') and self.client._sender.done())
        await asyncio.gather(*tasks, return_exceptions=True)
        self.assertFalse(self.wire.batches)
        self.assertEqual({op['status'] for op in ops}, {'unknown'})

    async def test_finished_operation_is_durable_when_perform_returns(self):
        self.wire.errors['100'] = Halt('refused locally')
        ops, tasks = self.start(1)
        await tasks[0]
        self.assertEqual(self.service.store.saved['operations']['op0']['status'], 'unknown')


if __name__ == '__main__':
    unittest.main()
