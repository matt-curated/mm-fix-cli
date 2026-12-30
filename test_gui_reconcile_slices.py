"""A reconciliation of thousands of open orders shares the loop with quoting."""
import asyncio
import time
import unittest
from unittest.mock import patch

import cli
from fix_codec import Message
from test_gui_pipeline import Wire, make_service, wait_until


def report(index, request=None, last=False, status='0', cl=None, filled='0', at='20261223-09:00:00.000'):
    fields = [(35, '8'), (11, cl or 'cl%d' % index), (37, 'o%d' % index), (17, '%s-%d' % (request, index)),
              (39, status), (150, 'I' if request else status), (55, 'btc_usdt'), (54, '2'), (40, '2'), (38, '5'),
              (44, str(1000 + index)), (14, filled), (151, '5' if filled == '0' else '4'), (60, at)]
    if request:
        fields += [(584, request), (912, 'Y' if last else 'N')]
    return Message(fields)


class ReconcileSlicesTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.service, self.oe = make_service()
        self.client, self.count, self.changed = self.service.fix, 1500, {}
        self.dc = Wire('DC', self.client.queue)
        self.client.make = lambda role, *_: self.dc if role == 'DC' else self.oe

        async def answer(request):
            for index in range(self.count):
                self.client.queue.put_nowait(('DC', self.changed.get(index, lambda r, last: report(index, r, last))(
                    request.get(584), index == self.count - 1)))
        self.dc.on_send = answer
        await self.service.refresh_orders()

    async def asyncTearDown(self):
        self.client.pump_task.cancel()

    async def test_order_reply_is_handled_before_the_reports_already_waiting(self):
        self.client.history.clear()
        for index in range(500):
            self.client.queue.put_nowait(('DC', report(index, 'af')))
        self.client.queue.put_nowait(('OE', report(9000)))
        await wait_until(lambda: 'o9000' in self.service.orders)
        self.assertEqual(self.client.history[0][0], 'OE')

    async def test_older_status_report_cannot_reopen_an_order_cancelled_ahead_of_it(self):
        self.service._order_refresh_versions = {}
        self.client.queue.put_nowait(('DC', report(3, 'af')))
        self.client.queue.put_nowait(('OE', report(3, status='4', at='20261223-10:00:00.000')))
        await wait_until(lambda: self.client.queue.empty() and len(self.client.history) >= 1000)
        await asyncio.sleep(.01)
        self.assertEqual(self.service.orders['o3']['status'], '4')
        self.assertEqual(self.service.open_order_count(), self.count - 1)

    async def test_other_tasks_run_between_slices(self):
        # Simulate work per delivered DC report. Faster CPUs must not fail
        # merely for processing 1,500 reports in fewer wall-clock slices.
        delivered, observations = 0, set()
        receive = self.client.receive

        def measured(role, msg):
            nonlocal delivered
            receive(role, msg)
            if role == 'DC':delivered += 1

        with patch.object(self.client, 'receive', measured), patch.object(cli, 'time', wraps=time) as clock:
            clock.monotonic.side_effect = lambda: delivered * 0.0001
            refresh = asyncio.create_task(self.service.refresh_orders())
            while not refresh.done():
                await asyncio.sleep(0)
                if 0 < delivered < self.count:observations.add(delivered)
            await refresh
        self.assertEqual(delivered, self.count)
        self.assertGreater(len(observations), self.count * 0.00005 / cli.SLICE_SECONDS)

    async def test_unchanged_orders_are_neither_saved_nor_announced_and_changed_ones_are(self):
        self.service.store.saved.clear()
        self.service.market_versions.clear()
        await self.service.refresh_orders()
        self.assertNotIn('orders', self.service.store.saved)
        self.assertEqual(self.service.market_versions, {})
        self.assertEqual(self.service.open_order_count(), self.count)

        self.changed[7] = lambda request, last: report(7, request, last, status='1', filled='1')
        await self.service.refresh_orders()
        self.assertEqual(set(self.service.store.saved['orders']), {'o7'})
        self.assertEqual(self.service.orders['o7']['filled'], '1')
        self.assertEqual(self.service.market_versions, {'btc_usdt': 1})

    async def test_order_missing_from_the_answer_is_closed_and_listed_again_when_it_returns(self):
        self.count = 1499
        await self.service.refresh_orders()
        self.assertFalse(self.service.orders['o1499']['listed_open'])
        self.count = 1500
        await self.service.refresh_orders()
        self.assertTrue(self.service.orders['o1499']['listed_open'])
        self.assertEqual(self.service.open_order_count(), 1500)

    async def test_backlog_beyond_the_limit_still_fails_the_client(self):
        limit, cli.MAX_QUEUED_MESSAGES = cli.MAX_QUEUED_MESSAGES, 100
        try:
            for index in range(101):
                self.client.queue.put_nowait(('DC', report(index, 'af')))
            await wait_until(lambda: self.client.failure)
        finally:
            cli.MAX_QUEUED_MESSAGES = limit
        self.assertEqual(self.client.failure, 'application receive backlog')


if __name__ == '__main__':
    unittest.main()
