"""Final-send repricing decisions use current prices without live transport."""
import asyncio
from decimal import Decimal as D
import time
from types import SimpleNamespace as NS
import unittest
from unittest.mock import Mock

from gui_core import GuiClient, Service


class RepriceSendGuardTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        service = Service.__new__(Service)
        market = NS(symbol='eur_jpy', market_id='eur_jpy', tick=D('.1'),
                    lot=D('.01'), min_notional=D(1), paused=False)
        service.fix = NS(markets={'eur_jpy':market}, failure=None, sub_names={'gui':'test'})
        service.connected = True
        service.fix_lock = asyncio.Lock()
        service.orders = {'order-1':dict(order_id='order-1', owner='maker',
            symbol='eur_jpy', side='1', price='97', status='0', leaves='1')}
        service.jobs = {'maker':dict(id='maker', settings=dict(
            depth_model='every_tick_bands_v2',
            bands=[dict(percent='2', bid_target='100', ask_target='100')]))}
        service.stop_events = {'maker':asyncio.Event()}
        service.pause_events = {'maker':asyncio.Event()}
        service.books = {'eur_jpy':NS(updated=time.monotonic(), bids={}, asks={})}
        service.book_errors = {}
        service.prices = NS(get=Mock(return_value=D(100)))
        service.own_quantity_at = Mock(return_value=D(0))
        service.save = Mock()
        self.operation = dict(id='cancel-1', kind='cancel', job_id='maker', phase='queued',
            payload=dict(order_id='order-1', cancel_reason='reprice'))
        service.current_operation = self.operation
        self.service = service
        self.client = GuiClient.__new__(GuiClient)
        self.client.service = service
        self.request = NS(msg_type='F', get=lambda tag:'test-cancel')

    async def assert_not_sent(self, reason):
        with self.assertRaisesRegex(ValueError, reason):
            await self.client.before_send('OE', self.request)
        self.assertEqual(self.operation['phase'], 'not_sent')
        self.assertNotIn('submitted_at', self.operation)
        self.assertNotIn('request_cl_ord_id', self.operation)
        self.assertEqual(self.service.orders['order-1']['status'], '0')

    async def test_unavailable_reference_after_queueing_preserves_the_order(self):
        await self.service.fix_lock.acquire()
        send = asyncio.create_task(self.client.before_send('OE', self.request))
        await asyncio.sleep(0)
        self.assertFalse(send.done())
        self.service.prices.get.side_effect = ValueError('Reference temporarily unavailable')
        self.service.fix_lock.release()
        with self.assertRaisesRegex(ValueError, 'Reference temporarily unavailable'):
            await send
        self.assertEqual(self.operation['phase'], 'not_sent')
        self.assertNotIn('submitted_at', self.operation)
        self.assertEqual(self.service.orders['order-1']['status'], '0')

    async def test_missing_book_or_metadata_cannot_authorize_repricing_cancel(self):
        for missing in ('book', 'metadata', 'book_error'):
            with self.subTest(missing=missing):
                self.setUp()
                if missing == 'book':self.service.books.clear()
                elif missing == 'metadata':self.service.fix.markets.clear()
                else:self.service.book_errors['eur_jpy']='Waiting for snapshot'
                await self.assert_not_sent('Automatic repricing cancellation was not sent')

    async def test_recovered_reference_that_makes_old_order_valid_discards_old_cancel(self):
        # The order at 97 was outside the former 100 +/- 2% grid. It belongs
        # inside the new 98 grid and must survive its obsolete queued cancel.
        self.service.prices.get.return_value = D(98)
        await self.assert_not_sent('valid in the current price grid')

    async def test_guard_failure_is_durable_not_sent_rather_than_unknown(self):
        self.service.prices.get.side_effect = ValueError('Reference temporarily unavailable')
        self.service.log = Mock()
        async def dispatch(operation):
            await self.client.before_send('OE', self.request)
        self.service.dispatch = dispatch
        await self.service.perform(self.operation)
        self.assertEqual((self.operation['status'], self.operation['phase']), ('failed', 'not_sent'))
        self.assertNotIn('submitted_at', self.operation)
        self.assertIn('Reference temporarily unavailable', self.operation['error'])
        self.assertEqual(self.service.orders['order-1']['status'], '0')

    async def test_still_invalid_order_can_be_repriced_with_a_valid_current_reference(self):
        await self.client.before_send('OE', self.request)
        self.assertEqual(self.operation['phase'], 'sending')
        self.assertEqual(self.operation['request_cl_ord_id'], 'test-cancel')
        self.assertIn('submitted_at', self.operation)
        self.service.prices.get.assert_called_once_with('eur_jpy', False)
        self.service.save.assert_not_called()
        self.client.before_transmit()
        self.service.save.assert_called_once()
        # before_send changes only request state; the OE outcome remains the
        # authority for whether an already-sent cancellation closed the order.
        self.assertEqual(self.service.orders['order-1']['status'], '0')

    async def test_pausing_withdraws_only_automatic_cancellation(self):
        self.service.pause_events['maker'].set()
        await self.assert_not_sent('paused or stopped')

    async def test_explicit_cancel_bypasses_reference_and_pause_checks(self):
        self.operation['payload'].pop('cancel_reason')
        self.service.prices.get.side_effect = ValueError('Reference temporarily unavailable')
        self.service.pause_events['maker'].set()
        self.service.stop_events['maker'].set()
        self.service.books.clear()
        await self.client.before_send('OE', self.request)
        self.assertEqual(self.operation['phase'], 'sending')
        self.assertIn('submitted_at', self.operation)
        self.service.prices.get.assert_not_called()


if __name__ == '__main__':
    unittest.main()
