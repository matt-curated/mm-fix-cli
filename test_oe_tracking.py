"""OE-driven state, duplicate protection, notifications and managed fast path."""
import asyncio
from collections import deque
from decimal import Decimal as D
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace as NS
import unittest
from unittest.mock import AsyncMock, Mock, patch

from fix_codec import Message
from fix_runtime import Book
from gui_core import Capture, GuiClient, Service
from gui_funds import Funds


def service():
    s = Service.__new__(Service)
    s.orders, s.ownership, s.books, s.book_errors = {}, {'cl-1':'job'}, {}, {}
    s.market_events, s.market_versions, s.market_signals = {}, {}, {}
    s.dirty_orders, s.funding_reservations = {}, {}
    s.urgent_markets = set(); s.maker_wakeup = asyncio.Event()
    s._order_refresh_versions = None; s.reconcile_lock = asyncio.Lock()
    s.fix = None; s.save = Mock(); s.log = Mock()
    return s


def client(s):
    c = GuiClient.__new__(GuiClient)
    c.service = s; c.known_orders = []; c.history = deque(maxlen=1000)
    return c


def report(**changes):
    fields = {35:'8', 11:'cl-1', 37:'order-1', 55:'btc_usdt', 54:'1', 38:'2',
              44:'100', 14:'0', 151:'2', 39:'0', 150:'0', 17:'exec-1', 40:'2',
              60:'20261222-12:00:00.000'}
    fields.update({int(k):v for k,v in changes.items()})
    return Message(list(fields.items()))


def receive(c, msg, role='OE'):
    c.history.append((role, msg)); c.track(msg)


class TrackingTests(unittest.IsolatedAsyncioTestCase):
    def test_new_ack_wakes_normal_queue_and_partial_fill_is_urgent(self):
        s=service();c=client(s)
        receive(c,report())
        self.assertEqual(s.orders['order-1']['owner'],'job')
        self.assertEqual(s.orders['order-1']['leaves'],'2')
        self.assertTrue(s.maker_wakeup.is_set());self.assertTrue(s.market_events['btc_usdt'].is_set())
        self.assertNotIn('btc_usdt',s.urgent_markets)
        version=s.market_versions['btc_usdt'];s.maker_wakeup.clear()
        receive(c,report(**{'14':'1','151':'1','39':'1','150':'F','17':'exec-2'}))
        self.assertEqual(s.orders['order-1']['filled'],'1')
        self.assertGreater(s.market_versions['btc_usdt'],version)
        self.assertIn('btc_usdt',s.urgent_markets)
        self.assertEqual(s.market_signals['btc_usdt']['exec_type'],'F')

    def test_duplicate_and_older_dc_cannot_restore_filled_quantity(self):
        s=service();c=client(s)
        fill=report(**{'14':'1','151':'1','39':'1','150':'F','17':'exec-2'})
        receive(c,fill);version=s.market_versions['btc_usdt']
        receive(c,fill,'DC')
        receive(c,report(**{'17':'older-query','150':'I'}),'DC')
        self.assertEqual(s.orders['order-1']['leaves'],'1')
        self.assertEqual(s.market_versions['btc_usdt'],version)

    def test_terminal_cannot_be_resurrected_and_cancel_is_urgent(self):
        s=service();c=client(s)
        receive(c,report());receive(c,report(**{'39':'4','150':'4','151':'0','17':'cancel'}))
        receive(c,report(**{'17':'old-DC'}),'DC')
        self.assertEqual(s.orders['order-1']['status'],'4')
        self.assertFalse(s.orders['order-1']['listed_open'])
        self.assertIn('btc_usdt',s.urgent_markets)

    def test_rejection_without_order_id_wakes_affected_market(self):
        s=service();c=client(s)
        receive(c,report(**{'37':'NONE','39':'8','150':'8','151':'0'}))
        self.assertEqual(s.orders,{})
        self.assertEqual(s.market_signals['btc_usdt']['reason'],'oe_reject')
        self.assertIn('btc_usdt',s.urgent_markets)

    def test_snapshot_body_does_not_overwrite_an_oe_change_after_request(self):
        s=service();c=client(s)
        receive(c,report())
        s._order_refresh_versions={'order-1':s.orders['order-1']['oe_revision']}
        receive(c,report(**{'14':'1','151':'1','39':'1','150':'F','17':'fill'}))
        receive(c,report(**{'584':'snapshot','14':'1','151':'0.5','39':'1','17':'stale-snapshot'}),'DC')
        self.assertEqual(s.orders['order-1']['leaves'],'1')

    def test_empty_snapshot_and_multi_market_updates_notify_each_market(self):
        s=service();c=client(s)
        for symbol,mid in [('btc_usdt','btc'),('eth_usdt','eth')]:
            s.books[mid]=Book(NS(symbol=symbol,market_id=mid,tick=D('.01')))
            receive(c,Message([(35,'W'),(48,mid),(22,'8'),(21009,'0'),(21032,'1'),(268,'0')]),'MD')
            self.assertGreater(s.books[mid].updated,0)
            self.assertEqual(s.books[mid].bids,{})
            self.assertTrue(s.market_events[symbol].is_set())
        fields=[(35,'X'),(268,'2')]
        for mid in ('btc','eth'):
            fields += [(279,'0'),(269,'0'),(48,mid),(22,'8'),(21009,'0'),(270,'100'),(271,'1'),(21032,'2')]
        receive(c,Message(fields),'MD')
        self.assertEqual(s.book_errors,{})
        self.assertTrue(all(b.bids=={D(100):D(1)} for b in s.books.values()))

    def test_connection_error_wakes_all_known_markets(self):
        s=service();s.notify_market('btc_usdt');s.notify_market('eth_usdt')
        for e in s.market_events.values():e.clear()
        s.maker_wakeup.clear()
        Capture(s).emit('session-error',error='Disconnected')
        self.assertTrue(s.maker_wakeup.is_set())
        self.assertEqual(s.urgent_markets,{'btc_usdt','eth_usdt'})

    def test_multiple_dirty_orders_survive_later_market_data_and_new_ack(self):
        s=service();c=client(s)
        receive(c,report(**{'37':'order-1','14':'1','151':'1','39':'1','150':'F','17':'fill-1'}))
        receive(c,report(**{'37':'order-2','14':'1','151':'1','39':'1','150':'F','17':'fill-2'}))
        s.notify_market('btc_usdt','market_data')
        receive(c,report(**{'37':'order-3','17':'new-3'}))
        self.assertEqual(s.dirty_orders['btc_usdt'],{'order-1','order-2'})
        self.assertIn('btc_usdt',s.urgent_markets)


class ReconciliationTests(unittest.IsolatedAsyncioTestCase):
    async def test_snapshot_absence_does_not_hide_new_oe_ack(self):
        s=service();c=client(s)
        async def command(args):
            receive(c,report())
            return []
        s.command=AsyncMock(side_effect=command)
        await s.refresh_orders()
        self.assertTrue(s.orders['order-1']['listed_open'])
        self.assertIsNone(s._order_refresh_versions)
        # A subsequent coherent snapshot can mark that order absent.
        s.command=AsyncMock(return_value=[])
        await s.refresh_orders()
        self.assertFalse(s.orders['order-1']['listed_open'])
        self.assertIn('btc_usdt',s.urgent_markets)

    async def test_managed_ack_does_not_query_whole_account_after_each_order(self):
        s=service();s.require_connected=Mock();s.operations={}
        s.fix=NS(markets={'btc_usdt':NS(min_notional=D(1))},validate_terms=Mock())
        s.refresh_orders=AsyncMock()
        async def command(args,op):op['phase']='acknowledged'
        s.command=AsyncMock(side_effect=command)
        payload=dict(symbol='btc_usdt',side='buy',quantity='2',price='100')
        await s.dispatch(dict(kind='order',payload=payload,job_id='job'))
        s.refresh_orders.assert_not_awaited()
        await s.dispatch(dict(kind='order',payload=payload,job_id=None))
        s.refresh_orders.assert_awaited_once()

    async def test_managed_cancel_uses_ack_terminal_state_without_mass_refresh(self):
        s=service();s.orders={'order-1':dict(order_id='order-1',symbol='btc_usdt',side='1',owner='job',status='0')}
        s.refresh_orders=AsyncMock()
        async def command(args,op):
            op['phase']='acknowledged';s.orders['order-1']['status']='4'
        s.command=AsyncMock(side_effect=command)
        await s.dispatch(dict(kind='cancel',job_id='job',payload={'order_id':'order-1'}))
        s.refresh_orders.assert_not_awaited()
        self.assertEqual(s.open_orders('job'),[])

    async def test_unknown_outcome_is_not_retried_or_treated_as_ack(self):
        s=service();s.require_connected=Mock();s.operations={}
        s.fix=NS(markets={'btc_usdt':NS(min_notional=D(1))},validate_terms=Mock())
        s.refresh_orders=AsyncMock()
        async def command(args,op):
            op['phase']='sending';raise TimeoutError('No response')
        s.command=AsyncMock(side_effect=command)
        op=dict(id='op',kind='order',job_id='job',payload=dict(symbol='btc_usdt',side='buy',quantity='2',price='100'))
        await s.perform(op)
        self.assertEqual(op['status'],'unknown')
        s.command.assert_awaited_once();s.refresh_orders.assert_not_awaited()

    async def test_pause_is_rechecked_after_waiting_for_fix_lock(self):
        s=service();s.require_connected=Mock();s.fix_lock=asyncio.Lock()
        s.fix=NS(execute=AsyncMock());s.jobs={'job':{'id':'job','settings':{}}}
        s.stop_events={'job':asyncio.Event()};s.pause_events={'job':asyncio.Event()}
        op=dict(kind='order',job_id='job',payload={'symbol':'btc_usdt'})
        await s.fix_lock.acquire()
        task=asyncio.create_task(s.command(['order'],op))
        await asyncio.sleep(0)
        s.pause_events['job'].set();s.fix_lock.release()
        with self.assertRaisesRegex(ValueError,'paused'):
            await task
        self.assertEqual(op['phase'],'not_sent')
        s.fix.execute.assert_not_awaited()

    async def test_snapshot_prioritizes_open_orders_and_reports_truncation(self):
        s=service();s.jobs={};s.operations={};s.profiles={};s.logs=[]
        s.cfg={'expected_mm_id':4,'owner':'native','expected_evm':'evm'}
        s.connected=False;s.refresh_error=None;s.last_refresh=None
        s.prices=NS(rows=lambda:[]);s.funds=NS(rows=lambda:[],updated=None)
        for i in range(1005):
            s.orders[str(i)]=dict(order_id=str(i),status='0',listed_open=True)
        s.orders['terminal']=dict(order_id='terminal',status='4')
        state=s.snapshot()
        self.assertEqual(len(state['orders']),1000)
        self.assertEqual(state['open_orders_total'],1005)
        self.assertEqual(state['orders_total'],1006)
        self.assertTrue(state['open_orders_truncated'])
        self.assertTrue(all(row['status']=='0' for row in state['orders']))


class FundingReservationTests(unittest.IsolatedAsyncioTestCase):
    def configured(self):
        s=service();s.require_connected=Mock();s.fix_lock=asyncio.Lock();s.capture=NS(rows=[])
        s.stop_events={key:asyncio.Event() for key in ('one','two')};s.pause_events={}
        s.jobs={key:dict(id=key,settings={'bands':[{'percent':'.1'}]}) for key in s.stop_events}
        market=NS(quote_token='USDT',base_token='BTC',reserve_fee_bps=D(0))
        s.fix=NS(markets={'btc_usdt':market},execute=None)
        s.prices=NS(get=lambda *a:D(100))
        s.funds=NS(available=lambda token:D(100),balances_snapshot_started_monotonic=0)
        return s

    def operation(self, key):
        return dict(id=key,kind='order',job_id=key,payload=dict(symbol='btc_usdt',side='buy',
                    quantity='.6',price='100',planned_reference='100'))

    async def test_two_jobs_cannot_spend_same_usdt_snapshot(self):
        s=self.configured()
        async def execute(args):s.current_operation['phase']='acknowledged'
        s.fix.execute=AsyncMock(side_effect=execute)
        first,second=self.operation('one'),self.operation('two')
        await s.command(['order','btc_usdt','buy','.6','--price','100'],first)
        with self.assertRaisesRegex(ValueError,'account-wide reservations'):
            await s.command(['order','btc_usdt','buy','.6','--price','100'],second)
        self.assertEqual(second['phase'],'not_sent')
        s.fix.execute.assert_awaited_once()
        self.assertEqual(s.available_for_maker('USDT'),D(40))

    async def test_snapshot_started_before_ack_does_not_clear_reservation(self):
        s=self.configured();op=self.operation('one')
        s.reserve_order_funds(op);op['phase']='acknowledged'
        with patch('gui_core.time.monotonic',return_value=20):s.settle_order_funds(op)
        # Response arrived after the ACK, but its request began before it.
        s.funds.balances_snapshot_started_monotonic=19
        self.assertEqual(s.available_for_maker('USDT'),D(40))
        s.funds.balances_snapshot_started_monotonic=21
        self.assertEqual(s.available_for_maker('USDT'),D(100))
        self.assertEqual(op['funding_reservation']['status'],'reflected')

    async def test_unknown_keeps_debit_and_definitive_reject_releases(self):
        s=self.configured();op=self.operation('one')
        s.reserve_order_funds(op);op['phase']='sending';s.settle_order_funds(op)
        s.funds.balances_snapshot_started_monotonic=1e20
        self.assertEqual(s.available_for_maker('USDT'),D(40))
        op['phase']='rejected';s.settle_order_funds(op)
        self.assertEqual(s.available_for_maker('USDT'),D(100))

    async def test_balance_snapshot_marker_published_only_after_success(self):
        funds=Funds.__new__(Funds);funds.connect=AsyncMock();funds.tokens={'USDT':{}}
        funds.balances=[{'old':True}];funds.balances_snapshot_started_monotonic=0
        funds.rows=lambda:funds.balances
        entered=asyncio.Event();release=asyncio.Event()
        async def call(method,payload):
            entered.set();await release.wait();return [{'new':True}]
        funds.client=NS(call=AsyncMock(side_effect=call))
        task=asyncio.create_task(funds.refresh(wallet=False));await entered.wait()
        started=funds.balances_started_monotonic
        self.assertGreater(started,0)
        self.assertEqual(funds.balances_snapshot_started_monotonic,0)
        release.set();await task
        self.assertEqual(funds.balances_snapshot_started_monotonic,started)
        self.assertEqual(funds.balances,[{'new':True}])

    async def test_out_of_order_balance_responses_do_not_replace_newer_snapshot(self):
        funds=Funds.__new__(Funds);funds.connect=AsyncMock();funds.tokens={'USDT':{}}
        funds.balances=[];funds.balances_snapshot_started_monotonic=None;funds.rows=lambda:funds.balances
        first_entered=asyncio.Event();release_first=asyncio.Event();calls=[]
        async def call(method,payload):
            calls.append(1)
            if len(calls)==1:
                first_entered.set();await release_first.wait();return ['old']
            return ['new']
        funds.client=NS(call=AsyncMock(side_effect=call))
        first=asyncio.create_task(funds.refresh(wallet=False));await first_entered.wait()
        first_started=funds.balances_started_monotonic
        await funds.refresh(wallet=False)
        latest=funds.balances_snapshot_started_monotonic
        release_first.set();await first
        self.assertEqual(funds.balances,['new'])
        self.assertEqual(funds.balances_snapshot_started_monotonic,latest)
        self.assertGreater(latest,first_started)

    async def test_restart_interrupts_paused_jobs_and_preserves_unknown_reservation(self):
        cfg=dict(desk_url='wss://desk.testnet.curated.finance', owner='0x'+'11'*20,
                 expected_mm_id=4, expected_evm='0x'+'22'*20,
                 network=dict(rpc_url='https://rpc.testnet.curated.finance',chain_id=111111111111),
                 fix_config='none.json')
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            value=dict(jobs={x:{'id':x,'status':x} for x in ('pausing','paused','cancelling')},
                       operations={'op':dict(id='op',kind='order',status='running',reservation_id='op',
                           funding_reservation=dict(token='USDT',amount='60',status='pending',committed_at=None))})
            (root/'gui-state.json').write_text(json.dumps(value))
            s=Service(cfg,root,root)
            self.assertTrue(all(j['status']=='interrupted' for j in s.jobs.values()))
            self.assertEqual(s.operations['op']['status'],'unknown')
            self.assertEqual(s.funding_reservations['op']['amount'],'60')
            self.assertIsNone(s.funding_reservations['op']['committed_at'])


if __name__=='__main__':unittest.main()
