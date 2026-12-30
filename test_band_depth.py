import asyncio
from datetime import datetime, timezone
from decimal import Decimal as D
from types import SimpleNamespace as NS
import time
import unittest
from unittest.mock import AsyncMock, Mock, patch

from band_depth import DEFAULT_BANDS, validate_bands, plan_quotes, measure_depth
from external_prices import ExternalPrices, swissquote_quote, midpoint
from gui_strategies import Context, validate_settings, update_depth, reference_for
from gui_strategies import action


def market(tick='.01', lot='.0001'):
    return NS(symbol='btc_usdt', market_id='btc', tick=D(tick), lot=D(lot), paused=False,
              min_notional=D(1), maker_fee_bps=D(10), reserve_fee_bps=D(20),
              base_token='btc', quote_token='usdt')


def orders(quotes, owner='job'):
    return [dict(q, owner=owner, status='0', listed_open=True, leaves=q['quantity'],
                 side='1' if q['side']=='buy' else '2', order_id=str(i), filled='0') for i,q in enumerate(quotes)]


class BandTests(unittest.TestCase):
    def test_targets_are_cumulative_and_symmetric_not_added(self):
        quotes = plan_quotes(market(), D(100), DEFAULT_BANDS)
        depth = measure_depth(orders(quotes), 'job', 'btc_usdt', D(100), DEFAULT_BANDS)
        self.assertEqual(len(quotes), 6)
        for row in depth:
            for side in ('bid', 'ask'):
                self.assertTrue(row[side+'_met'])
                self.assertLess(D(row[side+'_actual']) - D(row[side+'_target']), D('.03'))
        self.assertLess(D(depth[-1]['bid_actual']), D('100001'))
        self.assertLess(D(depth[-1]['ask_actual']), D('100001'))

    def test_only_owned_live_leaves_inside_each_side_count(self):
        row = dict(symbol='btc_usdt', owner='job', side='1', price='99.9', leaves='2',
                   quantity='1000', filled='998', status='1', listed_open=True)
        rows = [row, dict(row, owner='manual'), dict(row, status='A'), dict(row, status='4'),
                dict(row, listed_open=False), dict(row, price='100.01'), dict(row, price='99.8999'),
                dict(row, symbol='eth_usdt'), dict(row, leaves='0'),
                dict(row, side='2', price='100.1', leaves='3')]
        b = measure_depth(rows, 'job', 'btc_usdt', D(100), DEFAULT_BANDS)[0]
        self.assertEqual(D(b['bid_actual']), D('199.8'))
        self.assertEqual(D(b['ask_actual']), D('300.3'))
        self.assertEqual(D(b['bid_shortfall']), D('9800.2'))
        self.assertFalse(b['bid_met'])

    def test_partial_fill_and_reference_move_remove_coverage(self):
        rows = orders(plan_quotes(market(), D(100), DEFAULT_BANDS))
        rows[0]['leaves'] = '0.1'
        self.assertFalse(measure_depth(rows,'job','btc_usdt',D(100),DEFAULT_BANDS)[0]['bid_met'])
        moved = measure_depth(rows,'job','btc_usdt',D(101),DEFAULT_BANDS)[0]
        self.assertEqual(D(moved['bid_actual']),0)
        self.assertEqual(D(moved['ask_actual']),0)

    def test_stale_reference_cannot_report_met(self):
        rows = orders(plan_quotes(market(), D(100), DEFAULT_BANDS))
        measured = measure_depth(rows,'job','btc_usdt',D(100),DEFAULT_BANDS,fresh=False)
        self.assertTrue(all(not x['bid_met'] and not x['ask_met'] for x in measured))

    def test_coarse_tick_or_post_only_conflict_is_unreachable(self):
        for m,bid,ask in [(market('1'),None,None),(market(),D(101),None),(market(),None,D(99))]:
            with self.assertRaisesRegex(ValueError,'no post-only tick'):
                plan_quotes(m,D(100),DEFAULT_BANDS,bid,ask)

    def test_feasible_rounding_stays_in_band_and_preserves_lots(self):
        m=market('.1','.03')
        quotes=plan_quotes(m,D('100.03'),DEFAULT_BANDS)
        for q in quotes:
            self.assertEqual(D(q['price'])%m.tick,0)
            self.assertEqual(D(q['quantity'])%m.lot,0)
        self.assertTrue(all(x['bid_met'] and x['ask_met'] for x in measure_depth(orders(quotes),'job','btc_usdt',D('100.03'),DEFAULT_BANDS)))

    def test_duplicate_ticks_merge_and_min_notional_can_cover_outer_target(self):
        bands=validate_bands([{'percent':'.1','bid_target':'1','ask_target':'1'}, {'percent':'.11','bid_target':'2','ask_target':'2'}])
        m=market('.1');m.min_notional=D(5)
        quotes=plan_quotes(m,D('100.05'),bands)
        self.assertEqual(len(quotes),2)
        self.assertTrue(all(x['bid_met'] and x['ask_met'] for x in measure_depth(orders(quotes),'job','btc_usdt',D('100.05'),bands)))

    def test_rejects_invalid_bands_and_legacy_profiles(self):
        for bands in [[],list(reversed(DEFAULT_BANDS)),[dict(DEFAULT_BANDS[0],bid_target='-1')],
                      [DEFAULT_BANDS[0],dict(DEFAULT_BANDS[1],bid_target='9000')]]:
            with self.assertRaises(ValueError): validate_bands(bands)
        with self.assertRaisesRegex(ValueError,'Legacy'):
            validate_settings({'symbols':['btc_usdt'],'levels':3})
        self.assertEqual(validate_settings({'symbols':['btc_usdt']})['bands'],DEFAULT_BANDS)

    def test_external_reference_does_not_follow_venue_book(self):
        m=market();p=validate_settings({'symbols':['btc_usdt']})
        s=NS(books={'btc':NS(updated=time.monotonic(),bids={D(1):D(5)},asks={D(2):D(5)})},
             book_errors={},prices=NS(get=lambda *a:D(100)),open_orders=lambda *a:[])
        self.assertEqual(reference_for(s,m,p)[0],D(100))


class PriceTests(unittest.TestCase):
    def test_all_42_are_mapped_and_stablecoin_pairs_are_distinct(self):
        p=ExternalPrices()
        rows=p.rows()
        self.assertEqual(len(rows),42)
        self.assertEqual(sum(r.get('reference_kind')=='treasury' for r in rows),14)
        self.assertFalse(any(r['eligible'] for r in rows))
        self.assertNotEqual(p.specification('btc_usdt')['source_url'],p.specification('btc_usdc')['source_url'])
        self.assertNotIn('CNH',p.specification('eur_cny')['source_url'])

    def test_receipt_age_failure_and_source_timestamp(self):
        p=ExternalPrices();now=time.time()
        p.store('btc_usdt',100,now)
        self.assertEqual(p.get('btc_usdt'),100)
        p.data['btc_usdt']['received_monotonic']-=21
        with self.assertRaisesRegex(ValueError,'older'):p.get('btc_usdt')
        p.store('btc_usdt',100,now);p.errors['btc_usdt']='Feed unavailable'
        self.assertEqual(p.get('btc_usdt'),100)
        self.assertEqual(p.row('btc_usdt')['refresh_error'],'Feed unavailable')
        self.assertIn('latest refresh failed',p.row('btc_usdt')['reason'])
        p.data['btc_usdt']['received_monotonic']-=21
        with self.assertRaisesRegex(ValueError,'older'):p.get('btc_usdt')
        p.store('eur_usd','1.1',now,published_epoch=now-25)
        self.assertEqual(p.row('eur_usd')['status'],'stale')
        p.store('eur_usd','1.1',now,published_epoch=now+20)
        self.assertFalse(p.row('eur_usd')['eligible'])

    def test_failed_refresh_preserves_fx_quote_only_within_original_timestamps(self):
        p=ExternalPrices();now=time.time()
        p.store('eur_jpy','173',now,published_epoch=now-10)
        received=p.data['eur_jpy']['received_monotonic']
        p.errors['eur_jpy']='Request timed out'
        self.assertEqual(p.get('eur_jpy'),D('173'))
        self.assertEqual(p.data['eur_jpy']['received_monotonic'],received)
        p.data['eur_jpy']['published_epoch']=now-21
        self.assertFalse(p.row('eur_jpy')['eligible'])
        p.store('eur_jpy','173.01',now,published_epoch=now)
        self.assertEqual(p.get('eur_jpy'),D('173.01'))
        self.assertNotIn('refresh_error',p.row('eur_jpy'))
        self.assertEqual(p.row('eur_jpy')['reason'],'')

    def test_failed_first_fetch_does_not_invent_a_quote(self):
        p=ExternalPrices();p.errors['eur_jpy']='Request timed out'
        row=p.row('eur_jpy')
        self.assertFalse(row['eligible'])
        self.assertEqual(row['reason'],'Request timed out')
        self.assertNotIn('price',row)

    def test_failed_daily_fetch_preserves_opt_in_and_expiry(self):
        p=ExternalPrices();p.store('eur_cny','7.8',time.time(),asof_date=datetime.now(timezone.utc).date().isoformat())
        p.errors['eur_cny']='Request timed out'
        self.assertFalse(p.row('eur_cny')['eligible'])
        self.assertEqual(p.get('eur_cny',True),D('7.8'))
        p.data['eur_cny']['received_monotonic']-=7201
        self.assertFalse(p.row('eur_cny',True)['eligible'])

    def test_swissquote_uses_fresh_provider_timestamp_and_exact_mid(self):
        now=time.time()
        row={'ts':int(now*1000),'topo':{'platform':'test'},'spreadProfilePrices':[
            {'spreadProfile':'elite','bid':'1.07022','ask':'1.07025'}]}
        self.assertEqual(swissquote_quote([row],now)[-1],D('1.070235'))
        with self.assertRaisesRegex(ValueError,'fresh'):swissquote_quote([row],now+21)
        with self.assertRaises(ValueError):midpoint('101','100')
        with self.assertRaises(ValueError):midpoint('90','100')

    def test_daily_benchmark_needs_explicit_opt_in(self):
        p=ExternalPrices();p.store('eur_cny','7.8',time.time(),asof_date=datetime.now(timezone.utc).date().isoformat())
        self.assertFalse(p.row('eur_cny')['eligible'])
        self.assertEqual(p.get('eur_cny',True),D('7.8'))
        p.data['eur_cny']['asof_date']='2000-01-01'
        self.assertFalse(p.row('eur_cny',True)['eligible'])


class MakerTests(unittest.IsolatedAsyncioTestCase):
    async def test_reference_is_checked_after_waiting_for_fix_queue(self):
        from gui_core import Service
        s=Service.__new__(Service);s.fix_lock=asyncio.Lock();s.require_connected=Mock()
        s.jobs={'job':{'id':'job','settings':validate_settings({'symbols':['btc_usdt']})}}
        s.stop_events={'job':asyncio.Event()};s.fix=NS(execute=AsyncMock())
        latest=[D(100)];s.prices=NS(get=Mock(side_effect=lambda *a:latest[0]))
        op={'job_id':'job','kind':'order','payload':{'symbol':'btc_usdt','planned_reference':'100'}}
        await s.fix_lock.acquire()
        task=asyncio.create_task(s.command(['order'],op))
        await asyncio.sleep(0)
        s.prices.get.assert_not_called()
        latest[0]=D(101);s.fix_lock.release()
        with self.assertRaisesRegex(ValueError,'while waiting'):
            await task
        self.assertEqual(op['phase'],'not_sent')
        s.fix.execute.assert_not_awaited()

    async def test_not_sent_quote_replans_but_uncertain_outcome_stops(self):
        task=asyncio.get_running_loop().create_future();task.set_result(None)
        op={'id':'op','status':'failed','phase':'not_sent','error':'Reference moved'}
        s=NS(enqueue=lambda *a,**kw:op,tasks={'op':task})
        with self.assertRaisesRegex(ValueError,'Reference moved'):
            await action(s,{'id':'job'},'order',{})
        op.update(status='unknown',phase='sending')
        with self.assertRaises(RuntimeError):
            await action(s,{'id':'job'},'order',{})

    async def test_ecb_fetches_on_first_poll_even_with_recent_system_boot(self):
        p=ExternalPrices()
        response=NS(raise_for_status=Mock(),text=AsyncMock(return_value='<root><Cube time="2026-12-21"><Cube currency="CNY" rate="7.1782"/></Cube></root>'))
        manager=AsyncMock();manager.__aenter__.return_value=response
        http=NS(get=Mock(return_value=manager))
        with patch('external_prices.time.monotonic',return_value=100):
            await p.ecb(http)
        self.assertEqual(p.data['eur_cny']['price'],'7.1782')
        http.get.assert_called_once()

    async def test_missing_binance_pair_never_reuses_an_old_quote(self):
        p=ExternalPrices(catalog=[{'symbol':'btc_usdt'},{'symbol':'eth_usdt'}])
        p.store('btc_usdt',100,time.time())
        metadata={'symbols':[{'symbol':s,'baseAsset':b,'quoteAsset':'USDT','status':'TRADING'} for s,b in [('BTCUSDT','BTC'),('ETHUSDT','ETH')]]}
        p.json_get=AsyncMock(side_effect=[metadata,[{'symbol':'ETHUSDT','bidPrice':'100','askPrice':'100.01','bidQty':'1','askQty':'1'}]])
        await p.binance(None)
        self.assertFalse(p.row('btc_usdt')['eligible'])
        self.assertTrue(p.row('eth_usdt')['eligible'])

    async def test_binance_fetch_failure_keeps_fresh_cache_but_halt_invalidates_it(self):
        p=ExternalPrices(catalog=[{'symbol':'btc_usdt'}]);now=time.time()
        p.store('btc_usdt',100,now)
        for error in (TimeoutError(),asyncio.TimeoutError()):
            p.json_get=AsyncMock(side_effect=error)
            await p.binance(None)
            self.assertEqual(p.get('btc_usdt'),D(100))
        instrument={'symbol':'BTCUSDT','baseAsset':'BTC','quoteAsset':'USDT','status':'HALT'}
        quote={'symbol':'BTCUSDT','bidPrice':'100','askPrice':'100.01','bidQty':'1','askQty':'1'}
        p.json_get=AsyncMock(side_effect=[{'symbols':[instrument]},[quote]])
        await p.binance(None)
        self.assertFalse(p.row('btc_usdt')['eligible'])
        p.json_get=AsyncMock(side_effect=TimeoutError())
        await p.binance(None)
        self.assertFalse(p.row('btc_usdt')['eligible'])
        p.instruments['BTCUSDT']['status']='TRADING'
        p.json_get=AsyncMock(return_value=[quote])
        await p.binance(None)
        self.assertEqual(p.get('btc_usdt'),D('100.005'))
        self.assertNotIn('refresh_error',p.row('btc_usdt'))

    async def test_binance_halt_takes_effect_before_ticker_timeout(self):
        p=ExternalPrices(catalog=[{'symbol':'btc_usdt'}]);p.store('btc_usdt',100,time.time())
        metadata={'symbols':[{'symbol':'BTCUSDT','baseAsset':'BTC','quoteAsset':'USDT','status':'HALT'}]}
        p.json_get=AsyncMock(side_effect=[metadata,TimeoutError()])
        await p.binance(None)
        self.assertFalse(p.row('btc_usdt')['eligible'])
        self.assertIn('trading halted',p.row('btc_usdt')['reason'])

    async def test_binance_invalid_numbers_disable_only_affected_pair(self):
        for bad_price in ('invalid','NaN',None):
            with self.subTest(price=bad_price):
                p=ExternalPrices(catalog=[{'symbol':'btc_usdt'},{'symbol':'eth_usdt'}])
                p.store('btc_usdt',100,time.time())
                metadata={'symbols':[{'symbol':s,'baseAsset':b,'quoteAsset':'USDT','status':'TRADING'} for s,b in [('BTCUSDT','BTC'),('ETHUSDT','ETH')]]}
                quotes=[{'symbol':s,'bidPrice':b,'askPrice':'100.01','bidQty':'1','askQty':'1'} for s,b in [('BTCUSDT',bad_price),('ETHUSDT','100')]]
                p.json_get=AsyncMock(side_effect=[metadata,quotes])
                await p.binance(None)
                self.assertFalse(p.row('btc_usdt')['eligible'])
                self.assertTrue(p.row('eth_usdt')['eligible'])

    async def test_dense_reprice_retains_existing_valid_order(self):
        from dense_grid import build_grid
        m=market(tick='.01',lot='.01')
        bands=validate_bands([dict(percent='2',bid_target='15',ask_target='15')])
        original=build_grid(m,D(1),bands)
        shifted=build_grid(m,D('1.001'),bands)
        kept=[q for q in original.iter_quotes() if shifted.quote_at(q['side'],D(q['price']))]
        self.assertTrue(kept)
        self.assertEqual(original.count,4)
        self.assertEqual(shifted.count,4)

    async def test_watchdog_retains_orders_through_feed_failure_and_recovery(self):
        p=validate_settings({'symbols':['btc_usdt']});job={'id':'job','settings':p}
        stop=asyncio.Event()
        existing={'symbol':'btc_usdt','status':'0','leaves':'1','order_id':'existing'}
        s=NS(stop_events={'job':stop},orders={'existing':existing},open_orders=lambda owner:[existing],
             prices=NS(get=Mock(side_effect=[ValueError('Stale external price'),ValueError('Stale external price'),D(100)])),save=Mock(),log=Mock())
        context=Context(s,job)
        async def next_cycle(*args):
            if s.prices.get.call_count==3:stop.set()
        with patch('gui_strategies.cleanup',new_callable=AsyncMock) as cancel, patch.object(context,'sleep',side_effect=next_cycle):
            await context.price_watchdog(p,{'btc_usdt':asyncio.Lock()})
        cancel.assert_not_awaited()
        self.assertEqual(s.orders['existing']['status'],'0')
        self.assertEqual(s.log.call_count,2)
        self.assertIn('existing orders retained',s.log.call_args_list[0].args[1])
        self.assertIn('reference recovered',s.log.call_args_list[1].args[1])


if __name__=='__main__':unittest.main()
