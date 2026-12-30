"""External references with an optional authenticated Treasury price feed.

Run ``python external_prices.py`` to audit the complete catalog without trading.
"""
import asyncio
from datetime import datetime, timezone
from decimal import InvalidOperation
import json
from pathlib import Path
import time
import xml.etree.ElementTree as ET

import aiohttp
from fix_runtime import dec, fmt
from treasury_prices import TreasuryPrices, TENORS, AUCTION_PAGE

HERE = Path(__file__).resolve().parent
BINANCE = 'https://data-api.binance.vision'
SWISSQUOTE = 'https://forex-data-feed.swissquote.com/public-quotes/bboquotes/instrument/'
ECB = 'https://www.ecb.europa.eu/stats/eurofxref/eurofxref-daily.xml'


def stamp(epoch):
    return datetime.fromtimestamp(epoch, timezone.utc).isoformat()


def midpoint(bid, ask):
    bid, ask = dec(bid), dec(ask)
    if not 0 < bid <= ask:
        raise ValueError('Invalid external bid/ask')
    mid = (bid + ask) / 2
    if (ask - bid) / mid > dec('0.005'):
        raise ValueError('External spread exceeds 0.5%')
    return bid, ask, mid


def swissquote_quote(data, now):
    candidates = []
    for row in data:
        published = int(row['ts']) / 1000
        if not -5 <= now - published <= 20:
            continue
        for quote in row.get('spreadProfilePrices', []):
            if quote.get('spreadProfile') == 'elite':
                bid, ask, mid = midpoint(quote['bid'], quote['ask'])
                candidates.append((published, str(row.get('topo', {}).get('platform', '')), bid, ask, mid))
    if not candidates:
        raise ValueError('No fresh Swissquote quote; the FX market may be closed')
    return max(candidates, key=lambda x: (x[0], x[1]))


class ExternalPrices:
    def __init__(self, catalog=None, price_config=None, treasury_cache=None):
        catalog = catalog or json.loads((HERE / 'markets.catalog.json').read_text())['markets']
        self.catalog = {x['symbol']: x for x in catalog}
        self.data, self.errors = {}, {}
        self.invalid_quotes = set()
        self.lock = None
        self.last_poll = 0
        self.last_metadata = 0
        self.last_ecb = 0
        self.instruments = {}
        self.on_update = None
        price_config = price_config or {}
        self.allow_daily_reference = bool(price_config.get('allow_daily_reference', False))
        self.treasuries = TreasuryPrices(price_config.get('pyth_api_key_file'), treasury_cache)

    def specification(self, symbol):
        if symbol not in self.catalog:
            raise ValueError('Unknown external-price symbol')
        base, quote = symbol.upper().split('_')
        if base.startswith('US'):
            return dict(provider='Treasury secondary / auction price', source_url=AUCTION_PAGE,
                        cadence='Live first · otherwise newest historical price', reference_kind='treasury')
        if base == 'EUR' and quote == 'CNY':
            return dict(provider='ECB daily EUR/CNY benchmark', source_url=ECB, cadence='Daily · informational', reference_kind='daily',
                        reason='Daily reference only; enable the testnet daily-reference option to quote.')
        if base == 'EUR':
            return dict(provider='Swissquote indicative midpoint', source_url=SWISSQUOTE + base + '/' + quote,
                        cadence='5-second polling · provider timestamp')
        return dict(provider='Binance spot midpoint', source_url=BINANCE + '/api/v3/ticker/bookTicker?symbol=' + base + quote,
                    cadence='5-second polling · receipt time only')

    def store(self, symbol, price, received, **fields):
        self.data[symbol] = dict(price=fmt(dec(price)), received_at=stamp(received), received_epoch=received,
                                 received_monotonic=time.monotonic(), **fields)
        self.errors.pop(symbol, None)
        self.invalid_quotes.discard(symbol)

    def row(self, symbol, allow_daily=False):
        if symbol in self.catalog and symbol.split('_')[0] in TENORS:
            return self.treasuries.row(symbol)
        spec = self.specification(symbol)
        data = self.data.get(symbol, {})
        result = dict(symbol=symbol, **spec, **{k:v for k,v in data.items() if k not in ('received_epoch', 'received_monotonic')})
        result.update(eligible=False, status='unavailable')
        refresh_error = self.errors.get(symbol)
        if refresh_error:
            result['refresh_error'] = refresh_error
        if symbol in self.invalid_quotes:
            result['reason'] = refresh_error or 'External instrument is unavailable'
            return result
        if not data:
            result['reason'] = refresh_error or 'Waiting for an external quote'
            return result
        age = max(0, time.monotonic() - data['received_monotonic'])
        result['received_age_seconds'] = round(age, 1)
        if symbol == 'eur_cny':
            days = (datetime.now(timezone.utc).date() - datetime.fromisoformat(data['asof_date']).date()).days
            if not 0 <= days <= 4 or age > 7200:
                result.update(status='stale', reason='ECB daily reference is stale')
            else:
                result.update(status='daily_reference', eligible=allow_daily,
                              reason='Daily informational reference; not a live executable FX price')
                if refresh_error:
                    result['reason'] += '; latest refresh failed: ' + refresh_error
            return result
        source_age = time.time() - data['published_epoch'] if data.get('published_epoch') is not None else age
        result['source_age_seconds'] = round(source_age, 1) if data.get('published_epoch') is not None else None
        if age > 20 or not -5 <= source_age <= 20:
            result.update(status='stale', reason='External quote is older than 20 seconds or has a future timestamp')
        else:
            # A failed poll does not invalidate a quote that still passes both
            # timestamp checks. Never reset its receipt time or extend its TTL.
            result.update(status='ready', eligible=True, reason=(
                'Using the last fresh quote; latest refresh failed: ' + refresh_error if refresh_error else ''))
        return result

    def get(self, symbol, allow_daily=False):
        row = self.row(symbol, allow_daily)
        if not row['eligible']:
            raise ValueError(row['provider'] + ': ' + row['reason'])
        return dec(row['price'])

    def rows(self):
        return [self.row(symbol, self.allow_daily_reference) for symbol in self.catalog]

    async def refresh(self, force=False):
        if self.lock is None:
            self.lock = asyncio.Lock()
        async with self.lock:
            if not force and time.monotonic() - self.last_poll < 4:
                return
            self.last_poll = time.monotonic()
            timeout = aiohttp.ClientTimeout(total=8)
            async with aiohttp.ClientSession(timeout=timeout, headers={'User-Agent': 'Curated-Testnet-Terminal/1.0'}) as http:
                await asyncio.gather(self.binance(http), self.ecb(http), self.treasuries.refresh(http),
                                     *(self.swissquote(http, symbol) for symbol in self.catalog
                                       if symbol.startswith('eur_') and symbol != 'eur_cny'))
            if self.on_update:
                self.on_update()

    async def json_get(self, http, url, params=None):
        async with http.get(url, params=params) as response:
            response.raise_for_status()
            # Keep API numeric values exact, including Swissquote JSON numbers.
            return json.loads(await response.text(), parse_float=str)

    async def binance(self, http):
        symbols = [s for s in self.catalog if not s.startswith(('us', 'eur_'))]
        if not symbols:
            return
        names = {s.replace('_', '').upper(): s for s in symbols}
        params = {'symbols': json.dumps(list(names), separators=(',', ':'))}
        try:
            if not self.instruments or time.monotonic() - self.last_metadata > 300:
                metadata = await self.json_get(http, BINANCE + '/api/v3/exchangeInfo', params)
                self.instruments = {x['symbol']: x for x in metadata['symbols']}
                self.last_metadata = time.monotonic()
            invalid_instruments = set()
            for name, symbol in names.items():
                try:
                    instrument = self.instruments[name]
                    if (instrument['baseAsset'] + '_' + instrument['quoteAsset']).lower() != symbol or instrument['status'] != 'TRADING':
                        raise ValueError('External instrument mismatch or trading halted')
                except (KeyError, TypeError, ValueError) as exc:
                    # Metadata is already authoritative even if the following
                    # ticker request times out. Do not resurrect a halted pair.
                    invalid_instruments.add(symbol)
                    self.invalid_quotes.add(symbol)
                    self.errors[symbol] = 'Binance instrument unavailable: ' + str(exc)
            quotes = await self.json_get(http, BINANCE + '/api/v3/ticker/bookTicker', params)
            found, now = {q['symbol']: q for q in quotes}, time.time()
            for name, symbol in names.items():
                if symbol in invalid_instruments:
                    continue
                try:
                    q = found[name]
                    bid, ask, price = midpoint(q['bidPrice'], q['askPrice'])
                    if dec(q['bidQty']) <= 0 or dec(q['askQty']) <= 0:
                        raise ValueError('External book has no two-sided quantity')
                    self.store(symbol, price, now, bid=fmt(bid), ask=fmt(ask), published_at=None,
                               timestamp_basis='HTTP receipt; Binance bookTicker does not provide a quote timestamp')
                except (KeyError, TypeError, ValueError, RuntimeError, InvalidOperation) as exc:
                    # A completed response that removes/halts an instrument or
                    # reports an invalid book is stronger evidence than an old
                    # cached price, unlike a transient failed HTTP request.
                    self.invalid_quotes.add(symbol)
                    self.errors[symbol] = 'Binance quote unavailable: ' + str(exc)
        except Exception as exc:
            for symbol in symbols:
                if not isinstance(exc, (aiohttp.ClientError, TimeoutError, asyncio.TimeoutError)):
                    self.invalid_quotes.add(symbol)
                if symbol not in self.errors or symbol not in self.invalid_quotes:
                    self.errors[symbol] = 'Binance fetch failed: ' + type(exc).__name__

    async def swissquote(self, http, symbol):
        try:
            data = await self.json_get(http, self.specification(symbol)['source_url'])
            now = time.time()
            published, platform, bid, ask, price = swissquote_quote(data, now)
            self.store(symbol, price, now, bid=fmt(bid), ask=fmt(ask), published_epoch=published,
                       published_at=stamp(published), platform=platform, timestamp_basis='Provider quote timestamp')
        except Exception as exc:
            self.errors[symbol] = str(exc) if isinstance(exc, ValueError) else 'Swissquote fetch failed: ' + type(exc).__name__

    async def ecb(self, http):
        if 'eur_cny' not in self.catalog or (self.last_ecb and time.monotonic() - self.last_ecb < 3600):
            return
        try:
            async with http.get(ECB) as response:
                response.raise_for_status()
                root = ET.fromstring(await response.text())
            day = next(x for x in root.iter() if 'time' in x.attrib)
            cny = next(x.attrib['rate'] for x in day if x.attrib.get('currency') == 'CNY')
            if dec(cny) <= 0:
                raise ValueError('Invalid ECB reference')
            self.store('eur_cny', cny, time.time(), asof_date=day.attrib['time'],
                       published_at=None, timestamp_basis='ECB reference date (not intraday)')
            self.last_ecb = time.monotonic()
        except Exception as exc:
            self.errors['eur_cny'] = 'ECB reference unavailable: ' + type(exc).__name__

    async def poll(self):
        while True:
            await self.refresh()
            await asyncio.sleep(5)


async def main():
    feeds = ExternalPrices()
    await feeds.refresh(force=True)
    print(json.dumps({'checked_at': stamp(time.time()), 'markets': feeds.rows()}, indent=2))


if __name__ == '__main__':
    asyncio.run(main())
