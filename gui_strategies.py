"""Managed scripts sharing the GUI's FIX session, with per-job order ownership."""
import asyncio
import contextlib
import importlib.util
import itertools
from pathlib import Path
import time
import uuid

from fix_runtime import BPS, dec, floor, ceil, fmt
from gui_core import WritePipeline, utc
from gui_store import resident
from band_depth import DEFAULT_BANDS, validate_bands, plan_quotes, measure_depth
from dense_grid import build_grid

SCRIPT_DIR = Path(__file__).resolve().parent / 'scripts'
SCRIPTS = {
    'depth_maker': {'file': 'depth_maker.py', 'name': 'Depth market maker', 'trades': True},
    'market_monitor': {'file': 'market_monitor.py', 'name': 'Market monitor', 'trades': False},
}
ACTIVE = {'starting', 'running', 'waiting', 'pausing', 'paused', 'cancelling', 'mass_cancelling', 'stopping', 'interrupted', 'cleanup_required'}


def validate_settings(value):
    p = dict(value)
    p['script'] = p.get('script', 'depth_maker')
    if p['script'] not in SCRIPTS:
        raise ValueError('Choose a registered script')
    if not isinstance(p.get('symbols'), list) or not 1 <= len(p['symbols']) <= 42 or len(set(p['symbols'])) != len(p['symbols']):
        raise ValueError('Select 1–42 distinct catalog markets')
    if p['script'] == 'depth_maker' and any(k in p for k in ('levels', 'notional_per_level', 'half_spread_bps', 'step_bps')):
        raise ValueError('Legacy level-based profile: configure cumulative percentage bands explicitly before running')
    p['bands'] = validate_bands(p.get('bands', DEFAULT_BANDS))
    p['depth_model'] = 'every_tick_bands_v2'
    # Old saved profiles may contain the removed local order-count cap.
    p.pop('max_open_orders', None)
    # Historical GUI profiles carried a cumulative-fill stop. Fill amounts are
    # now metrics only; obsolete values must not affect validation or execution.
    for obsolete in ('max_filled_quote', 'duration_seconds', 'max_mid_move_bps'):
        p.pop(obsolete, None)
    raw = p.get('max_in_flight', 0)
    if isinstance(raw, bool) or dec(raw) != int(dec(raw)) or int(dec(raw)) < 0:
        raise ValueError('max_in_flight must be a nonnegative integer (0 for uncapped)')
    p['max_in_flight'] = int(dec(raw))
    for key, default, low, high in [('refresh_seconds', 5, 2, 300)]:
        raw = p.get(key, default)
        if isinstance(raw, bool) or dec(raw) != int(dec(raw)) or not low <= int(dec(raw)) <= high:
            raise ValueError(f'{key} must be an integer from {low} to {high}')
        p[key] = int(dec(raw))
    if p.get('reference_mode', 'external') != 'external':
        raise ValueError('This maker requires external market prices. Reconfigure legacy book/fixed references.')
    p['reference_mode'] = 'external'
    if type(p.get('allow_daily_reference', False)) is not bool:
        raise ValueError('allow_daily_reference must be a boolean')
    p['allow_daily_reference'] = p.get('allow_daily_reference', False)
    return p


def ladder(market, reference, settings, bid=None, ask=None):
    return plan_quotes(market, reference, settings['bands'], bid, ask)


def reference_for(service, market, settings, owner=None):
    book = service.books[market.market_id]
    # A valid subscribed empty book need not receive updates while unchanged.
    # Session health + ordered incremental application preserve that snapshot.
    subscribed = settings.get('depth_model') == 'every_tick_bands_v2' and bool(getattr(getattr(service, 'fix', None), 'sub_names', {}).get('gui'))
    if not book.updated or (not subscribed and time.monotonic() - book.updated > 20) or market.market_id in service.book_errors:
        raise ValueError('Waiting for a fresh Curated order-book snapshot for post-only checks')
    if market.paused:
        raise ValueError('Market is paused')
    reference = service.prices.get(market.symbol, settings.get('allow_daily_reference', False))
    bids, asks = dict(book.bids), dict(book.asks)
    # Remove this job's depth only when calculating its desired replacement grid.
    # Scheduler/send guards keep opposite own orders blocking until their actual
    # terminal confirmation. Manual/other-client depth stays in the passive-price
    # constraints; none of these account orders determine the reference value.
    if owner:
        if hasattr(service, 'own_quantity_at'):
            for label, side in (('buy', bids), ('sell', asks)):
                for price in list(side):
                    side[price] -= service.own_quantity_at(owner, market.symbol, label, price)
                    if side[price] <= 0:del side[price]
        else:
            for order in service.open_orders(owner):
                if order['symbol'] != market.symbol or not order.get('price'):continue
                side = bids if order['side'] == '1' else asks
                price = dec(order['price'])
                if price in side:
                    side[price] -= dec(order.get('leaves') or '0')
                    if side[price] <= 0:del side[price]
    return reference, max(bids) if bids else None, min(asks) if asks else None


async def preview(service, payload):
    service.require_connected()
    settings = validate_settings(dict({'allow_daily_reference': service.prices.allow_daily_reference}, **payload))
    await service.funds.refresh(wallet=False)
    await service.prices.refresh()
    await service.command(['snapshot', '--depth', '50'])
    plans, required, total_orders = [], {}, 0
    for symbol in settings['symbols']:
        if symbol not in service.fix.markets:
            raise ValueError('Unknown catalog market: ' + symbol)
        market = service.fix.markets[symbol]
        try:
            ref, bid, ask = reference_for(service, market, settings)
            grid = build_grid(market, ref, settings['bands'], bid, ask)
            total_orders += grid.count
            required[market.quote_token] = required.get(market.quote_token, dec(0)) + grid.required_quote * (1 + market.reserve_fee_bps / BPS)
            required[market.base_token] = required.get(market.base_token, dec(0)) + grid.required_base
            detail = grid_summary(grid)
            plans.append(dict(symbol=symbol, reference=fmt(ref), quotes=list(itertools.islice(grid.iter_quotes(), 12)),
                              quote_count=grid.count, quotes_truncated=grid.count > 12,
                              status='ready' if grid.all_targets_met and grid.full_coverage else 'partial' if grid.count else 'waiting',
                              reason=grid_reason(grid), grid=detail,
                              source=service.prices.row(symbol, settings['allow_daily_reference']), planned_depth=grid.bands))
        except ValueError as exc:
            plans.append(dict(symbol=symbol, status='waiting', reason=str(exc), quotes=[],
                              source=service.prices.row(symbol, settings['allow_daily_reference'])))
    budget = []
    for token, amount in required.items():
        available = service.funds.available(token)
        budget.append(dict(token=token, symbol=service.funds.tokens.get(token, {}).get('symbol', token),
                           required=fmt(amount), available=fmt(available), sufficient=available >= amount))
    rate = float(service.fix.cfg.get('max_application_messages_per_second', 0))
    return dict(settings=settings, markets=plans, budgets=budget,
                total_orders=total_orders,
                application_messages_per_second=rate, max_in_flight=settings['max_in_flight'],
                estimated_build_seconds=round(total_orders / rate, 1) if rate > 0 else None,
                all_ready=all(x['status']=='ready' for x in plans), ready_count=sum(x['status']=='ready' for x in plans),
                all_funded=all(x['sufficient'] for x in budget))


def grid_summary(grid):
    full = sum(int(b.get('bid_full_ticks', 0)) + int(b.get('ask_full_ticks', 0)) for b in grid.bands[-1:])
    return dict(order_count=grid.count, full_tick_count=full, blocked_tick_count=max(0, full-grid.count),
                all_targets_met=grid.all_targets_met, full_coverage=grid.full_coverage,
                required_base=fmt(grid.required_base), required_quote=fmt(grid.required_quote))


def grid_reason(grid):
    reasons = []
    for band in grid.bands:
        for side in ('bid', 'ask'):
            reason = band.get(side + '_blocked_reason')
            if reason and reason not in reasons:
                reasons.append(reason)
    return '; '.join(reasons)


async def start_job(service, payload):
    settings = validate_settings(dict({'allow_daily_reference': service.prices.allow_daily_reference}, **payload))
    markets = getattr(getattr(service, 'fix', None), 'markets', {})
    if any(symbol not in markets for symbol in settings['symbols']):
        raise ValueError('Unknown market selected')
    if SCRIPTS[settings['script']]['trades']:
        occupied = set()
        for job in service.jobs.values():
            if job['status'] in ACTIVE and SCRIPTS[job['settings']['script']]['trades']:
                occupied.update(job['settings']['symbols'])
        if occupied.intersection(settings['symbols']):
            raise ValueError('Another running or unreconciled script owns one of these markets')
    job_id = str(uuid.uuid4())
    job = dict(id=job_id, name=payload.get('name') or SCRIPTS[settings['script']]['name'],
               script_file=SCRIPTS[settings['script']]['file'], settings=settings, status='starting',
               created_at=utc(), cycles=0, depth={}, message='Starting', last_ack_ms=None)
    service.jobs[job_id] = job
    service.stop_events[job_id] = asyncio.Event()
    ensure_controls(service, job_id)
    service.save()
    task = asyncio.create_task(run_job(service, job))
    service.job_tasks[job_id] = task
    task.add_done_callback(lambda _: service.job_tasks.pop(job_id, None))
    return {'job_id': job_id}


async def stop_job(service, job_id):
    job = service.jobs[job_id]
    if job.get('mass_cancel_in_progress'):
        raise ValueError('Mass cancellation is in progress; wait for its verified result')
    task = service.job_tasks.get(job_id)
    if task and not task.done():
        job.update(status='stopping', message='Cancelling this script’s orders')
        service.stop_events[job_id].set()
        if hasattr(service, 'maker_wakeup'):
            service.maker_wakeup.set()
        service.save()
        await task
    else:
        await cleanup(service, job)
        job.update(status='stopped', stopped_at=utc(), message='Owned orders cancelled and reconciled')
        service.save()
    return {'job_id': job_id, 'status': job['status']}


def ensure_controls(service, job_id):
    for name in ('pause_events', 'cancel_events', 'control_acks'):
        if not hasattr(service, name):setattr(service, name, {})
        getattr(service, name).setdefault(job_id, asyncio.Event())
    if not hasattr(service, 'control_locks'):service.control_locks={}
    service.control_locks.setdefault(job_id, asyncio.Lock())
    if not hasattr(service, 'maker_wakeup'):service.maker_wakeup=asyncio.Event()


async def job_control(service, job_id, command):
    ensure_controls(service, job_id)
    async with service.control_locks[job_id]:
        job = service.jobs[job_id]
        task = service.job_tasks.get(job_id)
        if not task or task.done() or job['settings'].get('script') != 'depth_maker':
            raise ValueError('Only a running or paused maker can use this control')
        if job['settings'].get('depth_model') != 'every_tick_bands_v2':
            raise ValueError('Stop the legacy run and load its settings into the event-driven maker first')
        if job.get('mass_cancel_in_progress') or job['status'] in ('mass_cancelling', 'stopping', 'cleanup_required') or service.stop_events[job_id].is_set():
            raise ValueError('This script is stopping or requires cleanup')
        ack = service.control_acks[job_id]; ack.clear()
        if command == 'resume':
            if job['status'] != 'paused':raise ValueError('Pause the script before resuming it')
            service.pause_events[job_id].clear()
            job.update(status='running', message='Resuming from the latest OE state')
        else:
            service.pause_events[job_id].set()
            if command == 'cancel_all':
                service.cancel_events[job_id].set()
                job.update(status='cancelling', message='Cancelling all orders owned by this script; quoting is paused')
            else:
                job.update(status='pausing', pause_reason='retained', message='Pausing after the in-flight request settles; existing orders remain')
        service.maker_wakeup.set(); service.save()
        waiter = asyncio.create_task(ack.wait())
        try:
            await asyncio.wait([task, waiter], return_when=asyncio.FIRST_COMPLETED)
            if task.done() or service.stop_events[job_id].is_set():
                raise RuntimeError('Script ended while the control was being applied; inspect its status')
            expected = ('running', 'waiting') if command=='resume' else ('paused',)
            paused = service.pause_events[job_id].is_set()
            if job['status'] not in expected or paused == (command=='resume') or service.cancel_events[job_id].is_set():
                raise RuntimeError('Script did not reach the requested control state')
            if command=='cancel_all':
                uncertain = any(o.get('job_id')==job_id and o.get('kind') in ('order','cancel') and o.get('status')=='unknown' for o in resident(service.operations).values())
                if service.open_orders(job_id) or uncertain:
                    raise RuntimeError('Cancellation is not fully reconciled; inspect script orders')
        finally:
            waiter.cancel()
            await asyncio.gather(waiter, return_exceptions=True)
        service.save()
        return {'job_id':job_id, 'status':job['status']}


async def pause_job(service, job_id):
    return await job_control(service, job_id, 'pause')


async def resume_job(service, job_id):
    return await job_control(service, job_id, 'resume')


async def cancel_all_job(service, job_id):
    return await job_control(service, job_id, 'cancel_all')


class QuoteRejected(ValueError):
    """A definitive server rejection, safe to retry after replanning/backoff."""


class MutationFailed(RuntimeError):
    """A known failed mutation; the market can retry after revalidation."""
    def __init__(self, message, operation):
        super().__init__(message)
        self.operation = operation


class MutationUncertain(MutationFailed):
    """The operation must be reconciled before this market sends more work."""


async def action(service, job, kind, payload):
    request_id = str(uuid.uuid4())
    op = None
    try:
        op = service.enqueue(request_id, kind, payload, job_id=job['id'])
        task = service.tasks.get(op['id'])
        if task is not None:
            # Interrupting a scheduler waiter must never cancel a request which
            # may already be on the wire. Its durable operation owns recovery.
            await asyncio.shield(task)
        elif op.get('status') not in ('completed', 'failed', 'unknown'):
            raise RuntimeError('Enqueued request has no execution task')
    except (Exception, asyncio.CancelledError) as exc:
        op = op or getattr(service, 'operations', {}).get(request_id)
        if op is None:
            # enqueue records the operation before creating its execution task;
            # absence of this unique request proves no mutation was launched.
            raise MutationFailed(str(exc) or 'Request interrupted before enqueue',
                                 dict(id=request_id, kind=kind, payload=payload, job_id=job['id'],
                                      status='failed', phase='not_sent')) from exc
        task = getattr(service, 'tasks', {}).get(op['id'])
        if op.get('status') != 'completed':
            if ((task is not None and not task.done()) or op.get('status') == 'unknown'
                    or op.get('phase') in ('sending', 'submitting', 'confirming')):
                raise MutationUncertain(str(exc) or 'Request still settling; awaiting its recorded outcome', op) from exc
            if op.get('status') in ('queued', 'running'):
                # No running task and no wire phase: enqueue/initial persistence
                # failed before dispatch. Retain a classified, retryable result.
                op.update(status='failed', phase='not_sent', error=str(exc) or 'Request interrupted before sending')
                try:
                    if hasattr(service, 'mark_dirty'):service.mark_dirty('operations', op['id'])
                    service.save()
                except Exception:pass
    if op.get('ack_ms') is not None:
        job['last_ack_ms'] = op['ack_ms']
    if op['status'] != 'completed':
        if kind == 'order' and op.get('phase') == 'rejected':
            raise QuoteRejected(op.get('error', 'Order rejected'))
        if kind == 'order' and op['status'] == 'failed' and op.get('phase') == 'not_sent':
            raise ValueError(op.get('error', 'Quote was withdrawn before sending; replan next cycle'))
        error_type = MutationUncertain if op['status']=='unknown' or op.get('phase') in ('sending', 'submitting', 'confirming') else MutationFailed
        raise error_type(op.get('error', op['status']), op)
    return op


def check_cleanup_mass_cancel(service, job, orders):
    if not orders:
        return
    if job.get('mass_cancel_verified_stop'):
        raise RuntimeError('Orders appeared after mass-cancel verification; reconcile the market scope. No per-order cancellation was sent.')
    symbols = {order['symbol'] for order in orders}
    operations = getattr(service, 'operations', {})
    barriers = getattr(service, '_order_barriers', getattr(service, '_unresolved', None))
    candidates = (operations[key] for key in barriers if key in operations) if barriers is not None else operations.values()
    blocked = job.get('mass_cancel_in_progress') or any(
        op.get('kind') == 'script_mass_cancel'
        and (op.get('status') in ('queued', 'running', 'unknown') or op.get('mass_cancel', {}).get('requires_reconciliation'))
        and symbols.intersection(op.get('mass_cancel', {}).get('markets', []))
        for op in candidates)
    if blocked:
        raise RuntimeError('Mass cancellation is active or unresolved for this market scope; per-order cleanup is blocked until reconciliation.')


async def stream_cancels(service, job, orders):
    """Drain explicit stop requests at writer speed, retaining every outcome."""
    writer = WritePipeline(service)
    pending, failures = set(), []

    def settled(task):
        pending.discard(task)
        if task.cancelled():
            failures.append(asyncio.CancelledError())
        elif task.exception() is not None:
            failures.append(task.exception())

    try:
        for row in orders:
            await writer.ready.wait()
            if failures:break
            check_cleanup_mass_cancel(service, job, [row])
            task = writer.start(action(service, job, 'cancel', {'order_id':row['order_id']}))
            pending.add(task)
            task.add_done_callback(settled)
            if not getattr(getattr(service, 'fix', None), 'write_batch', None):
                await asyncio.sleep(0)
    finally:
        if pending:
            await asyncio.gather(*(asyncio.shield(t) for t in tuple(pending)), return_exceptions=True)
    if failures:raise failures[0]


async def cleanup(service, job, symbol=None):
    await service.refresh_orders()
    orders = [order for order in service.open_orders(job['id']) if symbol is None or order['symbol'] == symbol]
    check_cleanup_mass_cancel(service, job, orders)
    width = job.get('settings', {}).get('max_in_flight', 0)
    if not width:
        await stream_cancels(service, job, orders)
    else:
        for start in range(0, len(orders), width):
            batch = orders[start:start+width]
            # Recheck the exact markets about to be mutated. Copying/scanning the
            # entire remaining tail on every batch makes large cleanup quadratic.
            check_cleanup_mass_cancel(service, job, batch)
            results = await asyncio.gather(*(action(service, job, 'cancel', {'order_id':row['order_id']}) for row in batch), return_exceptions=True)
            failure = next((result for result in results if isinstance(result, BaseException)), None)
            if failure:raise failure
    await service.refresh_orders()
    remaining = [x for x in service.open_orders(job['id']) if symbol is None or x['symbol'] == symbol]
    if remaining:
        raise RuntimeError('Some script orders remain open; cleanup requires attention')
    uncertain = [x for x in resident(service.operations).values() if x.get('job_id') == job['id'] and x['kind'] == 'order' and x['status'] == 'unknown']
    if uncertain:
        raise RuntimeError('An order outcome is unknown. Reconcile it before marking cleanup complete.')


def update_depth(service, job):
    settings = job.get('settings', {})
    job.setdefault('depth', {})
    if settings.get('script') == 'market_monitor':
        job['depth'] = {}
        return
    if 'bands' not in settings:
        job['depth'] = {}
        job['legacy_depth'] = True
        return
    for symbol in settings['symbols']:
        current = service.open_orders(job['id'], symbol=symbol) if hasattr(service, '_owner_market_orders') else [row for row in service.open_orders(job['id']) if row['symbol']==symbol]
        source = service.prices.row(symbol, settings.get('allow_daily_reference', False))
        reference = dec(source['price']) if source.get('price') else None
        row = dict(reference=fmt(reference) if reference is not None else None,
                   source=source, quote_currency=symbol.split('_')[1].upper(),
                   filled_quote=fmt(service.filled_notional(job['id'], symbol) if hasattr(service, 'filled_notional') else
                       sum((dec(order.get('filled') or 0)*dec(order.get('avg_price') or order.get('price') or 0)
                            for order in getattr(service, 'orders', {}).values()
                            if order.get('owner')==job['id'] and order.get('symbol')==symbol), dec(0))),
                   bands=measure_depth(current, job['id'], symbol, reference,
                                       settings['bands'], source['eligible']))
        row['all_met'] = all(b['bid_met'] and b['ask_met'] for b in row['bands'])
        if settings.get('depth_model') == 'every_tick_bands_v2':
            state = job.get('market_states', {}).get(symbol, {'status':'queued', 'reason':'Waiting for first quote'})
            row.update(status=state['status'], reason=state.get('reason', ''))
            plan = getattr(service, 'grid_plans', {}).get(job['id'], {}).get(symbol)
            if plan:
                covered = {('buy' if o['side']=='1' else 'sell', dec(o['price']))
                           for o in current if o.get('status') in ('0','1')
                           and dec(o.get('leaves') or 0)>0 and plan.quote_at('buy' if o['side']=='1' else 'sell', dec(o['price']))}
                row['ticks'] = dict(covered=len(covered), required=plan.count, blocked=plan.full_count-plan.count)
                row['all_met'] = row['all_met'] and len(covered)==plan.count and plan.full_coverage and plan.reference==reference
            else:
                row['ticks'] = dict(covered=0, required=0, blocked=0)
                row['all_met'] = False
            if job['status'] not in ACTIVE:
                row.update(status='stopped', reason='Script is not running')
            elif job['status'] == 'paused':
                row.update(status='paused', reason='Quoting is paused; existing OE state remains visible')
        job['depth'][symbol] = row


class Context:
    def __init__(self, service, job):
        self.service, self.job = service, job
        self.stop = service.stop_events[job['id']]

    def log(self, text, level='info'):
        self.service.log(level, text, self.job['id'])

    async def sleep(self, seconds):
        try:
            await asyncio.wait_for(self.stop.wait(), timeout=seconds)
        except asyncio.TimeoutError:
            pass

    def filled(self, symbol):
        if hasattr(self.service, 'filled_notional'):
            return self.service.filled_notional(self.job['id'], symbol)
        return sum((dec(x.get('filled') or 0) * dec(x.get('avg_price') or x.get('price') or 0)
                    for x in self.service.orders.values() if x.get('owner') == self.job['id'] and x['symbol'] == symbol), dec(0))

    async def price_watchdog(self, settings, locks):
        # Compatibility watcher for older managed scripts. Source outages are
        # informational: preserve orders and let the scheduler await recovery.
        unavailable = {}
        while not self.stop.is_set():
            try:
                for symbol in settings['symbols']:
                    if locks[symbol].locked() or not any(x['symbol'] == symbol for x in self.service.open_orders(self.job['id'])):
                        continue
                    try:
                        self.service.prices.get(symbol, settings['allow_daily_reference'])
                    except ValueError as exc:
                        if unavailable.get(symbol) != str(exc):
                            self.log(symbol + ': reference unavailable; existing orders retained: ' + str(exc))
                        unavailable[symbol] = str(exc)
                    else:
                        if symbol in unavailable:
                            unavailable.pop(symbol)
                            self.log(symbol + ': reference recovered; current grid can be revalidated')
                await self.sleep(1)
            except Exception as exc:
                self.watchdog_error = str(exc)
                self.job.update(status='waiting', message='Waiting for price-watch recovery: '+str(exc))
                await self.sleep(1)

    async def depth_loop(self, settings):
        from event_maker import EventMaker
        await EventMaker(self, settings).run()

    async def monitor_loop(self, settings):
        while not self.stop.is_set():
            for symbol in settings['symbols']:
                await self.service.command(['snapshot', symbol, '--depth', '10'])
                book = self.service.books[self.service.fix.markets[symbol].market_id]
                bbo = book.bbo()
                self.log(symbol + ': ' + (f'bid {bbo[0]} / ask {bbo[1]}' if bbo else 'empty / one-sided book'))
            self.job.update(status='running', cycles=self.job['cycles'] + 1, message='Read-only market monitoring')
            self.service.save()
            await self.sleep(settings['refresh_seconds'])


async def run_job(service, job):
    context = Context(service, job)
    try:
        while not context.stop.is_set():
            try:
                path = SCRIPT_DIR / SCRIPTS[job['settings']['script']]['file']
                spec = importlib.util.spec_from_file_location('curated_managed_' + job['id'].replace('-', ''), path)
                module = importlib.util.module_from_spec(spec)
                spec.loader.exec_module(module)
                job.update(status='running', started_at=job.get('started_at') or utc())
                context.log('Started ' + path.name)
                await module.run(context, job['settings'])
                if not context.stop.is_set():
                    job.update(status='waiting', message='Script returned; resuming from retained server state')
            except asyncio.CancelledError:
                if context.stop.is_set():break
                job.update(status='waiting', message='Script task was interrupted; resuming from retained server state')
            except Exception as exc:
                job.update(status='waiting', message='Waiting to recover: '+str(exc))
                context.log(str(exc), 'error')
            if not context.stop.is_set():
                try:service.save()
                except Exception:pass
                try:
                    await context.sleep(1)
                except asyncio.CancelledError:
                    if context.stop.is_set():break
                    job.update(status='waiting', message='Recovery wait was interrupted; resuming from retained server state')
    finally:
        # Runtime failures keep the same job waiting; only an explicit stop or
        # graceful server shutdown enters owner cleanup.
        if not context.stop.is_set():return
        if SCRIPTS[job['settings']['script']]['trades']:
            job.update(status='stopping', message='Reconciling and cancelling owned orders')
            service.save()
            try:
                await cleanup(service, job)
            except Exception as exc:
                job.update(status='cleanup_required', message=str(exc), error=str(exc))
                context.log('Cleanup requires attention: ' + str(exc), 'error')
                service.save()
                return
        update_depth(service, job)
        job.update(status='stopped', message='Stopped; owned orders cancelled' if SCRIPTS[job['settings']['script']]['trades'] else 'Read-only monitoring stopped',
                   stopped_at=utc(), error=None)
        context.log(job['message'])
        service.save()
