"""Explicitly confirmed FIX market-scope mass cancellation.

FIX q cannot select a GUI job owner. The preview and execution therefore name
the account-wide market scope, including manual and other-client orders.
"""
import asyncio
from copy import deepcopy
import time
import uuid

from gui_core import utc
from gui_store import resident

SETTLEMENT_TIMEOUT_SECONDS = 10.0
SETTLEMENT_POLL_SECONDS = 0.25
_settlement_now = time.monotonic
_settlement_sleep = asyncio.sleep


def scope_orders(service, markets):
    selected = set(markets)
    return [row for row in service.open_orders() if row['symbol'] in selected]


def counts(rows, job_id, markets):
    own = sum(row.get('owner') == job_id for row in rows)
    return dict(total_orders=len(rows), script_orders=own, other_orders=len(rows)-own,
                market_counts=[dict(symbol=symbol,
                    total_orders=sum(row['symbol']==symbol for row in rows),
                    script_orders=sum(row['symbol']==symbol and row.get('owner')==job_id for row in rows),
                    other_orders=sum(row['symbol']==symbol and row.get('owner')!=job_id for row in rows))
                    for symbol in markets])


def uncertain_orders(service, markets):
    """Potentially submitted orders in scope, including an empty AF snapshot."""
    selected = set(markets)
    candidates = (service.operations[key] for key in service._unresolved if key in service.operations) if hasattr(service, '_unresolved') else service.operations.values()
    result = []
    for op in candidates:
        if op.get('kind') != 'order' or not (op.get('status') == 'unknown' or
                op.get('status') in ('queued', 'running') and op.get('phase') in ('sending', 'confirming')):
            continue
        symbol = op.get('symbol') or op.get('payload', {}).get('symbol')
        possible = {symbol} if symbol else set(service.jobs.get(op.get('job_id'), {}).get('settings', {}).get('symbols', []))
        # An unidentified uncertain request cannot be proved outside the scope.
        possible = (possible or selected).intersection(selected)
        if possible:
            result.append((op, possible))
    return result


async def preview(service, job_id, after='stop'):
    service.require_connected()
    if after not in ('stop', 'restart'):
        raise ValueError('Mass-cancel after action must be stop or restart')
    job = service.jobs[job_id]
    if job['settings'].get('script') != 'depth_maker':
        raise ValueError('Mass cancel is available for maker jobs only')
    markets = list(dict.fromkeys(job['settings']['symbols']))
    if not markets or any(symbol not in service.fix.markets for symbol in markets):
        raise ValueError('The script market scope is not in the connected catalog')
    await service.refresh_orders()
    now = time.monotonic()
    if not hasattr(service, 'mass_cancel_previews'):
        service.mass_cancel_previews = {}
    service.mass_cancel_previews = {key:value for key,value in service.mass_cancel_previews.items() if value[0] >= now}
    ticket = str(uuid.uuid4())
    result = dict(ticket=ticket, expires_in_seconds=90, job_id=job_id, markets=markets, after=after,
                  unresolved_order_count=len(uncertain_orders(service, markets)),
                  scope_description='Cancels ALL orders in this trading account in the listed markets, including manual orders and orders from other clients. Counts can change before execution. Orders outside these markets are excluded.',
                  **counts(scope_orders(service, markets), job_id, markets))
    if after == 'restart':
        result['restart_settings'] = dict(deepcopy(job['settings']), name=job.get('name'))
    service.mass_cancel_previews[ticket] = (now+90, deepcopy(result))
    return result


async def pause_affected(service, target_id, markets, flagged):
    from gui_strategies import ensure_controls, pause_job
    selected = set(markets)
    affected = [target_id] + [key for key,job in service.jobs.items() if key != target_id
        and job.get('settings',{}).get('script')=='depth_maker'
        and selected.intersection(job['settings'].get('symbols',[]))
        and key in service.job_tasks and not service.job_tasks[key].done()]
    for job_id in affected:
        job = service.jobs[job_id]
        ensure_controls(service, job_id)
        task = service.job_tasks.get(job_id)
        if task and not task.done():
            if job['status'] != 'paused' or not service.pause_events[job_id].is_set():
                await pause_job(service, job_id)
            async with service.control_locks[job_id]:
                if task.done() or job['status'] != 'paused' or not service.pause_events[job_id].is_set():
                    raise ValueError('Script control changed while preparing mass cancel; preview again')
                job['mass_cancel_in_progress'] = True
                job.update(status='mass_cancelling', message='FIX market-scope mass cancel is in progress; quoting is paused')
                flagged.append(job_id)
        else:
            job['mass_cancel_in_progress'] = True
            flagged.append(job_id)
    service.save()


def clear_flags(service, flagged, success):
    for job_id in flagged:
        job = service.jobs[job_id]
        job.pop('mass_cancel_in_progress', None)
        task = service.job_tasks.get(job_id)
        if task and not task.done() and job.get('status') == 'mass_cancelling':
            job.update(status='paused', message=('Paused after market-scope mass cancel' if success else
                       'Mass cancel was not verified complete; quoting remains paused. Inspect the operation and reconcile.'))
    service.maker_wakeup.set()
    service.save()


async def finish_target(service, job_id):
    from gui_strategies import stop_job
    job = service.jobs[job_id]
    job['mass_cancel_verified_stop'] = True
    service.save()
    try:
        result = await stop_job(service, job_id)
    finally:
        job.pop('mass_cancel_verified_stop', None)
        service.save()
    if result['status'] != 'stopped':
        raise RuntimeError('Mass-cancel scope is empty but script shutdown needs attention')
    return result


async def resolve_orders(service, scope):
    """Read-only H/AF reconciliation; never resubmit an uncertain order."""
    pending = uncertain_orders(service, scope['markets'])
    scope['unresolved_order_count'] = len(pending)
    for previous, _ in pending:
        task = getattr(service, 'tasks', {}).get(previous['id'])
        if task and not task.done() and task is not asyncio.current_task():
            await asyncio.shield(task)
        if previous.get('status') == 'unknown':
            await service.dispatch(dict(kind='reconcile', payload={'operation_id': previous['id']}))
            if previous.get('status') == 'unknown':
                raise RuntimeError('Order status reconciliation did not resolve ' + previous['id'])
            scope.setdefault('reconciled_order_operations', []).append(previous['id'])
            service.save()
    scope['unresolved_order_count'] = len(uncertain_orders(service, scope['markets']))
    if scope['unresolved_order_count']:
        raise RuntimeError('Submitted order requests still await authoritative reconciliation')


async def verify_empty(service, operation, scope, *, wait_for_settlement=False):
    """An accepted r can precede cancellation reports and the final AF state.

    Only read-only inventory requests are retried. The deadline includes query
    time; missing/failed inventory responses remain uncertain, never success.
    """
    started = _settlement_now()
    budget = SETTLEMENT_TIMEOUT_SECONDS if wait_for_settlement else 0
    deadline = started + budget
    verification = dict(started_at=utc(), timeout_seconds=budget, checks=0, status='checking')
    if wait_for_settlement:
        scope['settlement_verification'] = verification
    remaining = []
    while True:
        if verification['checks'] and budget > 0 and _settlement_now() >= deadline:
            break
        try:
            if budget > 0:
                await asyncio.wait_for(service.refresh_orders(), timeout=max(0.001, deadline-_settlement_now()))
            else:
                await service.refresh_orders()
        except Exception as error:
            message = str(error) or 'Timed out waiting for authoritative mass-cancel inventory'
            verification.update(status='query_failed', error=message,
                                elapsed_seconds=round(_settlement_now()-started, 3))
            service.save()
            if isinstance(error, (TimeoutError, asyncio.TimeoutError)) and not str(error):
                raise TimeoutError(message) from error
            raise
        verification['checks'] += 1
        remaining = scope_orders(service, scope['markets'])
        scope['remaining_orders'] = len(remaining)
        scope['remaining_by_market'] = counts(remaining, scope['job_id'], scope['markets'])['market_counts']
        verification.setdefault('first_remaining_orders', len(remaining))
        verification.update(remaining_orders=len(remaining), elapsed_seconds=round(_settlement_now()-started, 3))
        if not remaining:
            verification.update(status='empty', finished_at=utc())
            scope.update(verified_empty=True, cancellation_verified=True, verified_at=utc())
            service.save()
            return
        scope.update(verified_empty=False, cancellation_verified=False, requires_reconciliation=True)
        operation['phase'] = 'confirming'
        verification['status'] = 'settling'
        service.save()
        left = deadline - _settlement_now()
        if budget <= 0 or left <= 0:
            break
        await _settlement_sleep(min(SETTLEMENT_POLL_SECONDS, left))
    verification.update(status='partial', finished_at=utc(), elapsed_seconds=round(_settlement_now()-started, 3))
    operation['phase'] = 'partial'
    service.save()
    raise RuntimeError(f"{len(remaining)} orders remain in the mass-cancel scope after read-only verification. No FIX q request was resent; reconcile before a new cancellation.")


async def finish_scope(service, operation, scope, *, reconciled=False):
    """Called only after empty AF and all scoped uncertain orders are resolved."""
    job_id = scope['job_id']
    service.jobs[job_id].pop('mass_cancel_in_progress', None)
    await finish_target(service, job_id)
    scope.update(requires_reconciliation=False, cancellation_verified=True)
    scope.pop('reconciliation_error', None)
    operation['phase'] = 'reconciled' if reconciled else 'verified'
    result = dict(job_id=job_id, status='stopped', markets=scope['markets'], after=scope.get('after', 'stop'),
                  sent_markets=[row['symbol'] for row in scope['attempts']], verified_empty=True,
                  cancellation_verified=True, attempts=scope['attempts'])
    if reconciled:
        result['reconciled_without_resend'] = True
    if scope.get('after') == 'restart':
        if scope.get('new_job_id'):
            result['new_job_id'] = scope['new_job_id']
        elif scope.get('restart_attempted'):
            result['restart_error'] = scope.get('restart_error') or 'A prior restart was not confirmed. Inspect existing runs before starting another.'
        elif any(row['status'] in ('rejected', 'not_sent') for row in scope['attempts']):
            result['restart_error'] = 'A mass-cancel request failed. No new run was started; review the stopped run before starting again.'
        else:
            scope['restart_attempted'] = True
            service.save()
            try:
                from gui_strategies import start_job
                async with service.script_lock:
                    started = await start_job(service, deepcopy(scope['restart_settings']))
                scope['new_job_id'] = result['new_job_id'] = started['job_id']
            except Exception as error:
                scope['restart_error'] = result['restart_error'] = str(error)
    service.save()
    return result


async def execute(service, operation, ticket):
    service.require_connected()
    if not hasattr(service, 'mass_cancel_lock'):
        service.mass_cancel_lock = asyncio.Lock()
    async with service.mass_cancel_lock:
        if any(op is not operation and op['kind']=='script_mass_cancel' and op['status']=='unknown'
               for op in resident(service.operations).values()):
            raise ValueError('A mass-cancel outcome is unknown. Reconcile it before another mass cancel.')
        value = getattr(service, 'mass_cancel_previews', {}).get(ticket)
        if not value or value[0] < time.monotonic():
            raise ValueError('Mass-cancel preview expired or was already used. Preview again.')
        confirmed = value[1]
        job_id, markets = confirmed['job_id'], confirmed['markets']
        for previous in resident(service.operations).values():
            previous_scope = previous.get('mass_cancel', {})
            if previous is not operation and previous.get('kind')=='script_mass_cancel' and previous_scope.get('requires_reconciliation') and set(markets).intersection(previous_scope.get('markets', [])):
                raise ValueError('An overlapping mass-cancel scope requires reconciliation. No new FIX q request was sent.')
        service.mass_cancel_previews.pop(ticket)
        operation['job_id'] = job_id
        operation['mass_cancel'] = scope = dict(job_id=job_id, markets=list(markets),
            after=confirmed.get('after', 'stop'),
            confirmed_at=utc(), preview_counts={key:confirmed[key] for key in ('total_orders','script_orders','other_orders')},
            attempts=[], verified_empty=False, cancellation_verified=False, requires_reconciliation=False)
        if scope['after'] == 'restart':
            scope['restart_settings'] = deepcopy(confirmed['restart_settings'])
        operation['phase'] = 'not_sent'
        service.save()
        flagged, verified = [], False
        try:
            await pause_affected(service, job_id, markets, flagged)
            await service.refresh_orders()
            current = scope_orders(service, markets)
            scope['execution_counts'] = counts(current, job_id, markets)
            nonempty = {row['symbol'] for row in current}
            uncertain = uncertain_orders(service, markets)
            scope['unresolved_order_count'] = len(uncertain)
            # An empty mass-status result does not prove an outstanding D was
            # never accepted. Send scoped q for these markets as well.
            nonempty.update(symbol for _, possible in uncertain for symbol in possible)
            for symbol in markets:
                if symbol not in nonempty:
                    continue
                attempt = dict(symbol=symbol, status='not_sent', started_at=utc())
                scope['attempts'].append(attempt)
                operation.update(phase='not_sent', ack_ms=None)
                operation.pop('ack_at', None)
                operation.pop('ack_outcome', None)
                operation.pop('request_cl_ord_id', None)
                operation.pop('fix_response', None)
                service.save()
                try:
                    await service.command(['mass-cancel', '--symbol', symbol], operation)
                    if operation.get('phase') != 'acknowledged':
                        raise RuntimeError('Mass cancel did not receive a confirmed FIX response')
                    attempt['status'] = 'acknowledged'
                except Exception:
                    phase = operation.get('phase')
                    attempt['status'] = 'unknown' if phase=='sending' else 'rejected' if phase=='rejected' else 'not_sent'
                    raise
                finally:
                    attempt.update(request_cl_ord_id=operation.get('request_cl_ord_id'),
                                   ack_ms=operation.get('ack_ms'), ack_at=operation.get('ack_at'),
                                   ack_outcome=operation.get('ack_outcome'),
                                   fix_response=operation.get('fix_response'),
                                   finished_at=utc())
                    service.save()
            operation['phase'] = 'confirming'
            scope['requires_reconciliation'] = True
            service.save()
            await verify_empty(service, operation, scope, wait_for_settlement=any(
                attempt['status']=='acknowledged' for attempt in scope['attempts']))
            await resolve_orders(service, scope)
            # H can reveal an order that the preceding AF did not list.
            await verify_empty(service, operation, scope)
            clear_flags(service, flagged, True)
            flagged.clear()
            result = await finish_scope(service, operation, scope)
            verified = True
            return result
        except Exception as error:
            # A definitive first-request rejection has no cancellation effects.
            # Any ACK, uncertain send or partial outcome keeps the whole
            # confirmed scope frozen until authoritative reconciliation.
            scope['requires_reconciliation'] = scope['requires_reconciliation'] or any(
                row['status'] in ('acknowledged', 'unknown') for row in scope['attempts'])
            if operation.get('phase') in ('confirming', 'partial'):
                scope['reconciliation_error'] = str(error)
            if scope.get('cancellation_verified'):
                scope['reconciliation_error'] = str(error)
                scope['requires_reconciliation'] = True
                operation['phase'] = 'confirming'
            raise
        finally:
            clear_flags(service, flagged, verified)


async def reconcile(service, operation):
    """Read authoritative account state; never resend a mass-cancel request."""
    service.require_connected()
    scope = operation.get('mass_cancel')
    if not scope or not scope.get('markets'):
        raise ValueError('No confirmed mass-cancel scope was recorded')
    if not hasattr(service, 'mass_cancel_lock'):
        service.mass_cancel_lock = asyncio.Lock()
    async with service.mass_cancel_lock:
        operation['phase'] = 'confirming'
        scope['requires_reconciliation'] = True
        try:
            await verify_empty(service, operation, scope, wait_for_settlement=any(
                attempt['status']=='acknowledged' for attempt in scope['attempts']))
            await resolve_orders(service, scope)
            await verify_empty(service, operation, scope)
            for attempt in scope['attempts']:
                service.fix.pending_requests.discard(attempt.get('request_cl_ord_id'))
            result = await finish_scope(service, operation, scope, reconciled=True)
            operation.update(status='completed', reconciled_at=utc(), result=result)
            operation.pop('error', None)
            service.save()
            return result
        except Exception as error:
            scope['requires_reconciliation'] = True
            scope['reconciliation_error'] = str(error)
            operation.update(status='failed' if operation.get('phase') == 'partial' else 'unknown', error=str(error))
            service.save()
            raise
