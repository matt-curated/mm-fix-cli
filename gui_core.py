"""Shared FIX connection, durable operations and isolated script ownership."""
import asyncio
import contextvars
from collections import deque
from dataclasses import asdict
from datetime import datetime, timezone
import hashlib
import heapq
import itertools
import json
import os
from pathlib import Path
import time
import uuid

from cli import Client, CommandError, SEND_BATCH, Turn, parser, read_config, fresh_journal, top
from fix_codec import Message
from fix_runtime import BPS, Book, Halt, dec, fmt
from gui_funds import Funds
from gui_store import Store, pin_record, resident

# One pass over the uncertain requests: at most this many, begun within this long.
RECOVER_AT_ONCE, RECOVER_SECONDS = 200, 8
HERE = Path(__file__).resolve().parent
TERMINAL = {'2', '4', '8', 'C'}
STATUS = {'0': 'New', '1': 'Partially filled', '2': 'Filled', '4': 'Cancelled', '8': 'Rejected', 'A': 'Pending', '6': 'Pending cancel', 'C': 'Expired'}
COMMAND_SCOPE = contextvars.ContextVar('curated_gui_command', default=None)
OPERATION_SCOPE = contextvars.ContextVar('curated_gui_operation', default=None)
WRITER_TICKET = contextvars.ContextVar('curated_writer_ticket', default=None)


class WritePipeline:
    """Prepare the next native write while earlier requests await replies.

    A ticket lives only until the sender takes the request, or local validation
    fails. Never allocate an entire million-tick plan behind a stalled writer.
    ACKs, reservations, and final outcomes remain with the operation tasks.
    """
    def __init__(self, service):
        self.service = service
        self.waiting = 0
        self.ready = asyncio.Event()
        self.ready.set()

    def start(self, coroutine):
        batch = getattr(getattr(self.service, 'fix', None), 'write_batch', None)
        if not batch:
            return asyncio.create_task(coroutine)
        self.waiting += 1
        if self.waiting >= batch:
            self.ready.clear()
        taken = False

        def release(*_):
            nonlocal taken
            if not taken:
                taken = True
                self.waiting -= 1
                self.ready.set()

        token = WRITER_TICKET.set(release)
        try:
            task = asyncio.create_task(coroutine)
        finally:
            WRITER_TICKET.reset(token)
        task.add_done_callback(release)
        return task


def utc():
    return datetime.now(timezone.utc).isoformat()


def public_order(msg):
    return {name: top(msg, tag) for name, tag in {
        'cl_ord_id': 11, 'order_id': 37, 'symbol': 55, 'side': 54, 'quantity': 38,
        'price': 44, 'filled': 14, 'leaves': 151, 'status': 39, 'exec_type': 150,
        'exec_id': 17, 'text': 58, 'type': 40, 'avg_price': 6}.items()}


class Capture:
    def __init__(self, service):
        self.service, self.rows = service, []

    def emit(self, event, **data):
        row = dict(event=event, **data)
        self.rows.append(row)
        del self.rows[:-200]
        scope = COMMAND_SCOPE.get()
        if scope and scope['active'] and scope['service'] is self.service:
            scope['rows'].append(row)
        if event == 'session-error':
            self.service.log('error', data['error'])
            self.service.notify_market(None, 'session_error', priority=True)


# Requests a script sends many of at once: they share their saves.
QUOTING = ('order', 'cancel')
SAVE_SECONDS = 0.003

# What a status report of an unchanged order still differs in: it is a report of
# its own, not an execution.
REPORT_ONLY = ('exec_id', 'exec_type', 'text')


class GuiClient(Client):
    urgent_roles = ('OE', 'MD')
    write_batch = SEND_BATCH

    def __init__(self, service, *args, **kwargs):
        self.service = service
        super().__init__(*args, **kwargs)

    def track(self, msg):
        service = self.service
        kind = top(msg, 35)
        # Client.pump appends this exact object before calling track(). Sequence
        # numbers are per session, so they must never be compared across OE/DC.
        history = getattr(self, 'history', ())
        role = history[-1][0] if history and history[-1][1] is msg else None
        if kind in ('W', 'X'):
            messages = {top(msg, 48): msg} if kind == 'W' else {}
            if kind == 'X':
                grouped = {}
                for row in msg.groups(268, 279):
                    grouped.setdefault(row[48], []).append(row)
                for market_id, rows in grouped.items():
                    fields = [(35, 'X'), (268, str(len(rows)))]
                    for row in rows:
                        fields.append((279, row[279]))
                        fields.extend((tag, value) for tag, value in row.items() if tag != 279)
                    messages[market_id] = Message(fields)
            for market_id, update in messages.items():
                book = service.books.get(market_id)
                if book:
                    try:
                        book.apply(update, time.monotonic())
                        service.book_errors.pop(market_id, None)
                    except Exception as exc:
                        service.book_errors[market_id] = str(exc)
                        book.updated = 0
                    service.notify_market(book.p.symbol, 'market_data')
            return
        if kind != '8':
            super().track(msg)
            return
        row = public_order(msg)
        if row['order_id'] in (None, 'NONE'):
            super().track(msg)
            # Rejected new orders need not have an OrderID. Their durable
            # operation carries the rejection; wake only the affected market.
            if role == 'OE' and row['status'] == '8' and row.get('symbol'):
                service.notify_market(row['symbol'], 'oe_reject', priority=True,
                                      exec_type=row['exec_type'], order_id=None)
            return
        key = row['order_id']
        old = service.orders.get(key, {})
        baseline = getattr(service, '_order_refresh_versions', None)
        if role == 'DC' and top(msg, 584) and baseline is not None and old.get('oe_revision', 0) > baseline.get(key, 0):
            # A fill/cancel received after the status request outranks that
            # request's potentially earlier snapshot.
            return
        if old.get('status') in TERMINAL and row['status'] not in TERMINAL:
            return
        if old.get('filled') is not None and row.get('filled') is not None and dec(row['filled']) < dec(old['filled']):
            return
        if old.get('last_oe_time') and role == 'DC' and top(msg, 60) and top(msg, 60) < old['last_oe_time']:
            return
        if old.get('status') == '1' and row['status'] == '0':
            return
        # Deduplicate the same execution mirrored on DC. Status-query reports
        # can have different ExecIDs, so cumulative quantities are also guarded.
        if row.get('exec_id') and row['exec_id'] == old.get('exec_id'):
            if role == 'OE':
                old['oe_revision'] = old.get('oe_revision', 0) + 1
                if top(msg, 60):
                    old['last_oe_time'] = top(msg, 60)
                service.mark_dirty('orders', key)
            return
        super().track(msg)
        if (role == 'DC' and top(msg, 584) and old.get('listed_open') and
                service.ownership.get(row.get('cl_ord_id'), old.get('owner')) == old.get('owner') and
                all(value is None or value == old.get(name) for name, value in row.items() if name not in REPORT_ONLY)):
            # The periodic reconciliation confirms thousands of these at once:
            # nothing to index, save or tell a market about.
            return
        changed = any(value is not None and value != old.get(key) for key, value in row.items())
        row = {**old, **{k: v for k, v in row.items() if v is not None}}
        row['owner'] = service.ownership.get(row.get('cl_ord_id'), old.get('owner', 'external'))
        row['updated_at'] = utc()
        row['listed_open'] = row['status'] not in TERMINAL
        if role == 'OE':
            row['oe_revision'] = old.get('oe_revision', 0) + 1
            if top(msg, 60):
                row['last_oe_time'] = top(msg, 60)
        row['last_report_session'] = role
        service.replace_order(key, row)
        if changed or not old.get('listed_open', True):
            filled_more = dec(row.get('filled') or 0) > dec(old.get('filled') or 0)
            priority = filled_more or row['status'] in TERMINAL
            service.notify_market(row['symbol'], 'oe' if role == 'OE' else 'reconcile',
                                  priority=priority, exec_type=row.get('exec_type'), order_id=key)

    def remember(self, args, request):
        order = super().remember(args, request)
        op = self.service.current_operation
        if op:
            op['cl_ord_id'] = order['cl_ord_id']
            op['symbol'], op['side'] = order['symbol'], order['side']
            self.service.ownership[order['cl_ord_id']] = op.get('job_id') or 'manual'
            self.service.mark_dirty('ownership', order['cl_ord_id'])
            self.service.save_soon()
        return order

    async def before_send(self, role, request):
        op = self.service.current_operation
        if op and request.msg_type in ('D', 'F', 'G', 'q'):
            release = WRITER_TICKET.get()
            if release:
                release()
            async with self.service.fix_lock:
                if getattr(self.service, '_recovering', False):
                    op['phase'] = 'not_sent'
                    raise ValueError('Connection recovery is in progress; this request was not sent')
                self.service.require_connected()
                if op['kind'] == 'order':
                    self.service.prepare_order(op, reserve=False)
                elif op['kind'] == 'cancel' and op.get('payload', {}).get('cancel_reason') == 'reprice':
                    # A cancel can wait in the limiter after the maker reviewed
                    # its grid. Losing a reference never authorizes withdrawing
                    # that depth; validate again at the actual send boundary.
                    op['phase'] = 'not_sent'
                    self.service.prepare_reprice_cancel(op)
                op.update(request_cl_ord_id=request.get(11), phase='sending', submitted_at=utc())
            self.service.mark_dirty('operations', op['id'])

    def before_transmit(self):
        # An order is known to be on its way before it can be.
        self.service.save()

    async def send(self, role, request):
        await super().send(role, request)
        # The adapter's rolling timestamp history can evict an old request
        # during a long ACK delay. Keep its wire timestamp with the operation.
        op = self.service.current_operation
        if op and request.msg_type in ('D', 'F', 'G', 'q'):
            op['sent_at_ns'] = self.sessions[role].sent_at_ns.get(request.get(11))

    async def exchange(self, role, request, accept, done=lambda rows: True):
        started = time.perf_counter_ns()
        op = self.service.current_operation
        rows = await super().exchange(role, request, accept, done)
        if op and request.msg_type in ('D', 'F', 'G', 'q'):
            sent = op.get('sent_at_ns') or self.sessions[role].sent_at_ns.get(request.get(11))
            received = getattr(rows[-1], 'received_at_ns', None)
            op['ack_ms'] = round((received - sent) / 1e6, 3) if sent and received and received >= sent else None
            if op['ack_ms'] is not None:
                # Project the adapter's monotonic receipt onto UTC. Scheduling
                # delay between the wire callback and this task is excluded.
                wall_ns = time.time_ns() - (time.perf_counter_ns() - received)
                op['ack_at'] = datetime.fromtimestamp(wall_ns / 1e9, timezone.utc).isoformat()
            op['request_ms'] = round((time.perf_counter_ns() - started) / 1e6, 3)
            op['sent_at_ns'], op['received_at_ns'] = sent, received
            op['fix_response'] = public_order(rows[-1]) if top(rows[-1], 35) == '8' else {'type': top(rows[-1], 35), 'text': top(rows[-1], 58)}
            if top(rows[-1], 35) == '9':
                op['fix_response'].update({name: top(rows[-1], tag) for name, tag in {
                    'cl_ord_id': 11, 'order_id': 37, 'orig_cl_ord_id': 41,
                    'status': 39, 'reject_reason': 102, 'response_to': 434}.items()})
            if top(rows[-1], 35) == 'r':
                op['fix_response'].update(mass_cancel_response=top(rows[-1], 531),
                    reject_reason=top(rows[-1], 532), total_affected_orders=top(rows[-1], 533))
            rejected = top(rows[-1], 35) in ('9', 'j', '3') or top(rows[-1], 150) == '8' or (top(rows[-1], 35)=='r' and top(rows[-1], 531)=='0')
            op['phase'] = 'rejected' if rejected else 'acknowledged'
            op['ack_outcome'] = 'rejected' if rejected else 'accepted'
            self.service.save_soon()
        return rows


class Service:
    @property
    def current_operation(self):
        scope = COMMAND_SCOPE.get()
        if scope and scope['service'] is self and scope['active']:
            return scope['operation']
        return getattr(self, '_operation_fallback', None)

    @current_operation.setter
    def current_operation(self, value):
        self._operation_fallback = value

    def mark_dirty(self, collection, key):
        if hasattr(self, '_dirty'):
            pin_record(getattr(self, collection, None), key)
            self._dirty.setdefault(collection, set()).add(key)
        if collection == 'operations' and hasattr(self, '_order_barriers'):
            self._index_barrier(key)

    def _index_barrier(self, key):
        op = self.operations[key]
        if op.get('status') == 'unknown' or (op.get('kind') == 'script_mass_cancel' and
                (op.get('status') in ('queued', 'running') or op.get('mass_cancel', {}).get('requires_reconciliation'))):
            self._order_barriers.add(key)
        else:
            self._order_barriers.discard(key)

    def __init__(self, cfg, config_dir, state_dir):
        self.cfg, self.config_dir, self.state_dir = cfg, config_dir, state_dir
        state_dir.mkdir(parents=True, exist_ok=True)
        self.state_file = state_dir / 'gui-state.json'
        self.store = Store(state_dir / 'gui-state.sqlite3', self.state_file)
        self._reset_order_indexes()
        saved = self.store.load_compact(terminal=TERMINAL,
                                        on_order=lambda oid, row: self._index_order(oid, row, 1))
        self._dirty, self._small_cache, self._logs_dirty = {}, {}, False
        self.operations = saved.get('operations', {})
        self.jobs = saved.get('jobs', {})
        self.profiles = saved.get('profiles', {})
        self.ownership = saved.get('ownership', {})
        self.orders = saved.get('orders', {})
        for op in resident(self.operations).values():
            if op['status'] in ('queued', 'running'):
                op.update(status='unknown' if op['kind'] in ('order', 'cancel', 'transfer', 'script_mass_cancel') else 'interrupted', error='Server stopped before the outcome was recorded. Reconcile before retrying.')
                self.mark_dirty('operations', op['id'])
        for job in self.jobs.values():
            if job['status'] in ('starting', 'running', 'waiting', 'pausing', 'paused', 'cancelling', 'mass_cancelling', 'stopping'):
                job.update(status='interrupted', message='Server restarted. Clean up this script’s orders before restarting it.')
            job.pop('mass_cancel_in_progress', None)
        self.logs = deque(saved.get('logs', [])[-500:], maxlen=1000)
        self._unresolved = {key for key, op in resident(self.operations).items() if op['status'] in ('queued', 'running', 'unknown') or op.get('mass_cancel', {}).get('requires_reconciliation')}
        self._order_barriers = set()
        for key in self._unresolved:
            self._index_barrier(key)
        self._restore_pending_orders()
        self.fix, self.capture = None, Capture(self)
        self.books, self.book_errors = {}, {}
        self.fix_lock, self.connect_lock = asyncio.Lock(), asyncio.Lock()
        self.reconcile_lock = asyncio.Lock()
        self.script_lock = asyncio.Lock()
        self.market_events, self.market_versions, self.market_signals = {}, {}, {}
        self.dirty_orders = {}
        self.urgent_markets = set()
        self.maker_wakeup = asyncio.Event()
        self._order_refresh_versions = None
        self.current_operation = None
        self.tasks, self.job_tasks, self.stop_events, self.previews = {}, {}, {}, {}
        self.pause_events, self.cancel_events = {}, {}
        self.funding_reservations = {}
        for op in resident(self.operations).values():
            reservation = op.get('funding_reservation')
            if op['status'] == 'unknown' and reservation and reservation.get('status') != 'released':
                reservation.update(status='pending', committed_at=None)
                self.funding_reservations[op.get('reservation_id', op['id'])] = reservation
        self.funds = Funds(cfg, config_dir, self.save)
        from external_prices import ExternalPrices
        price_config = dict(cfg.get('price_sources', {}))
        if price_config.get('pyth_api_key_file'):
            price_config['pyth_api_key_file'] = str(config_dir / price_config['pyth_api_key_file'])
        self.prices = ExternalPrices(price_config=price_config, treasury_cache=state_dir / 'treasury-secondary.json')
        self.prices.on_update = self.maker_wakeup.set
        self.connected, self.closing, self.last_refresh = False, False, None
        self._recovering = False
        self._auto_reconcile_at = {}
        self.refresh_error = None
        self.save()

    def save_soon(self):
        """Save within a few milliseconds, in one commit with whatever else
        changes until then. Returns a future: done once it is durable. For what
        may be lost in a crash; before_transmit saves what may not."""
        self._mark_active()
        pending = getattr(self, '_save_pending', None)
        if pending is None or pending.done():
            loop = asyncio.get_running_loop()
            pending = self._save_pending = loop.create_future()

            def flush():
                error = None
                try:
                    self.save()
                except Exception as exc:
                    # Still marked as changed: the next save includes it.
                    error = exc
                if pending.done():
                    return
                if error is None:
                    pending.set_result(None)
                else:
                    pending.set_exception(error)
                    pending.exception()  # Not every caller waits for it.
            loop.call_later(SAVE_SECONDS, flush, context=contextvars.Context())
        return pending

    def _mark_active(self):
        active = OPERATION_SCOPE.get()
        scope = COMMAND_SCOPE.get()
        op = scope['operation'] if scope and scope['service'] is self and scope['active'] else active[1] if active and active[0] is self else None
        if op:
            self.mark_dirty('operations', op['id'])

    def save(self):
        # Only changed records are serialized. Historical orders/operations are
        # never copied or rewritten as part of submitting the next request.
        self._mark_active()
        for name in ('jobs', 'profiles'):
            for key, value in getattr(self, name).items():
                encoded = json.dumps(value, default=str, separators=(',', ':'))
                if self._small_cache.get((name, key)) != encoded:
                    self.mark_dirty(name, key)
                    self._small_cache[(name, key)] = encoded
        changes = {name:{key:getattr(self, name)[key] for key in keys} for name,keys in self._dirty.items() if keys}
        for key in self._dirty.get('operations', ()):
            if hasattr(self, '_order_barriers'):
                self._index_barrier(key)
            if self.operations[key]['status'] in ('queued', 'running', 'unknown') or self.operations[key].get('mass_cancel', {}).get('requires_reconciliation'):
                self._unresolved.add(key)
            else:
                self._unresolved.discard(key)
        if changes or self._logs_dirty:
            self.store.save_changes(changes, logs=list(self.logs) if self._logs_dirty else None)
            self._dirty.clear(); self._logs_dirty = False
        pending = getattr(self, '_save_pending', None)
        if pending is not None and not pending.done():
            pending.set_result(None)

    def log(self, level, message, job_id=None):
        row = dict(at=utc(), level=level, message=str(message)[:1500], job_id=job_id)
        self.logs.append(row)
        self._logs_dirty = True

    def _reset_order_indexes(self):
        self._active_orders, self._owner_orders, self._owner_market_orders = {}, {}, {}
        self._order_id_by_client = {}
        self._quantity_at, self._filled_at = {}, {}
        self._self_trade_books, self._self_trade_pending = {}, {}

    def _rebuild_order_indexes(self):
        self._reset_order_indexes()
        for oid, row in self.orders.items():
            self._index_order(oid, row, 1)
        self._restore_pending_orders()

    def _restore_pending_orders(self):
        for operation in resident(getattr(self, 'operations', {})).values():
            if operation.get('kind') == 'order' and operation.get('status') == 'unknown':
                self._reserve_self_trade(operation)

    def _index_order(self, oid, row, direction):
        client_id = row.get('cl_ord_id')
        if client_id:
            if direction > 0:
                self._order_id_by_client[client_id] = oid
            elif self._order_id_by_client.get(client_id) == oid:
                self._order_id_by_client.pop(client_id)
        owner, symbol = row.get('owner'), row.get('symbol')
        owner_market = owner, symbol
        filled = dec(row.get('filled') or 0) * dec(row.get('avg_price') or row.get('price') or 0)
        self._filled_at[owner_market] = self._filled_at.get(owner_market, dec(0)) + direction * filled
        active = row.get('status') not in TERMINAL and row.get('listed_open', True)
        if not active:return
        buckets = (self._active_orders, self._owner_orders.setdefault(owner, {}),
                   self._owner_market_orders.setdefault(owner_market, {}))
        for bucket in buckets:
            if direction > 0:bucket[oid] = row
            else:bucket.pop(oid, None)
        if row.get('price') is not None:
            side = 'buy' if row.get('side') in ('1', 'buy') else 'sell'
            key = owner, symbol, side, dec(row['price'])
            self._quantity_at[key] = self._quantity_at.get(key, dec(0)) + direction * dec(row.get('leaves') or 0)
            if not self._quantity_at[key]:self._quantity_at.pop(key, None)
            if dec(row.get('leaves') or 0) > 0:
                self._self_trade_price(symbol, side, dec(row['price']), direction)

    def _self_trade_price(self, symbol, side, price, direction):
        """Index all account owners and local requests awaiting a final response."""
        bucket = self._self_trade_books.setdefault((symbol, side), dict(counts={}, heap=[], queued=set()))
        counts, heap, queued = bucket['counts'], bucket['heap'], bucket['queued']
        count = counts.get(price, 0) + direction
        if count > 0:
            counts[price] = count
            if price not in queued:
                heapq.heappush(heap, -price if side == 'buy' else price)
                queued.add(price)
        else:
            counts.pop(price, None)
        # Bound stale heap entries without scanning order history per quote.
        if len(heap) > 2 * len(counts) + 1024:
            bucket['heap'] = [-p if side == 'buy' else p for p in counts]
            heapq.heapify(bucket['heap'])
            bucket['queued'] = set(counts)

    def crossing_own_order(self, symbol, side, price):
        if not hasattr(self, '_self_trade_books'):self._rebuild_order_indexes()
        opposite = 'sell' if side in ('buy', '1') else 'buy'
        bucket = self._self_trade_books.get((symbol, opposite))
        if not bucket:return False
        heap, counts, queued = bucket['heap'], bucket['counts'], bucket['queued']
        while heap:
            best = -heap[0] if opposite == 'buy' else heap[0]
            if counts.get(best, 0) > 0:
                return dec(price) >= best if opposite == 'sell' else dec(price) <= best
            heapq.heappop(heap)
            queued.discard(best)
        return False

    def _reserve_self_trade(self, operation):
        payload = operation.get('payload', {})
        key = operation.get('id')
        if (key is None or key in self._self_trade_pending or payload.get('side') not in ('buy', 'sell')
                or not payload.get('symbol') or payload.get('price') is None):return
        value = payload['symbol'], payload['side'], dec(payload['price'])
        self._self_trade_pending[key] = value
        self._self_trade_price(*value, 1)

    def _release_self_trade(self, operation):
        pending = getattr(self, '_self_trade_pending', {}).pop(operation.get('id'), None)
        if pending:
            self._self_trade_price(*pending, -1)
            self.notify_market(pending[0], 'pending_order_resolved')

    def replace_order(self, oid, row):
        if not hasattr(self, '_active_orders'):self._rebuild_order_indexes()
        old = self.orders.get(oid)
        if old:self._index_order(oid, old, -1)
        self.orders[oid] = row
        self._index_order(oid, row, 1)
        self.mark_dirty('orders', oid)

    def own_quantity_at(self, owner, symbol, side, price):
        if not hasattr(self, '_active_orders'):self._rebuild_order_indexes()
        return self._quantity_at.get((owner, symbol, side, dec(price)), dec(0))

    def filled_notional(self, owner, symbol):
        if not hasattr(self, '_active_orders'):self._rebuild_order_indexes()
        return self._filled_at.get((owner, symbol), dec(0))

    def open_order_count(self, owner=None):
        if not hasattr(self, '_active_orders'):self._rebuild_order_indexes()
        return len(self._active_orders if owner is None else self._owner_orders.get(owner, {}))

    def notify_market(self, symbol, reason='oe', priority=False, **details):
        """Coalesced scheduler notification after authoritative state changes."""
        symbols = [symbol] if symbol else list(set(self.market_events) | set(self.fix.markets if self.fix else ()))
        for item in symbols:
            self.market_versions[item] = self.market_versions.get(item, 0) + 1
            self.market_events.setdefault(item, asyncio.Event()).set()
            self.market_signals[item] = dict(reason=reason, priority=priority, **details)
            if priority:
                self.urgent_markets.add(item)
                if details.get('order_id'):
                    self.dirty_orders.setdefault(item, set()).add(details['order_id'])
        self.maker_wakeup.set()

    def _ensure_funding_indexes(self):
        if not hasattr(self, '_reservation_totals'):
            self._reservation_totals, committed = {}, []
            for key, reservation in self.funding_reservations.items():
                name = reservation['token']
                self._reservation_totals[name] = self._reservation_totals.get(name, dec(0)) + dec(reservation['amount'])
                if reservation['status']=='committed' and reservation.get('committed_at') is not None:
                    committed.append((reservation['committed_at'], key))
            self._committed_reservations = deque(sorted(committed))

    def available_for_maker(self, token):
        """Account-wide available funds after unreflected managed-order debits."""
        self._ensure_funding_indexes()
        marker = getattr(self.funds, 'balances_snapshot_started_monotonic', None)
        while self._committed_reservations and marker is not None and marker > self._committed_reservations[0][0]:
            _, key = self._committed_reservations.popleft()
            reservation = self.funding_reservations.get(key)
            if reservation and reservation['status']=='committed':
                reservation['status'] = 'reflected'
                self.funding_reservations.pop(key, None)
                self._reservation_totals[reservation['token']] -= dec(reservation['amount'])
        return self.funds.available(token) - self._reservation_totals.get(token, dec(0))

    def reserve_order_funds(self, operation):
        """Reserve once under the short submission lock, before queueing send."""
        payload = operation['payload']
        market = self.fix.markets[payload['symbol']]
        quantity, price = dec(payload['quantity']), dec(payload['price'])
        if payload['side'] == 'buy':
            token, amount = market.quote_token, quantity * price * (1 + market.reserve_fee_bps / BPS)
        else:
            token, amount = market.base_token, quantity
        if self.available_for_maker(token) < amount:
            raise ValueError('Available balance cannot fund this quote after pending account-wide reservations')
        key = operation.setdefault('reservation_id', operation.get('id') or str(uuid.uuid4()))
        reservation = dict(token=token, amount=fmt(amount), status='pending', committed_at=None)
        operation['funding_reservation'] = reservation
        self.funding_reservations[key] = reservation
        self._reservation_totals[token] = self._reservation_totals.get(token, dec(0)) + amount

    def settle_order_funds(self, operation, reconciled=False):
        if reconciled or operation.get('phase') in ('acknowledged', 'rejected', 'not_sent'):
            self._release_self_trade(operation)
        reservation = operation.get('funding_reservation')
        if not reservation:
            return
        self._ensure_funding_indexes()
        phase = operation.get('phase')
        if phase == 'acknowledged' or reconciled:
            if reservation['status'] != 'committed':
                reservation.update(status='committed', committed_at=time.monotonic())
                if operation['reservation_id'] in self.funding_reservations:
                    self._committed_reservations.append((reservation['committed_at'], operation['reservation_id']))
        elif phase in ('not_sent', 'rejected'):
            reservation['status'] = 'released'
            if self.funding_reservations.pop(operation['reservation_id'], None):
                self._reservation_totals[reservation['token']] -= dec(reservation['amount'])
        # Sending/unknown outcomes keep their debit until explicit reconciliation.

    async def connect(self):
        async with self.connect_lock:
            if self.connected and self.fix and not self.fix.failure and self.funds.client.connected:
                return
            # Retain job tasks and ownership during an outage. Freeze final sends
            # before draining the old transport, and only unfreeze after AF.
            self._recovering = True
            self.connected = False
            try:
                current = asyncio.current_task()
                pending = [task for key, task in self.tasks.items()
                           if task is not current and not task.done()
                           and self.operations.get(key, {}).get('kind') in ('order', 'cancel', 'script_mass_cancel')]
                if pending:
                    await asyncio.shield(asyncio.gather(*pending, return_exceptions=True))
                if self.closing:
                    return
                if self.fix:
                    try:
                        await self.fix.close()
                    except Exception:
                        pass
                cfg_path = self.config_dir / self.cfg['fix_config']
                fix_cfg = read_config(cfg_path)
                self.fix = GuiClient(self, fix_cfg, cfg_path.parent, fresh_journal(self.state_dir / 'fix'), self.capture, timeout=15)
                async with self.fix_lock:
                    for role in ('DC', 'OE', 'MD'):
                        await self.fix.connect(role)
                    await self.fix.metadata()
                    self.books = {m.market_id: Book(m) for m in self.fix.markets.values()}
                    await self.fix.execute(parser(shell=True).parse_args(['subscribe', '--name', 'gui', '--depth', '50']))
                # Recovery needs trading balances; an unrelated wallet RPC
                # outage must not prevent live maker jobs from reconnecting.
                await self.funds.refresh(wallet=not any(not task.done() for task in self.job_tasks.values()))
                self.connected = True
                await self.refresh_orders()
                self.log('info', 'Connected to testnet: FIX OE / MD / DC and desk account ' + str(self.cfg['expected_mm_id']))
                self.last_refresh = utc()
                self.refresh_error = None
            except Exception:
                self.connected = False
                if self.fix:
                    try:
                        await self.fix.close()
                    except Exception:
                        pass
                try:
                    await self.funds.client.close()
                except Exception:
                    pass
                raise
            finally:
                self._recovering = False
                self.notify_market(None, 'connection_reconciled' if self.connected else 'connection_wait', priority=True)

    def require_connected(self):
        if not self.connected or not self.fix or self.fix.failure:
            raise ValueError('Connect to testnet first' if not self.fix or not self.fix.failure else self.fix.failure)

    async def command(self, args, operation=None):
        self.require_connected()
        async with self.fix_lock:
            if operation and operation['kind'] == 'order':
                operation['phase'] = 'not_sent'
                self.prepare_order(operation, reserve=True)
        scope = dict(service=self, operation=operation, rows=[], active=True)
        token = COMMAND_SCOPE.set(scope)
        try:
            await self.fix.execute(parser(shell=True).parse_args(args))
            return scope['rows']
        finally:
            if operation and operation['kind'] == 'order':
                self.settle_order_funds(operation)
            scope['active'] = False
            COMMAND_SCOPE.reset(token)

    def prepare_reprice_cancel(self, operation):
        from dense_grid import build_grid
        from gui_strategies import reference_for
        try:
            job = self.jobs[operation['job_id']]
            row = self.orders[operation['payload']['order_id']]
            if row.get('owner') != job['id']:
                raise ValueError('The order no longer belongs to this script')
            if row.get('status') in TERMINAL:
                raise ValueError('The order is already closed')
            stop = self.stop_events.get(job['id'])
            pause = getattr(self, 'pause_events', {}).get(job['id'])
            if (stop and stop.is_set()) or (pause and pause.is_set()):
                raise ValueError('Script quoting is paused or stopped')
            market = self.fix.markets[row['symbol']]
            settings = job['settings']
            reference, bid, ask = reference_for(self, market, settings, job['id'])
            plan = build_grid(market, reference, settings['bands'], bid, ask)
        except Exception as exc:
            raise ValueError('Automatic repricing cancellation was not sent: '+str(exc)) from exc
        if plan.quote_at(row['side'], dec(row['price'])) is not None:
            raise ValueError('Automatic repricing cancellation was not sent: the order is valid in the current price grid')

    def prepare_order(self, operation, reserve=False):
        payload = operation['payload']
        self.check_order_barrier(payload['symbol'])
        if operation.get('job_id'):
            job = self.jobs[operation['job_id']]
            settings = job['settings']
            if self.stop_events[job['id']].is_set():
                raise ValueError('Script has stopped before sending this order')
            pause = getattr(self, 'pause_events', {}).get(job['id'])
            if pause and pause.is_set():
                raise ValueError('Script was paused before sending this order')
            reference = self.prices.get(payload['symbol'], settings.get('allow_daily_reference', False))
            if abs(reference / dec(payload['planned_reference']) - 1) * 10000 > dec(settings['bands'][0]['percent']) * 25:
                raise ValueError('External reference moved while waiting to send the order')
        if self.crossing_own_order(payload['symbol'], payload['side'], payload['price']):
            raise ValueError('Waiting for an opposite account order to close before sending this quote; self-trade prevention')
        if reserve:
            self.reserve_order_funds(operation)
            self._reserve_self_trade(operation)

    def check_order_barrier(self, symbol):
        if getattr(self, '_recovering', False):
            raise ValueError('Waiting for connection and account reconciliation')
        operations = getattr(self, 'operations', {})
        # Ordinary requests awaiting their ACK cannot block another order.
        barriers = getattr(self, '_order_barriers', getattr(self, '_unresolved', None))
        candidates = (operations[key] for key in barriers) if barriers is not None else operations.values()
        for op in candidates:
            mass = op.get('mass_cancel', {})
            if op.get('status') == 'unknown' and op.get('kind') in ('order', 'cancel', 'script_mass_cancel'):
                payload = op.get('payload', {})
                known = self.orders.get(payload.get('order_id'), {})
                affected = payload.get('symbol') or op.get('symbol') or known.get('symbol')
                scopes = mass.get('markets', []) if op.get('kind') == 'script_mass_cancel' else ([affected] if affected else [])
                if not scopes or symbol in scopes:
                    raise ValueError('An order or mass-cancel outcome is unknown for this market. Waiting for reconciliation.')
            if op.get('kind') == 'script_mass_cancel' and symbol in mass.get('markets', []) and (
                    op.get('status') in ('queued', 'running') or mass.get('requires_reconciliation')):
                raise ValueError('This market is frozen while its confirmed mass cancel is in progress or requires reconciliation')

    async def refresh_orders(self):
        async with self.reconcile_lock:
            baseline = {oid: row.get('oe_revision', 0) for oid, row in resident(self.orders).items()}
            self._order_refresh_versions = baseline
            try:
                rows = await self.command(['orders'])
                active, turn = set(), Turn()
                for event in rows:
                    await turn.over()
                    if event['event'] == 'fix':
                        fields = {x['tag']: x['value'] for x in event['fields']}
                        if fields.get(37) not in (None, 'NONE') and fields.get(39) not in TERMINAL:
                            active.add(fields[37])
                for oid in list(resident(self.orders)):
                    await turn.over()
                    row = self.orders[oid]  # As it is now: reports arrive in between.
                    if row.get('status') not in TERMINAL and row.get('oe_revision', 0) <= baseline.get(oid, 0):
                        listed = oid in active
                        if row.get('listed_open', True) != listed:
                            self.replace_order(oid, dict(row, listed_open=listed))
                            self.notify_market(row['symbol'], 'reconcile', priority=not listed, order_id=oid)
                self.last_refresh = utc()
                self.save()
            finally:
                self._order_refresh_versions = None

    def open_orders(self, owner=None, symbol=None):
        if not hasattr(self, '_active_orders'):self._rebuild_order_indexes()
        rows = self._active_orders if owner is None else self._owner_orders.get(owner, {}) if symbol is None else self._owner_market_orders.get((owner, symbol), {})
        return [row for row in rows.values() if symbol is None or row.get('symbol') == symbol]

    async def refresh(self):
        self.require_connected()
        await self.funds.refresh()
        await self.refresh_orders()
        await self.command(['snapshot', '--depth', '50'])
        self.refresh_error = None

    def enqueue(self, request_id, kind, payload, job_id=None):
        if self.closing and not (job_id and kind == 'cancel'):
            raise ValueError('Server is shutting down')
        if not isinstance(request_id, str) or len(request_id) > 80 or not request_id:
            raise ValueError('A request identifier is required')
        fingerprint = hashlib.sha256(json.dumps([kind, payload, job_id], sort_keys=True).encode()).hexdigest()
        if request_id in self.operations:
            old = self.operations[request_id]
            if old['fingerprint'] != fingerprint:
                raise ValueError('Request identifier was already used for different parameters')
            return old
        op = dict(id=request_id, kind=kind, payload=payload, job_id=job_id,
                  fingerprint=fingerprint, status='queued', created_at=utc(), ack_ms=None)
        self.operations[request_id] = op
        self.mark_dirty('operations', request_id)
        if kind in QUOTING:
            self.save_soon()
        else:
            self.save()
        task = asyncio.create_task(self.perform(op))
        self.tasks[request_id] = task
        task.add_done_callback(lambda _: self.tasks.pop(request_id, None))
        return op

    async def perform(self, op):
        token = OPERATION_SCOPE.set((self, op))
        op.update(status='running', started_at=utc())
        interrupted = False
        if op['kind'] in QUOTING:
            self.save_soon()
        else:
            self.save()
        try:
            result = await self.dispatch(op)
            op.update(status='completed', result=result)
        except asyncio.CancelledError:
            interrupted = True
            unknown = op.get('phase') in ('sending', 'submitting', 'confirming')
            op.update(status='unknown' if unknown else 'failed',
                      error='Operation task was interrupted; awaiting reconciliation' if unknown else 'Operation task was interrupted before completion')
            raise
        except Exception as exc:
            unknown = op.get('phase') in ('sending', 'submitting', 'confirming')
            op.update(status='unknown' if unknown else 'failed', error=str(exc))
            self.log('error', str(exc), op.get('job_id'))
        finally:
            op['finished_at'] = utc()
            try:
                if op['kind'] in QUOTING and not interrupted:
                    await self.save_soon()
                else:
                    self.save()
            finally:
                OPERATION_SCOPE.reset(token)

    async def dispatch(self, op):
        kind, p = op['kind'], op['payload']
        if kind == 'connect':
            await self.connect()
        elif kind == 'refresh':
            await self.refresh()
        elif kind == 'order':
            self.require_connected()
            self.check_order_barrier(p['symbol'])
            m = self.fix.markets[p['symbol']]
            if p['side'] not in ('buy', 'sell') or p.get('tif', 'gtc') not in ('gtc', 'ioc', 'fok'):
                raise ValueError('Invalid order side or time in force')
            quantity, price = dec(p['quantity']), dec(p['price'])
            self.fix.validate_terms(m, quantity, [price])
            if quantity * price < m.min_notional:
                raise ValueError('Order is below the market minimum notional: ' + str(m.min_notional))
            args = ['order', p['symbol'], p['side'], fmt(quantity), '--price', fmt(price), '--tif', p.get('tif', 'gtc')]
            if p.get('post_only', True):
                args.append('--post-only')
            await self.command(args, op)
            if not op.get('job_id') or op.get('phase') != 'acknowledged':
                await self.refresh_orders()
        elif kind == 'cancel':
            row = self.orders.get(p['order_id'])
            if not row:
                raise ValueError('Refresh orders before cancelling an unknown order')
            if op.get('job_id') and row.get('owner') != op['job_id']:
                raise ValueError('A script cannot cancel another owner’s order')
            if row.get('status') in TERMINAL:
                return {'already_terminal': True}
            try:
                await self.command(['cancel', row['order_id'], '--symbol', row['symbol'], '--side', 'buy' if row['side'] == '1' else 'sell'], op)
            except CommandError:
                response = op.get('fix_response') or {}
                if (response.get('type') != '9' or response.get('text') != 'already_closed'
                        or response.get('order_id') != row['order_id']
                        or not op.get('request_cl_ord_id')
                        or response.get('cl_ord_id') != op['request_cl_ord_id']):
                    raise
                return await self.confirm_closed_cancel(op, row)
            if not op.get('job_id') or op.get('phase') != 'acknowledged':
                await self.refresh_orders()
        elif kind == 'transfer_preview':
            result = await self.funds.preview(p)
            ticket = str(uuid.uuid4())
            self.previews[ticket] = (time.monotonic() + 90, result)
            return dict(result, ticket=ticket, expires_in_seconds=90)
        elif kind == 'transfer':
            value = self.previews.pop(p['ticket'], None)
            if not value or value[0] < time.monotonic():
                raise ValueError('Transfer preview expired. Preview the amount again.')
            if any(x['status'] == 'unknown' and x['kind'] == 'transfer' for x in resident(self.operations).values()):
                raise ValueError('Reconcile the uncertain transfer before sending another one')
            await self.funds.submit(value[1], op)
        elif kind == 'reconcile':
            previous = self.operations[p['operation_id']]
            token = OPERATION_SCOPE.set((self, previous))
            try:
                return await self.reconcile_operation(previous)
            finally:
                try:
                    self.mark_dirty('operations', previous['id'])
                    self.save()
                finally:
                    OPERATION_SCOPE.reset(token)
        elif kind == 'script_start':
            from gui_strategies import start_job
            async with self.script_lock:
                return await start_job(self, p)
        elif kind == 'script_preview':
            from gui_strategies import preview
            return await preview(self, p)
        elif kind in ('script_stop', 'script_cleanup'):
            from gui_strategies import stop_job
            return await stop_job(self, p['job_id'])
        elif kind == 'script_pause':
            from gui_strategies import pause_job
            return await pause_job(self, p['job_id'])
        elif kind == 'script_resume':
            from gui_strategies import resume_job
            return await resume_job(self, p['job_id'])
        elif kind == 'script_cancel_all':
            from gui_strategies import cancel_all_job
            return await cancel_all_job(self, p['job_id'])
        elif kind == 'script_mass_cancel_preview':
            from gui_mass_cancel import preview
            return await preview(self, p['job_id'], p.get('after', 'stop'))
        elif kind == 'script_mass_cancel':
            from gui_mass_cancel import execute
            return await execute(self, op, p['ticket'])
        elif kind == 'profile_save':
            name = str(p['name']).strip()
            if not 1 <= len(name) <= 60:
                raise ValueError('Profile name must be 1–60 characters')
            from gui_strategies import validate_settings
            settings = validate_settings(p['settings'])
            self.profiles[name] = settings
            return {'name': name}
        else:
            raise ValueError('Unknown action')
        return {'ok': True}

    async def confirm_closed_cancel(self, operation, original):
        """A correlated already_closed reject needs no further cancellation.

        Execution/status reports supply the final remaining and filled quantity;
        the reject text alone must not erase an order or hide a real failure.
        """
        order_id = original['order_id']

        def terminal_order():
            row = self.orders.get(order_id, {})
            return row if (row.get('status') in TERMINAL and row.get('leaves') is not None
                           and dec(row['leaves']) == 0) else None

        confirmed = terminal_order()
        source = 'execution_report'
        if confirmed is None:
            operation['phase'] = 'confirming'
            self.save()
            reports = await self.command(['status', order_id, '--symbol', original['symbol'],
                '--side', 'buy' if original['side'] == '1' else 'sell'])
            operation['reconciliation_reports'] = reports
            confirmed = terminal_order()
            source = 'status_query'
        if confirmed is None:
            raise RuntimeError('Cancel returned already_closed, but the target order has no confirmed terminal status; reconcile before continuing. No cancellation was resent.')
        operation['phase'] = 'already_terminal'
        operation['cancel_outcome'] = 'already_terminal'
        operation['terminal_order_status'] = confirmed['status']
        self.save()
        return dict(already_terminal=True, order_id=order_id, status=confirmed['status'],
                    confirmation_source=source)

    async def reconcile_operation(self, previous, refresh=True):
        # Reconciliation updates the original operation across nested saves.
        # Its context must remain active until all final state is persisted.
        if previous['kind'] == 'transfer' and previous.get('transfer'):
            await self.funds.reconcile(previous)
        elif previous['kind'] == 'script_mass_cancel':
            from gui_mass_cancel import reconcile
            return await reconcile(self, previous)
        elif previous['kind'] in ('order', 'cancel'):
            if refresh:
                await self.refresh_orders()
            response = previous.get('fix_response') or {}
            target = response.get('order_id') or previous.get('cl_ord_id')
            if not target and previous['kind'] == 'cancel':
                target = previous['payload']['order_id']
            if not target:
                raise ValueError('No order identifier was recorded; inspect the FIX journal')
            # Avoid a separate SQLite lookup for every historical order.
            known = self.orders.get(target)
            if not known:
                oid = getattr(self, '_order_id_by_client', {}).get(target)
                known = self.orders.get(oid) or next((x for x in resident(self.orders).values()
                                                     if x.get('cl_ord_id') == target), {})
            symbol = known.get('symbol') or previous.get('symbol') or previous['payload'].get('symbol')
            side = known.get('side') or previous.get('side') or previous['payload'].get('side')
            if not symbol or side not in ('1', '2', 'buy', 'sell'):
                raise ValueError('The original order instrument could not be recovered')
            reports = await self.command(['status', known.get('order_id') or target, '--symbol', symbol,
                                         '--side', 'buy' if side in ('1', 'buy') else 'sell'])
            previous['reconciliation_reports'] = reports
            expected_side = '1' if side in ('1', 'buy') else '2'
            expected_order = known.get('order_id') or (target if target.startswith('0x') else None)
            client_ids = {value for value in (target, known.get('cl_ord_id'), previous.get('cl_ord_id')) if value}
            confirmed = False
            for report in reports:
                if report.get('event') != 'fix':
                    continue
                fields = {int(item['tag']): item['value'] for item in report.get('fields', [])}
                if (fields.get(35) != '8' or fields.get(150) != 'I'
                        or fields.get(55) != symbol or fields.get(54) != expected_side
                        or fields.get(39) not in {'0', '1', '2', '4', '8', 'C'}):
                    continue
                absent = fields.get(39) == '8' and fields.get(103) == '5' and fields.get(11) in client_ids
                matched = fields.get(37) == expected_order if expected_order else fields.get(11) in client_ids
                if absent or matched:
                    confirmed = True
                    break
            if not confirmed:
                raise ValueError('Status query did not confirm the original order identity and state; outcome remains unknown')
            previous['phase'] = 'reconciled'
            self.settle_order_funds(previous, reconciled=True)
            self.fix.pending_requests.discard(previous.get('request_cl_ord_id'))
        else:
            raise ValueError('This operation cannot be reconciled automatically')
        previous.update(status='completed', reconciled_at=utc())
        previous.pop('error', None)
        previous.pop('reconciliation_error', None)
        return {'ok': True}

    def snapshot(self):
        from gui_strategies import update_depth
        for job in self.jobs.values():
            update_depth(self, job)
        markets = []
        if self.fix:
            for m in self.fix.markets.values():
                book = self.books.get(m.market_id)
                bbo = book.bbo() if book else None
                row = asdict(m)
                row.update(bid=fmt(bbo[0]) if bbo else None, ask=fmt(bbo[1]) if bbo else None,
                           book_age_ms=round((time.monotonic() - book.updated) * 1000) if book and book.updated else None,
                           bids=[[fmt(p), fmt(q)] for p, q in sorted(book.bids.items(), reverse=True)[:10]] if book else [],
                           asks=[[fmt(p), fmt(q)] for p, q in sorted(book.asks.items())[:10]] if book else [])
                markets.append(row)
        sessions = {role: bool(s.client.logged_on and not s.failed.is_set()) for role, s in self.fix.sessions.items()} if self.fix else {}
        recent = [self.operations[key] for key in itertools.islice(reversed(self.operations), 250)][::-1]
        unresolved = [self.operations[key] for key in self._unresolved] if hasattr(self, '_unresolved') else [x for x in self.operations.values() if x['status'] in ('queued', 'running', 'unknown')]
        operations = list({x['id']: x for x in unresolved + recent}.values())
        # Active orders take precedence over history. The browser receives an
        # explicit total when its bounded view cannot contain every active row.
        if not hasattr(self, '_active_orders'):self._rebuild_order_indexes()
        active_count = len(self._active_orders)
        displayed_orders = list(itertools.islice(self._active_orders.values(), 1000))
        history_limit = max(0, 1000-active_count)
        if history_limit:
            displayed_orders += [self.orders[key] for key in itertools.islice((key for key in reversed(self.orders) if key not in self._active_orders), history_limit)][::-1]
        return dict(account={'sender_comp_id': (self.fix.cfg['connection']['sender_comp_id'] if self.fix else None),
                             'mm_id': self.cfg['expected_mm_id'], 'owner': self.cfg['owner'], 'evm': self.cfg['expected_evm']},
                    connected=self.connected and self.fix is not None and not self.fix.failure,
                    sessions=sessions, error=self.fix.failure if self.fix else None, refresh_error=self.refresh_error,
                    markets=markets, external_prices=self.prices.rows(), balances=self.funds.rows(), balances_at=self.funds.updated,
                    orders=displayed_orders, open_orders_total=active_count, orders_total=len(self.orders),
                    orders_truncated=len(displayed_orders) < len(self.orders), open_orders_truncated=active_count>1000,
                    operations=operations,
                    jobs=list(self.jobs.values()), profiles=self.profiles, logs=list(self.logs)[-200:],
                    last_refresh=self.last_refresh,
                    latency_definition='Local QuickFIX outbound callback → first final OE business response; excludes browser, queueing and rate limiting. Not matching-engine-only latency.')

    async def poll(self):
        last_reconcile = 0
        while not self.closing:
            await asyncio.sleep(8)
            if self.closing:
                break
            active = any(not task.done() for task in self.job_tasks.values())
            if active and (not self.connected or not self.fix or self.fix.failure):
                try:
                    await self.connect()
                except Exception as exc:
                    self.refresh_error = 'Waiting for connection recovery: ' + str(exc)
                    continue
            if self.connected and self.fix and not self.fix.failure:
                try:
                    if active:
                        await self.recover_unknown_operations()
                    await self.funds.refresh(wallet=False)
                    # OE updates and the persistent MD subscription are the hot
                    # path. Periodic account reconciliation only repairs gaps.
                    if time.monotonic() - last_reconcile >= 30:
                        await self.refresh_orders()
                        last_reconcile = time.monotonic()
                    self.refresh_error = None
                except Exception as exc:
                    self.refresh_error = str(exc)

    async def recover_unknown_operations(self):
        """Query uncertain maker requests; never retransmit an order or cancel."""
        attempts = getattr(self, '_auto_reconcile_at', {})
        self._auto_reconcile_at = attempts
        candidates = sorted([self.operations[key] for key in list(self._unresolved)
                      if key in self.operations and self.operations[key].get('status') == 'unknown'
                      and self.operations[key].get('kind') in ('order', 'cancel')
                      and self.operations[key].get('job_id') in self.job_tasks
                      and not self.job_tasks[self.operations[key]['job_id']].done()
                      and time.monotonic() >= attempts.get(key, 0)],
                            key=lambda op: (attempts.get(op['id'], 0), op['id']))[:RECOVER_AT_ONCE]
        if not candidates:
            return
        # All open orders once for the whole pass: with tens of thousands of
        # them it takes seconds. Each request's own status decides its outcome.
        try:
            await self.refresh_orders()
        except Exception as exc:
            for previous in candidates:
                attempts[previous['id']] = time.monotonic() + 8
                previous['reconciliation_error'] = str(exc)
                previous['last_reconciliation_at'] = utc()
                self.mark_dirty('operations', previous['id'])
            self.save()
            return
        began = time.monotonic()
        for previous in candidates:
            if self.closing or not self.connected or not self.fix or self.fix.failure:
                break
            if time.monotonic() - began >= RECOVER_SECONDS:
                break
            attempts[previous['id']] = time.monotonic() + 8
            token = OPERATION_SCOPE.set((self, previous))
            try:
                await self.reconcile_operation(previous, refresh=False)
                attempts.pop(previous['id'], None)
                self.notify_market(previous.get('symbol') or previous.get('payload', {}).get('symbol'),
                                   'uncertain_request_reconciled', priority=True)
            except Exception as exc:
                previous['reconciliation_error'] = str(exc)
                previous['last_reconciliation_at'] = utc()
            finally:
                try:
                    self.mark_dirty('operations', previous['id'])
                    self.save()
                finally:
                    OPERATION_SCOPE.reset(token)

    async def close(self):
        self.closing = True
        # Let an already confirmed q/r + verification sequence finish before
        # ordinary job shutdown can start per-order cleanup in the same scope.
        mass_tasks = [task for key,task in self.tasks.items()
                      if self.operations.get(key, {}).get('kind')=='script_mass_cancel' and not task.done()]
        if mass_tasks:
            await asyncio.gather(*mass_tasks, return_exceptions=True)
        for event in self.stop_events.values():
            event.set()
        if self.job_tasks:
            # Cleanup remains connected and is awaited; never kill a script mid-order.
            await asyncio.gather(*list(self.job_tasks.values()), return_exceptions=True)
        if self.tasks:
            await asyncio.gather(*list(self.tasks.values()), return_exceptions=True)
        if self.fix:
            await self.fix.close()
        await self.funds.client.close()
        self.save()
        if hasattr(self, 'store'):self.store.close()
