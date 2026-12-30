#!/usr/bin/env python3
"""Curated FIX testnet CLI: persistent shell, scripts and one-shot commands."""
import argparse
import asyncio
import contextlib
import contextvars
from collections import deque
from dataclasses import asdict
from datetime import datetime, timezone
import functools
import importlib.util
import io
import json
import logging
import math
import os
from pathlib import Path
import shlex
import signal
import sys
import time

from catalog import MetadataCollector, load_catalog, resolve_markets
from fix_runtime import MAX_QUEUED_MESSAGES, Halt, Journal, dec, uid
from quickfix_adapter import DEFAULT_SDK, create_session_factory, load_sdk, request_identity

HERE = Path(__file__).resolve().parent
ORDER_TYPES = {'limit': '2', 'stop': '3', 'stop-limit': '4', 'mit': 'J'}
TIFS = {'gtc': '1', 'ioc': '3', 'fok': '4'}
FILTERS = {'all': '0', 'limit': '1', 'stop': '2'}
TERMINAL = {'2', '4', '8', 'C'}
RECEIVE_BATCH = 256
SLICE_SECONDS = 0.003
SEND_BATCH = 32


class CommandError(Halt):
    pass


class Parser(argparse.ArgumentParser):
    def error(self, message):
        raise CommandError(message)


def positive(value):
    try:
        if dec(value) <= 0:
            raise ValueError()
    except Exception:
        raise argparse.ArgumentTypeError('expected a positive finite decimal')
    return value


def duration(value):
    value = float(positive(value))
    if value > 86400:
        raise argparse.ArgumentTypeError('duration must be at most 86400 seconds')
    return value


def session_role(value):
    if value not in ('OE', 'MD', 'DC'):
        raise argparse.ArgumentTypeError('session role must be OE, MD or DC')
    return value


# Built once: building it looks up a translation file per argument, and while the
# FIX thread is busy with received messages each lookup may wait for that thread.
@functools.lru_cache(maxsize=None)
def parser(shell=False):
    p = Parser(prog='curated', description=__doc__)
    if not shell:
        p.add_argument('-c', '--config', type=Path, help='JSON connection config; defaults to config.local.json or config.json beside this CLI')
        p.add_argument('--json', action='store_true', help='JSON Lines output, including structured FIX fields')
        p.add_argument('--output', type=Path, help='Create a new JSONL transcript (never overwrite)')
        p.add_argument('--state-dir', type=Path, default=HERE / 'state', help='Fresh automatic journal per invocation')
        p.add_argument('--timeout', type=duration, default=15, help='Response timeout in seconds')
        p.add_argument('--verbose', action='store_true')
    sub = p.add_subparsers(dest='command', required=True, parser_class=Parser)
    sub.add_parser('help', help='Show commands').add_argument('topic', nargs='?')
    sub.add_parser('doctor', help='Check dependencies, config, key/public-key match and certificate pin offline')
    sub.add_parser('catalog', help='Offline app/market catalog').add_argument('--apps', nargs='+')
    sub.add_parser('demo', help='Offline 42-market maker simulation').add_argument('--apps', nargs='+')
    if not shell:
        sub.add_parser('shell', help='Interactive shell; open DC/MD/OE once')
        sub.add_parser('script', help='Execute shell commands from a file; stop on first error').add_argument('file', type=Path)
        s = sub.add_parser('smoke', help='42-market test; --orders adds a small two-sided quote/cancel test')
        s.add_argument('--orders', action='store_true')
        s.add_argument('--symbol', default='btc_usdt')
        s.add_argument('--quantity', type=positive, default='0.0001')
        s.add_argument('--max-notional', type=positive, default='10')
        s = sub.add_parser('maker', help='Run existing maker with its reconciliation and risk checks')
        s.add_argument('--mode', choices=['demo', 'discover', 'live'], default='demo')
        s.add_argument('--apps', nargs='+')
    sub.add_parser('connect', help='Connect session roles').add_argument('roles', nargs='*', type=session_role, metavar='OE|MD|DC')
    sub.add_parser('sessions', help='Connection state and run journal')
    sub.add_parser('ping', help='TestRequest (35=1) / Heartbeat (35=0)').add_argument('role', choices=['OE', 'MD', 'DC'], default='DC', nargs='?')
    s = sub.add_parser('markets', help='SecurityListRequest (35=x); collect all fragments')
    s.add_argument('--symbol')
    s.add_argument('--apps', nargs='+')
    s = sub.add_parser('orders', help='OrderMassStatusRequest (35=AF); collect through LastRptRequested (912)=Y')
    s.add_argument('--symbol')
    s.add_argument('--side', choices=['buy', 'sell'])
    s.add_argument('--type', choices=list(FILTERS), default='all')
    for command in ('snapshot', 'subscribe'):
        s = sub.add_parser(command, help='MarketDataRequest (35=V), ' + ('one W per market' if command == 'snapshot' else 'W snapshots then X updates'))
        s.add_argument('symbols', nargs='*', help='Symbols; omitted means all 42 catalog markets')
        s.add_argument('--apps', nargs='+')
        s.add_argument('--depth', type=int, default=20, choices=range(501), metavar='0..500')
        s.add_argument('--entries', nargs='+', choices=['bid', 'offer', 'trade'], default=['bid', 'offer'])
        if command == 'subscribe':
            s.add_argument('--name', default='last', help='Local subscription alias')
    sub.add_parser('unsubscribe', help='V with SubscriptionRequestType (263)=2; server sends no ACK').add_argument('subscription', help='Alias, MDReqID, or all')
    for command in ('watch', 'events'):
        s = sub.add_parser(command, help='Show ' + ('incoming' if command == 'watch' else 'recent buffered') + ' FIX messages')
        s.add_argument('--session', choices=['OE', 'MD', 'DC'])
        s.add_argument('--type', help='Filter by MsgType (35), e.g. 8, W, X or N')
        if command == 'watch':
            s.add_argument('--seconds', type=duration, default=10)
        else:
            s.add_argument('--limit', type=int, default=20)
    s = sub.add_parser('order', help='NewOrderSingle (35=D); manual orders can execute and remain after exit')
    s.add_argument('symbol')
    s.add_argument('side', choices=['buy', 'sell'])
    s.add_argument('quantity', type=positive)
    s.add_argument('--type', choices=list(ORDER_TYPES), default='limit')
    s.add_argument('--price', type=positive)
    s.add_argument('--stop', type=positive, help='StopPx (99)')
    s.add_argument('--direction', choices=['U', 'D'], help='TriggerPriceDirection (1109)')
    s.add_argument('--tif', choices=list(TIFS))
    s.add_argument('--post-only', action='store_true')
    s.add_argument('--name', help='Local order alias; last always points to the newest order')
    s.add_argument('--max-notional', type=positive, help='Optional quantity × limit-price cap in this market\'s quote currency')
    for prefix in ('tp', 'sl'):
        s.add_argument('--' + prefix + '-trigger', type=positive)
        s.add_argument('--' + prefix + '-price', type=positive, help='Omit for a stop-market child')
        s.add_argument('--' + prefix + '-direction', choices=['U', 'D'])
    for command in ('status', 'cancel', 'replace'):
        s = sub.add_parser(command, help={'status': 'OrderStatusRequest (35=H)', 'cancel': 'OrderCancelRequest (35=F)', 'replace': 'OrderCancelReplaceRequest (35=G); qty is new total including fills'}[command])
        s.add_argument('target', help='Order alias, ClOrdID (11), OrderID (37), or (cancel only) OCO ListID (66)')
        s.add_argument('--symbol', help='Required for orders not known to this shell')
        s.add_argument('--side', choices=['buy', 'sell'], help='Required for orders not known to this shell')
        if command == 'replace':
            s.add_argument('--quantity', type=positive, required=True)
            s.add_argument('--price', type=positive)
            s.add_argument('--stop', type=positive)
            s.add_argument('--type', choices=list(ORDER_TYPES), help='Original order type; defaults to known type or limit')
    s = sub.add_parser('mass-cancel', help='OrderMassCancelRequest (35=q); cancels other clients\' orders in the selected scope too')
    scope = s.add_mutually_exclusive_group(required=True)
    scope.add_argument('--symbol')
    scope.add_argument('--all', action='store_true', help='Explicit whole-account scope')
    s.add_argument('--type', choices=list(FILTERS), default='all')
    s = sub.add_parser('oco', help='NewOrderList (35=E), two conditional legs; manual orders remain after exit')
    s.add_argument('symbol')
    s.add_argument('side', choices=['buy', 'sell'])
    s.add_argument('quantity', type=positive)
    s.add_argument('--name')
    for prefix in ('tp', 'sl'):
        s.add_argument('--' + prefix + '-trigger', type=positive, required=True)
        s.add_argument('--' + prefix + '-price', type=positive)
        s.add_argument('--' + prefix + '-tif', choices=list(TIFS))
        s.add_argument('--' + prefix + '-post-only', action='store_true')
    sub.add_parser('quit', aliases=['exit'], help='Logout; manual orders are NOT automatically cancelled')
    return p


def top(msg, tag, default=None):
    # ListStatus repeats ClOrdID/OrdStatus inside NoOrders. Do not flatten groups.
    for t, value in msg.fields:
        if t in (73, 146, 268):
            break
        if t == tag:
            return value
    return default


def spot(request, m):
    return m.Request(request.msg_type, tuple(item for pair in request.fields
        for item in ([pair, (21009, '0')] if pair[0] == 55 else [pair])))


class Output:
    def __init__(self, json_mode=False, path=None):
        self.json_mode = json_mode
        self.file = None
        if path:
            path.parent.mkdir(parents=True, exist_ok=True)
            self.file = os.fdopen(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), 'w')

    def emit(self, event, **data):
        row = {'event': event, **data}
        line = json.dumps(row, default=str, ensure_ascii=False)
        if self.file:
            self.file.write(line + '\n')
            self.file.flush()
        if self.json_mode:
            print(line, flush=True)
        elif event in ('catalog', 'markets'):
            if event == 'catalog':
                print('Symbol (55)    Apps')
                for row in data['markets']:
                    print(f"{row['symbol']:<14} {', '.join(row['apps'])}")
            else:
                print('Symbol (55)    Tick (21002)   Lot (561)      Min notional (21003)  Paused (21006)  Apps')
                for row in data['markets']:
                    print(f"{row['symbol']:<14} {str(row['tick']):<14} {str(row['lot']):<14} {str(row['min_notional']):<21} {'Y' if row['paused'] else 'N':<15} {', '.join(row['apps'])}")
            print(f"{data['count']} markets; --json includes full metadata.", flush=True)
        elif event == 'fix':
            fields = ' | '.join(f"{f['name']} ({f['tag']})={f['value']}" for f in data['fields'])
            print(f"[{data['session']}] {fields}", flush=True)
        else:
            print(event + ': ' + json.dumps(data, default=str, ensure_ascii=False, indent=2), flush=True)

    def close(self):
        if self.file:
            self.file.close()


class Turn:
    """Long work on the event loop, in slices: over() lets every other task run
    once this one has held the loop for SLICE_SECONDS."""
    def __init__(self):
        self.began = time.monotonic()

    async def over(self):
        if time.monotonic() - self.began < SLICE_SECONDS:
            return False
        await asyncio.sleep(0)
        self.began = time.monotonic()
        return True


class Outgoing:
    """A request waiting to be sent. turn: its final checks may run. checked:
    they passed (True), or it is not to be sent. sent: it is on its way."""
    def __init__(self, role, session, request):
        self.role, self.session, self.request = role, session, request
        loop = asyncio.get_running_loop()
        self.turn, self.checked, self.sent = loop.create_future(), loop.create_future(), loop.create_future()


class ReplyWaiters:
    """Route order replies by FIX identifiers, without visiting every open request.

    Each secondary index holds a bucket, not just the last request: a status
    query's target and a request ID can coincide, and rejects must be unique.
    """
    def __init__(self):
        self.active = {}
        self.buckets = {}

    def __len__(self):
        return len(self.active)

    def __iter__(self):
        return iter(self.active.values())

    def _index(self, waiter, field, value):
        key = (waiter['role'], field, value)
        self.buckets.setdefault(key, {})[waiter['future']] = waiter
        waiter['indexes'].add(key)

    def _unindex(self, waiter, key):
        bucket = self.buckets[key]
        del bucket[waiter['future']]
        if not bucket:
            del self.buckets[key]
        waiter['indexes'].remove(key)

    def add(self, waiter, identity):
        role, request = waiter['role'], waiter['request']
        kind, ref = identity
        key = role, identity
        old = self.active.get(key)
        if old is not None:
            # exchange() has checked that this earlier answer is complete.
            # Its finally block may not have run yet.
            self.remove(old)
        waiter.update(key=key, indexes=set())
        self.active[key] = waiter
        self._index(waiter, 379, ref)
        if kind == 'H' and request.get(11) is not None:
            self._index(waiter, 379, request.get(11))
        if kind in ('D', 'F', 'G') and ref is not None:
            self._index(waiter, 11, ref)
            # A cancel of an OCO ListID can receive ListStatus instead of
            # an ExecutionReport. Never use a leg's repeating ClOrdID for it.
            if kind == 'F' and request.get(41) is not None:
                self._index(waiter, 66, request.get(41))
        else:
            self._index(waiter, 'collector', None)

    def remove(self, waiter):
        if self.active.get(waiter['key']) is waiter:
            del self.active[waiter['key']]
            for key in tuple(waiter['indexes']):
                self._unindex(waiter, key)

    def sending(self, role, request):
        waiter = self.active.get((role, request_identity(request)))
        if waiter is not None and waiter['request'] is request:
            waiter['sending'] = True
            self._index(waiter, 'transmitting', None)

    def sent(self, role, request, sequence):
        waiter = self.active.get((role, request_identity(request)))
        if waiter is not None and waiter['request'] is request and sequence is not None:
            self._unindex(waiter, (role, 'transmitting', None))
            waiter['sequence'] = sequence
            self._index(waiter, 45, str(sequence))

    def lookup(self, role, field, value):
        return self.buckets.get((role, field, value), {}).values()

    def replies(self, role, msg):
        kind = top(msg, 35)
        if kind in ('8', '9'):
            yield from self.lookup(role, 11, top(msg, 11))
        elif kind == 'N':
            yield from self.lookup(role, 66, top(msg, 66))
        yield from self.lookup(role, 'collector', None)

    def rejects(self, role, ref_id, ref_sequence):
        if ref_id is not None:
            yield from self.lookup(role, 379, ref_id)
        else:
            yield from self.lookup(role, 45, ref_sequence)
            # A reject can arrive before send_requests() returns. Only the
            # current wire batch may still have its sequence in QuickFIX.
            yield from self.lookup(role, 'transmitting', None)


class Client:
    # Sessions whose messages are handled before those already waiting on the
    # others. Only for a track() that tells an older report from a newer one:
    # the order of messages is then kept within a session, not between them.
    urgent_roles = ()

    def __init__(self, cfg, config_dir, journal_path, output, timeout=15, *, allow_local=False):
        from testnet_smoke import validate_target
        if not (allow_local and cfg['connection']['host'] == '127.0.0.1' and not cfg.get('fix_config_file')):
            validate_target(cfg)
        sdk = cfg.get('fix_python_path')
        _, self.m, _ = load_sdk(config_dir / sdk if sdk else None)
        from curated_fix.dictionary import load
        self.names = load((config_dir / sdk if sdk else DEFAULT_SDK) / 'FIX44-desk.xml')
        self.cfg, self.output, self.timeout = cfg, output, timeout
        self.journal = Journal(journal_path)
        try:
            self.make = create_session_factory(cfg, config_dir, journal_path, cancel_on_disconnect=False, observe_admin=True)
        except BaseException:
            self.journal.close()
            raise
        self.journal_path = journal_path
        self.queue = asyncio.Queue()  # Client is constructed inside asyncio.run, including Python 3.9.
        self.sessions, self.waiters, self.subscriptions, self.sub_names = {}, ReplyWaiters(), {}, {}
        self.markets = {}
        self.aliases, self.known_orders, self.pending_requests = {}, [], set()
        self.history = deque(maxlen=1000)
        self.failure = None
        self.closing = False
        self.watching = None
        self.last_send = 0
        self.send_lock = asyncio.Lock()
        self.connect_locks = {}
        self.pump_task = asyncio.create_task(self.pump())

    def event(self, role, msg):
        return {'session': role, 'fields': [{'tag': tag, 'name': self.names.name(tag),
                 'value': '<redacted>' if tag in (95, 96, 553, 554) else value} for tag, value in msg.fields]}

    async def pump(self):
        # An OrderMassStatusRequest (AF) answers with a report per open order,
        # thousands at once. Whatever has already arrived shares one journal
        # commit, and is worked through in slices: sessions in urgent_roles
        # and requests waiting to be sent go between two slices.
        urgent, rest = deque(), deque()

        def sort():
            while not self.queue.empty():
                role, msg = self.queue.get_nowait()
                (urgent if role in self.urgent_roles else rest).append((role, msg))
            if len(urgent) + len(rest) > MAX_QUEUED_MESSAGES:
                raise Halt('application receive backlog')

        def take(source):
            batch = [source.popleft() for _ in range(min(len(source), RECEIVE_BATCH))]
            self.journal.record_all([('RX', {'session': role, 'fields': msg.fields})
                                     for role, msg in batch if role != 'ERROR'])
            return batch

        def handle(batch):
            for role, msg in batch:
                if role == 'ERROR':
                    raise Halt(msg)
                self.receive(role, msg)

        try:
            while True:
                if not rest:
                    role, msg = await self.queue.get()
                    (urgent if role in self.urgent_roles else rest).append((role, msg))
                sort()
                while urgent:
                    handle(take(urgent))
                turn = Turn()
                for item in take(rest) if rest else ():
                    if await turn.over():
                        sort()
                        while urgent:
                            handle(take(urgent))
                    handle([item])
                await asyncio.sleep(0)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.fail(str(exc))

    def receive(self, role, msg):
        self.history.append((role, msg))
        self.track(msg)
        if self.watching and self.matches(role, msg, self.watching):
            self.output.emit('fix', **self.event(role, msg))
        if top(msg, 35) in ('j', '3'):
            waiter = self.reject_waiter(role, msg)
            if waiter is None:
                self.output.emit('unmatched-reject', **self.event(role, msg))
            else:
                # A correlated reject is a final reply even when the
                # ordinary collector expects multiple AF/MD fragments.
                waiter['rows'].append(msg)
                waiter['future'].set_result(waiter['rows'])
            return
        if not self.waiters:
            return
        for waiter in self.waiters.replies(role, msg):
            if not waiter['future'].done():
                if waiter['accept'](msg):
                    waiter['rows'].append(msg)
                    if waiter['done'](waiter['rows']):
                        waiter['future'].set_result(waiter['rows'])

    def fail(self, reason, *, announce=True):
        self.failure = str(reason)
        if announce:
            self.output.emit('session-error', error=self.failure)
        for waiter in self.waiters:
            if not waiter['future'].done():
                waiter['future'].set_exception(Halt(self.failure))

    def reject_waiter(self, role, msg):
        """Never guess from MsgType alone, or fan one reject out to all orders."""
        ref_sequence, ref_id, ref_type = top(msg, 45), top(msg, 379), top(msg, 372)
        if not self.waiters or (ref_sequence is None and ref_id is None):
            return None
        session = self.sessions.get(role)
        matches = []
        for waiter in self.waiters.rejects(role, ref_id, ref_sequence):
            if waiter['future'].done() or not waiter.get('sending'):
                continue
            request = waiter['request']
            kind, identity = request_identity(request)
            if ref_type is not None and ref_type != kind:
                continue
            references = {identity}
            if kind == 'H':
                references.add(request.get(11))
            if ref_id is not None and ref_id not in references:
                continue
            if ref_sequence is not None:
                sequence = waiter.get('sequence')
                if sequence is None and session and hasattr(session, 'request_sequence'):
                    sequence = session.request_sequence(request)
                if sequence is None or str(sequence) != ref_sequence:
                    continue
            matches.append(waiter)
        return matches[0] if len(matches) == 1 else None

    def track(self, msg):
        if top(msg, 35) not in ('N', '8'):
            return
        self._ensure_order_indexes()
        if top(msg, 35) == 'N':
            for leg in msg.groups(73, 11):
                order = self._known_by_cl.get(leg[11])
                if order is not None:
                    order['status'] = leg.get(39, order.get('status'))
            list_id, list_status = top(msg, 66), top(msg, 431)
            for order in self._known_by_list.get(list_id, {}).values():
                if list_status == '7' and order.get('oco_list_id') == list_id:
                    order['status'] = '8'
                if order.get('list_id') == list_id:
                    if list_status in ('6', '7'):
                        order['status'] = 'C' if list_status == '6' else '8'
                    elif list_status == '3':
                        order['status'] = '0'
            return
        cl, order_id, parent = top(msg, 11), top(msg, 37), top(msg, 21014)
        order = self._known_by_cl.get(cl)
        if order is None and order_id not in (None, 'NONE'):
            order = self._known_by_order.get(order_id)
        if order is not None:
            if cl:
                self._bind_request_id(order, cl)
            if order_id not in (None, 'NONE'):
                old_id = order.get('order_id')
                if old_id != order_id and self._known_by_order.get(old_id) is order:
                    del self._known_by_order[old_id]
                order['order_id'] = order_id
                self._known_by_order[order_id] = order
            order['status'] = top(msg, 39)
            order['filled_quantity'] = top(msg, 14)
        elif parent in self._known_by_order and order_id not in (None, 'NONE'):
            self._append_known_order({'ids': {cl} if cl else set(), 'cl_ord_id': cl,
                'order_id': order_id, 'symbol': top(msg, 55), 'side': top(msg, 54),
                'ord_type': top(msg, 40), 'status': top(msg, 39), 'parent_order_id': parent})

    def _ensure_order_indexes(self):
        """Legacy callers may seed known_orders directly; rebuild only then."""
        if (getattr(self, '_known_index_source', None) is self.known_orders and
                getattr(self, '_known_index_length', -1) == len(self.known_orders)):
            return
        self._known_by_cl, self._known_by_order, self._known_by_list = {}, {}, {}
        for order in self.known_orders:
            self._index_known_order(order)
        self._known_index_source = self.known_orders
        self._known_index_length = len(self.known_orders)

    def _index_known_order(self, order):
        for cl in order['ids']:
            self._known_by_cl[cl] = order
        if order.get('order_id') not in (None, 'NONE'):
            self._known_by_order[order['order_id']] = order
        list_id = order.get('list_id') or order.get('oco_list_id')
        if list_id:
            self._known_by_list.setdefault(list_id, {})[id(order)] = order

    def _append_known_order(self, order):
        self._ensure_order_indexes()
        self.known_orders.append(order)
        self._index_known_order(order)
        self._known_index_length += 1

    def _bind_request_id(self, order, cl):
        self._ensure_order_indexes()
        if (self._known_by_cl.get(order.get('cl_ord_id')) is not order and
                self._known_by_order.get(order.get('order_id')) is not order):
            # An explicitly targeted external order becomes known when we
            # submit its cancel/replace, so its reply can be found by new ID.
            self._append_known_order(order)
        order['ids'].add(cl)
        self._known_by_cl[cl] = order

    @staticmethod
    def matches(role, msg, args):
        return (not args.session or args.session == role) and (not args.type or args.type == top(msg, 35))

    async def connect(self, role):
        if self.failure or self.closing:
            raise Halt((self.failure or 'Client is closing') + '; start a new CLI after reconciling orders')
        async with self.connect_locks.setdefault(role, asyncio.Lock()):
            if self.failure or self.closing:
                raise Halt(self.failure or 'Client is closing')
            if role not in self.sessions:
                session = self.make(role, self.queue, self.journal)
                self.sessions[role] = session
                try:
                    await session.start()
                except BaseException as exc:
                    self.fail(str(exc) or role + ' startup cancelled')
                    raise
                self.output.emit('connected', session=role, sender_comp_id=self.cfg['connection']['sender_comp_id'],
                                 cancel_on_disconnect=False)
            return self.sessions[role]

    async def before_send(self, role, request):
        """Override to recheck order controls after pacing, just before I/O."""

    def before_transmit(self):
        """Override to make what before_send recorded durable, for all the
        requests about to be sent together."""

    def _pace(self):
        rate = float(self.cfg.get('max_application_messages_per_second', 0))
        if not math.isfinite(rate) or rate < 0:
            raise CommandError('max_application_messages_per_second must be finite and nonnegative; 0 disables local pacing')
        return rate

    async def send(self, role, request):
        """Requests waiting at the same time are checked, recorded and sent
        together, in the order they came: each on its own would wait for the
        disk writes of all those before it."""
        session = await self.connect(role)
        self._pace()
        if not hasattr(self, '_outgoing'):
            self._outgoing, self._sender = deque(), None
        item = Outgoing(role, session, request)
        self._outgoing.append(item)
        if self._sender is None or self._sender.done():
            # Of no request in particular, so not in this one's context.
            self._sender = contextvars.Context().run(asyncio.create_task, self._send_waiting())
        try:
            await item.turn
            if self.failure or self.closing:
                raise Halt(self.failure or 'Client is closing')
            await self.before_send(role, request)
            if self.waiters:
                self.waiters.sending(role, request)
            item.checked.set_result(True)
            # Cancelled from here on, it is sent all the same.
            await item.sent
        finally:
            if item.turn.cancelled():
                # Normal sends have already left the queue. Only cancellation
                # before the sender picked up the request needs a search.
                with contextlib.suppress(ValueError):
                    self._outgoing.remove(item)
            if not item.checked.done():
                item.checked.set_result(False)

    async def _send_waiting(self):
        while self._outgoing:
            async with self.send_lock:
                rate = self._pace()
                if rate:
                    await asyncio.sleep(max(0, self.last_send + 1 / rate - time.monotonic()))
                batch = [self._outgoing.popleft() for _ in range(min(len(self._outgoing), 1 if rate else SEND_BATCH))]
                for item in batch:
                    if not item.turn.done():
                        item.turn.set_result(None)
                ready = [item for item in batch if await item.checked]
                if not ready:
                    continue
                self.last_send = time.monotonic()
                try:
                    self.before_transmit()
                    for session in dict.fromkeys(item.session for item in ready):
                        await self._transmit(session, [item for item in ready if item.session is session])
                except BaseException as exc:
                    for item in ready:
                        if not item.sent.done():
                            item.sent.set_exception(Halt('Sending stopped: ' + (str(exc) or type(exc).__name__)))
                            item.sent.exception()  # Its request may have been cancelled.
                    if not isinstance(exc, Exception):
                        raise

    async def _transmit(self, session, items):
        requests = [item.request for item in items]
        if hasattr(session, 'send_requests'):
            errors = await session.send_requests(requests)
        else:
            errors = []
            for request in requests:
                try:
                    errors.append(await session.send_request(request))
                except Exception as exc:
                    errors.append(exc)
        for item, error in zip(items, errors):
            if self.waiters and hasattr(session, 'request_sequence'):
                self.waiters.sent(item.role, item.request, session.request_sequence(item.request))
            if item.sent.done():
                continue
            if error is None:
                item.sent.set_result(None)
            else:
                item.sent.set_exception(error)
                item.sent.exception()

    async def exchange(self, role, request, accept, done=lambda rows: True):
        await self.connect(role)
        future = asyncio.get_running_loop().create_future()
        identity = request_identity(request)
        # Lightweight offline callers initialized the old collection with [].
        if isinstance(self.waiters, list):
            self.waiters = ReplyWaiters()
        previous = self.waiters.active.get((role, identity))
        if previous is not None and not previous['future'].done():
            raise CommandError('Request identity is already in flight: ' + str(identity))
        request_id = identity[1]
        mutates = request.msg_type in ('D', 'E', 'F', 'G', 'q')
        if mutates and request_id in self.pending_requests:
            raise CommandError('Request outcome is unresolved; reconcile before retrying: ' + str(request_id))
        waiter = {'role': role, 'future': future, 'rows': [], 'accept': accept, 'done': done,
                  'request': request, 'sending': False}
        self.waiters.add(waiter, identity)
        if mutates:
            self.pending_requests.add(request_id)
        try:
            await self.send(role, request)
            rows = await self.answer(waiter)
            if mutates:
                self.pending_requests.discard(request_id)
            return rows
        except asyncio.TimeoutError:
            raise Halt('Response timeout for MsgType (35)=' + request.msg_type +
                       '; outcome may be unknown. Query orders/status before retrying. Request ID: ' + str(request_id))
        except BaseException:
            if mutates and not waiter['sending']:
                self.pending_requests.discard(request_id)
            raise
        finally:
            self.waiters.remove(waiter)
            if not future.done():
                future.cancel()
            elif not future.cancelled():
                # A session can fail while this request is still rate queued;
                # send() then raises before the failed future is awaited.
                future.exception()

    async def answer(self, waiter):
        """The waiter's rows. The timeout is for silence: an answer of many
        messages may take longer than it while they keep arriving."""
        while True:
            received = len(waiter['rows'])
            done, _ = await asyncio.wait({waiter['future']}, timeout=self.timeout)
            if done:
                return waiter['future'].result()
            if len(waiter['rows']) == received:
                raise asyncio.TimeoutError

    async def metadata(self, refresh=False):
        if self.markets and not refresh:
            return
        request = self.m.asset_list()
        collector = MetadataCollector(request.get(320))
        def done(rows):
            collector.accept(rows[-1])
            return collector.done
        rows = await self.exchange('DC', request, lambda msg: top(msg, 35) == 'y' and top(msg, 320) == request.get(320), done)
        if top(rows[-1], 35) in ('j', '3'):
            self.report(rows, 'DC')
        markets = resolve_markets(collector.rows, load_catalog(), self.cfg.get('manual_metadata', {}))
        self.markets = {m.symbol: m for m in markets}

    async def market(self, symbol):
        await self.metadata()
        try:
            return self.markets[symbol]
        except KeyError:
            raise CommandError('Unknown catalog market: ' + str(symbol) + '; use catalog or markets')

    async def selection(self, args):
        await self.metadata()
        symbols = getattr(args, 'symbols', None) or ([args.symbol] if getattr(args, 'symbol', None) else [])
        catalog = load_catalog(getattr(args, 'apps', None))
        permitted = {row['symbol'] for row in catalog}
        if symbols and (set(symbols) - permitted or len(symbols) != len(set(symbols))):
            raise CommandError('Symbols must be unique and belong to the selected app/catalog')
        return [self.markets[s] for s in symbols or [r['symbol'] for r in catalog]]

    def validate_terms(self, market, quantity, prices=(), max_notional=None):
        quantity = dec(quantity)
        if market.paused or quantity <= 0 or quantity % market.lot:
            raise CommandError('Market paused or quantity is not a positive multiple of lot=' + str(market.lot))
        for price in prices:
            if price is not None and (dec(price) <= 0 or dec(price) % market.tick):
                raise CommandError('Price/trigger must be a positive multiple of tick=' + str(market.tick))
        if max_notional is not None and quantity * dec(prices[0]) > dec(max_notional):
            raise CommandError('Limit-price notional exceeds --max-notional (' + market.quote_symbol + ')')

    def remember(self, args, request):
        if args.name and args.name in self.aliases:
            raise CommandError('Order alias already exists: ' + args.name)
        cl = request.get(66) if request.msg_type == 'E' else request.get(11)
        order = {'ids': {cl}, 'cl_ord_id': cl, 'symbol': args.symbol,
                 'side': self.m.BUY if args.side == 'buy' else self.m.SELL,
                 'ord_type': ORDER_TYPES.get(getattr(args, 'type', 'limit')), 'status': 'unknown'}
        if request.msg_type == 'E':
            order['list_id'] = cl
            for leg_id, price in zip(request.all(11), (args.tp_price, args.sl_price)):
                self._append_known_order({'ids': {leg_id}, 'cl_ord_id': leg_id, 'symbol': args.symbol,
                    'side': order['side'], 'ord_type': '4' if price else '3', 'status': 'unknown', 'oco_list_id': cl})
        self._append_known_order(order)
        self.aliases['last'] = order
        if args.name:
            self.aliases[args.name] = order
        return order

    def target(self, args):
        self._ensure_order_indexes()
        order = self.aliases.get(args.target)
        if not order:
            order = self._known_by_cl.get(args.target) or self._known_by_order.get(args.target)
        if order:
            if args.symbol and args.symbol != order['symbol'] or args.side and self.m._side(args.side) != order['side']:
                raise CommandError('Symbol/side differs from the known order')
            return order
        if not args.symbol or not args.side:
            raise CommandError('Unknown alias/ID: supply --symbol and --side for an existing order')
        return {'ids': {args.target}, 'cl_ord_id': args.target, 'symbol': args.symbol,
                'side': self.m._side(args.side), 'ord_type': '2',
                'order_id': args.target if args.target.startswith('0x') else None}

    def report(self, rows, role='OE'):
        for msg in rows:
            self.output.emit('fix', **self.event(role, msg))
            kind = top(msg, 35)
            if kind in ('9', 'Y', 'j', '3') or (kind == '8' and top(msg, 150) == '8') or (kind == 'r' and top(msg, 531) == '0') or (kind == 'N' and top(msg, 431) == '7'):
                raise CommandError('Request rejected; see FIX fields above')

    async def execute(self, args):
        command, m = args.command, self.m
        if command == 'connect':
            for role in args.roles or ['DC', 'MD', 'OE']:
                await self.connect(role)
        elif command == 'sessions':
            self.output.emit('sessions', journal=str(self.journal_path), sessions={role: s.client.logged_on for role, s in self.sessions.items()})
        elif command == 'ping':
            request = m.Request('1', ((112, uid()),))
            started = time.monotonic()
            rows = await self.exchange(args.role, request, lambda msg: top(msg, 35) == '0' and top(msg, 112) == request.get(112))
            self.report(rows, args.role)
            self.output.emit('ping', session=args.role, elapsed_ms=round((time.monotonic() - started) * 1000, 2))
        elif command == 'markets':
            await self.metadata(refresh=True)
            markets = await self.selection(args)
            self.output.emit('markets', count=len(markets), markets=[asdict(market) for market in markets])
        elif command == 'orders':
            market = await self.market(args.symbol) if args.symbol else None
            request = spot(m.mass_status(symbol=args.symbol, side=args.side, order_type_filter=FILTERS[args.type], market_id=market.market_id if market else None), m)
            rows = await self.exchange('DC', request, lambda msg: top(msg, 35) == '8' and top(msg, 584) == request.get(584), lambda rows: top(rows[-1], 912) == 'Y')
            # Empty AF is an ExecType I report with OrdStatus 8, not a rejected order.
            turn = Turn()
            for row in rows:
                self.report([row], 'DC')
                await turn.over()
            self.output.emit('orders', count=sum(top(row, 37) != 'NONE' for row in rows))
        elif command in ('snapshot', 'subscribe'):
            markets = await self.selection(args)
            if command == 'subscribe' and args.name in self.sub_names:
                raise CommandError('Subscription alias already exists; unsubscribe it first')
            request = spot(m.market_data_request([x.symbol for x in markets], depth=args.depth, entry_types=args.entries,
                subscription='0' if command == 'snapshot' else '1', live=self.subscriptions,
                market_ids={x.symbol: x.market_id for x in markets}), m)
            rid = request.get(262)
            if command == 'subscribe':
                # Retain even when ACK times out, so unsubscribe can still target it.
                self.subscriptions[rid] = request
                self.sub_names[args.name] = rid
            rows = await self.exchange('MD', request, lambda msg: top(msg, 35) in ('W', 'Y') and top(msg, 262) == rid,
                lambda rows: top(rows[-1], 35) == 'Y' or len({top(row, 55) for row in rows if top(row, 35) == 'W'}) == len(markets))
            self.report(rows, 'MD')
            self.output.emit(command, md_req_id=rid, snapshot_count=len(rows), symbols=[x.symbol for x in markets])
        elif command == 'unsubscribe':
            ids = list(self.subscriptions) if args.subscription == 'all' else [self.sub_names.get(args.subscription, args.subscription)]
            for rid in ids:
                if rid not in self.subscriptions:
                    raise CommandError('Unknown subscription; unsubscribe requires the original V from this session')
                await self.send('MD', m.market_data_unsubscribe(self.subscriptions[rid]))
                del self.subscriptions[rid]
                self.sub_names = {name: value for name, value in self.sub_names.items() if value != rid}
                self.output.emit('unsubscribe-sent', md_req_id=rid, server_ack=False)
        elif command == 'watch':
            if args.session or not self.sessions:
                await self.connect(args.session or 'DC')
            self.watching = args
            try:
                deadline = time.monotonic() + args.seconds
                while time.monotonic() < deadline:
                    if self.failure:
                        raise Halt(self.failure)
                    await asyncio.sleep(min(0.1, deadline - time.monotonic()))
            finally:
                self.watching = None
        elif command == 'events':
            if not 1 <= args.limit <= 1000:
                raise CommandError('--limit must be 1..1000')
            for role, msg in [pair for pair in self.history if self.matches(*pair, args)][-args.limit:]:
                self.output.emit('fix', **self.event(role, msg))
        elif command == 'order':
            market = await self.market(args.symbol)
            prices = [args.price, args.stop, args.tp_trigger, args.tp_price, args.sl_trigger, args.sl_price]
            if args.max_notional and args.price is None:
                raise CommandError('--max-notional requires a limit price; trigger prices do not cap execution prices')
            self.validate_terms(market, args.quantity, prices, args.max_notional)
            templates = {}
            for prefix in ('tp', 'sl'):
                trigger, price, direction = [getattr(args, prefix + '_' + key) for key in ('trigger', 'price', 'direction')]
                if trigger is None and (price is not None or direction is not None):
                    raise CommandError('--' + prefix + '-trigger is required with its price/direction')
                templates[prefix] = m.Template(trigger, price, direction) if trigger else None
            request = spot(m.new_order(args.symbol, args.side, args.quantity, ORDER_TYPES[args.type], price=args.price,
                stop_px=args.stop, tif=TIFS[args.tif] if args.tif else ('1' if args.type == 'limit' else None),
                post_only=args.post_only, trigger_direction=args.direction, market_id=market.market_id, **templates), m)
            order = self.remember(args, request)
            rows = await self.exchange('OE', request, lambda msg: top(msg, 35) == '8' and top(msg, 11) == request.get(11) and top(msg, 150) not in ('A', 'E', '6'))
            self.report(rows)
            self.output.emit('order', alias=args.name or 'last', cl_ord_id=request.get(11), order_id=order.get('order_id'))
        elif command in ('status', 'cancel', 'replace'):
            order = self.target(args)
            market = await self.market(order['symbol'])
            cl, oid = order['cl_ord_id'], order.get('order_id')
            if order.get('list_id') and command != 'cancel':
                raise CommandError('Use a leg ClOrdID for status/replace, or orders for the OCO group')
            if command == 'status':
                request = spot(m.order_status(cl, order['symbol'], order['side'], order_id=oid), m)
                rows = await self.exchange('DC', request, lambda msg: top(msg, 35) == '8' and top(msg, 790) == request.get(790))
                self.report(rows, 'DC')
                return
            if command == 'cancel':
                request = spot(m.cancel(cl, order['symbol'], order['side'], order_id=None if order.get('list_id') else oid, market_id=market.market_id), m)
            else:
                self.validate_terms(market, args.quantity, [args.price, args.stop])
                request = spot(m.replace(cl, order['symbol'], order['side'], args.quantity,
                    ORDER_TYPES[args.type] if args.type else order.get('ord_type', '2'), price=args.price,
                    stop_px=args.stop, order_id=oid, market_id=market.market_id), m)
            self._bind_request_id(order, request.get(11))
            def accept(msg):
                kind = top(msg, 35)
                return (kind == 'N' and order.get('list_id') == top(msg, 66) and top(msg, 431) in ('6', '7')) or (kind in ('8', '9') and top(msg, 11) == request.get(11) and top(msg, 150) not in ('A', 'E', '6'))
            rows = await self.exchange('OE', request, accept)
            self.report(rows)
            if command == 'replace':
                order['cl_ord_id'] = request.get(11)
            if order.get('list_id') and command == 'cancel':
                order['status'] = '4'
            self.output.emit(command, request_cl_ord_id=request.get(11), target=cl)
        elif command == 'mass-cancel':
            market = await self.market(args.symbol) if args.symbol else None
            request = spot(m.mass_cancel(symbol=args.symbol, market_id=market.market_id if market else None, order_type_filter=FILTERS[args.type]), m)
            rows = await self.exchange('OE', request, lambda msg: top(msg, 35) == 'r' and top(msg, 11) == request.get(11))
            self.report(rows)
            self.output.emit('mass-cancel-ack', note='Query orders for final account state; per-order reports may still follow')
        elif command == 'oco':
            market = await self.market(args.symbol)
            self.validate_terms(market, args.quantity, [args.tp_trigger, args.tp_price, args.sl_trigger, args.sl_price])
            legs = [m.Leg(getattr(args, prefix + '_trigger'), getattr(args, prefix + '_price'),
                TIFS.get(getattr(args, prefix + '_tif')), getattr(args, prefix + '_post_only')) for prefix in ('tp', 'sl')]
            request = spot(m.oco(args.symbol, args.side, args.quantity, *legs, market_id=market.market_id), m)
            self.remember(args, request)
            rows = await self.exchange('OE', request, lambda msg: top(msg, 35) == 'N' and top(msg, 66) == request.get(66) and top(msg, 431) in ('3', '6', '7'))
            self.report(rows)
            self.output.emit('oco', alias=args.name or 'last', list_id=request.get(66), leg_cl_ord_ids=request.all(11))
        else:
            raise CommandError('Unknown connected command: ' + command)

    async def close(self):
        # No account-wide cancel-on-disconnect. Manual commands deliberately persist.
        self.closing = True
        self.fail('Client closed; reconcile unresolved requests before retrying', announce=False)
        active = [{key: value for key, value in o.items() if key != 'ids'} for o in self.known_orders if o.get('status') not in TERMINAL]
        if active or self.pending_requests:
            self.output.emit('orders-remain', known_nonterminal_orders=active, unknown_outcome_requests=sorted(self.pending_requests),
                             note='Manual orders were not auto-cancelled. Query orders, then cancel by ID as needed.')
        errors = []
        for role, session in reversed(list(self.sessions.items())):
            try:
                await session.close()
            except Exception as exc:
                errors.append(role + ': ' + str(exc))
        self.pump_task.cancel()
        await asyncio.gather(self.pump_task, return_exceptions=True)
        self.journal.close()
        self.output.emit('closed', journal=str(self.journal_path), close_errors=errors)
        if errors:
            raise Halt('; '.join(errors))


def config_path(args):
    candidate = args.config or os.environ.get('CURATED_CONFIG')
    if candidate:
        return Path(candidate).expanduser().resolve()
    local = HERE / 'config.local.json'
    return local if local.exists() else HERE / 'config.json'


def read_config(path):
    if not path.is_file():
        raise CommandError('Config missing: ' + str(path) + '; copy config.example.json and set connection credentials')
    return json.loads(path.read_text())


def fresh_journal(state_dir):
    state_dir.mkdir(parents=True, exist_ok=True)
    return state_dir.resolve() / (datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ-') + uid()[:8] + '.sqlite3')


def doctor(cfg, config_dir, output):
    from testnet_smoke import validate_target
    validate_target(cfg)
    sdk = cfg.get('fix_python_path')
    root, _, _ = load_sdk(config_dir / sdk if sdk else None)
    if importlib.util.find_spec('quickfix') is None:
        raise CommandError('QuickFIX missing; install requirements.txt with this Python: ' + sys.executable)
    import quickfix
    quickfix.DataDictionary(str(root / 'FIX44-desk.xml'))
    from cryptography import x509
    from cryptography.hazmat.primitives import serialization
    from curated_fix import logon
    import hashlib
    connection = cfg['connection']
    key = logon.load_private_key(config_dir / connection['private_key_file'])
    matches = logon.public_key_hex(key) == connection['api_key'].lower().removeprefix('0x')
    del key
    if not matches:
        raise CommandError('API public key does not match the configured private key')
    cert = x509.load_pem_x509_certificate((config_dir / connection['ca_file']).read_bytes())
    pin = hashlib.sha256(cert.public_bytes(serialization.Encoding.DER)).hexdigest()
    if pin != connection['certificate_sha256'].replace(':', '').lower():
        raise CommandError('Configured certificate fingerprint differs from the certificate file')
    if not connection['sender_comp_id'] or not 5 <= int(connection.get('heartbeat_seconds', 5)) <= 60:
        raise CommandError('CompID must be set and heartbeat must be 5..60 seconds')
    output.emit('doctor', status='passed', python=sys.executable, sdk=str(root), sender_comp_id=connection['sender_comp_id'],
                endpoint=connection['host'] + ':' + str(connection['port']), key_matches=True, certificate_pin_matches=True,
                catalog_markets=len(load_catalog()), network_tested=False)


def offline(args, output):
    if args.command in ('quit', 'exit'):
        return True
    if args.command == 'catalog':
        rows = load_catalog(args.apps)
        output.emit('catalog', count=len(rows), markets=[{'symbol': row['symbol'], 'apps': row['apps']} for row in rows])
        return True
    if args.command == 'help':
        p = parser(shell=True)
        if args.topic:
            p.parse_args([args.topic, '--help'])
        else:
            p.print_help()
        return True
    if args.command == 'demo':
        from all_markets import demo
        text = io.StringIO()
        with contextlib.redirect_stdout(text):
            demo(load_catalog(args.apps))
        output.emit('demo', summary=text.getvalue())
        return True
    return False


async def read_line(prompt):
    # Event-loop stdin avoids a blocked input() worker preventing Ctrl-C shutdown.
    if sys.stdin.isatty():
        print(prompt, end='', flush=True, file=sys.stderr)
    loop = asyncio.get_running_loop()
    future = loop.create_future()
    def ready():
        if not future.done():
            future.set_result(sys.stdin.readline())
    loop.add_reader(sys.stdin.fileno(), ready)
    try:
        return await future
    finally:
        loop.remove_reader(sys.stdin.fileno())


async def run(args, output):
    if offline(args, output):
        return 0
    if args.command == 'maker' and args.mode == 'demo':
        offline(argparse.Namespace(command='demo', apps=args.apps), output)
        return 0
    path = config_path(args)
    cfg = read_config(path)
    if args.command == 'doctor':
        doctor(cfg, path.parent, output)
        return 0
    journal_path = fresh_journal(args.state_dir)
    if args.command == 'smoke':
        from testnet_smoke import SmokeRun
        smoke = SmokeRun(cfg, path.parent, journal_path, orders=args.orders, symbol=args.symbol,
                         quantity=args.quantity, max_notional=args.max_notional)
        result = await smoke.run()
        result_path = journal_path.with_suffix('.smoke.json')
        result_path.write_text(json.dumps(result, indent=2, default=str) + '\n')
        output.emit('smoke', result_file=str(result_path), **result)
        return 0 if result['status'] == 'passed' else (130 if result['status'] == 'interrupted' else 1)
    if args.command == 'maker':
        from all_markets import run_connected
        from testnet_smoke import validate_target
        validate_target(cfg)
        await run_connected(cfg, load_catalog(args.apps), path.parent, journal_path, mode=args.mode)
        return 0
    client = Client(cfg, path.parent, journal_path, output, args.timeout)
    try:
        if args.command not in ('shell', 'script'):
            await client.execute(args)
            return 0
        p = parser(shell=True)
        script = args.file.read_text().splitlines() if args.command == 'script' else None
        if script is None:
            output.emit('shell', commands='help / help order / quit', endpoint=cfg['connection']['host'],
                        note='Manual orders remain after exit. Smoke tests cancel only their own orders.')
            await client.execute(p.parse_args(['connect']))
        while True:
            line = (script.pop(0) if script else None) if script is not None else await read_line('curated> ')
            if line is None or script is None and line == '':
                break
            try:
                tokens = shlex.split(line, comments=True)
                if not tokens:
                    continue
                command = p.parse_args(tokens)
                if command.command in ('quit', 'exit'):
                    break
                if command.command == 'doctor':
                    doctor(cfg, path.parent, output)
                elif not offline(command, output):
                    await client.execute(command)
            except SystemExit as exc:
                if exc.code:
                    raise CommandError('Invalid command')
            except (CommandError, ValueError) as exc:
                output.emit('error', error=str(exc))
                if script is not None:
                    return 1
        return 0
    finally:
        await client.close()


async def interruptible(args, output):
    # QuickFIX's extension import resets the native SIGINT handler. Import it
    # before installing asyncio handlers, or Ctrl-C terminates without finally.
    offline_command = args.command in ('help', 'catalog', 'demo', 'quit', 'exit') or (args.command == 'maker' and args.mode == 'demo')
    if not offline_command:
        try:
            import quickfix
        except ImportError as exc:
            raise CommandError('QuickFIX is required; install requirements.txt with ' + sys.executable) from exc
    task = asyncio.current_task()
    loop = asyncio.get_running_loop()
    def stop():
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.remove_signal_handler(sig)
        task.cancel()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop)
    try:
        return await run(args, output)
    finally:
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.remove_signal_handler(sig)


def main(argv=None):
    output = None
    try:
        args = parser().parse_args(argv)
        logging.basicConfig(level=logging.INFO if args.verbose else logging.WARNING, format='%(levelname)s %(message)s')
        output = Output(args.json, args.output)
        return asyncio.run(interruptible(args, output))
    except (asyncio.CancelledError, KeyboardInterrupt):
        if output:
            output.emit('interrupted', note='Sessions closed; manual orders are not auto-cancelled')
        return 130
    except Exception as exc:
        if output:
            output.emit('error', error=str(exc))
        else:
            print('error: ' + str(exc), file=sys.stderr)
        return 1
    finally:
        if output:
            output.close()


if __name__ == '__main__':
    raise SystemExit(main())
