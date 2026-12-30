"""Fair, event-driven reconciliation of compact native-tick price grids.

Each turn selects one mutation. By default the FIX writer can take the next
batch while all preceding ACKs are still outstanding. OE fills/cancels wake their market
ahead of initial grid construction; no market waits for a full catalog sweep.
The existing FIX limiter and correlated acknowledgements remain authoritative.
"""
import asyncio
from collections import Counter, deque
import heapq
import time

from dense_grid import build_grid
from fix_runtime import BPS, ceil, dec, fmt
from gui_core import WritePipeline


class EventMaker:
    def __init__(self, context, settings):
        from gui_strategies import ensure_controls
        self.context, self.s, self.job, self.settings = context, context.service, context.job, settings
        ensure_controls(self.s, self.job['id'])
        self.symbols = list(settings['symbols'])
        self.queue = deque(self.symbols)
        self.states = {symbol:dict(plan=None, iterator=None, key=None, retry_at=0, exhausted=False,
                                   status='queued', reason='Waiting for first quote', reference=None, reference_wait=False,
                                   frontiers={}, outer_iterator=None, outer_exhausted=False, use_outer=True,
                                   invalid_orders=deque(), invalid_refresh=False,
                                   crossing_frontiers={}, guarded_plan=None,
                                   blocked_operations=set(), hold_reason='') for symbol in self.symbols}
        self.job['market_states'] = {symbol:dict(status='queued', reason='Waiting for first quote') for symbol in self.symbols}
        self.s.grid_plans = getattr(self.s, 'grid_plans', {})
        self.s.grid_plans[self.job['id']] = {}
        self.pause = self.s.pause_events[self.job['id']]
        self.cancel = self.s.cancel_events[self.job['id']]
        self.control_ack = self.s.control_acks[self.job['id']]
        self.wakeup = self.s.maker_wakeup
        self.paused_at = None
        self.last_review = 0
        self.priority_burst = 0
        self.total_desired = 0
        self.risk_cancels = set()
        self.max_in_flight = int(settings.get('max_in_flight', 0))
        if self.max_in_flight < 0:
            raise ValueError('max_in_flight must be nonnegative')
        self.writer = WritePipeline(self.s)
        self.in_flight = {}
        self.by_market = Counter()
        self.pending_quantities = {}
        self.pending_levels = {}
        self.pending_cancels = set()
        self.deferred_dirty = {}
        self.fatal_error = None
        self.cancel_inventory = None
        self.last_telemetry = None
        self.job.update(in_flight_count=0, peak_in_flight=0)

    def owned(self, symbol=None):
        if symbol is None:return self.s.open_orders(self.job['id'])
        try:return self.s.open_orders(self.job['id'], symbol=symbol)
        except TypeError:
            return [o for o in self.s.open_orders(self.job['id']) if o['symbol']==symbol]

    def own_count(self):
        counter = getattr(self.s, 'open_order_count', None)
        return counter(self.job['id']) if counter else len(self.owned())

    def quantity_at(self, symbol, side, price):
        lookup = getattr(self.s, 'own_quantity_at', None)
        if lookup:
            quantity = lookup(self.job['id'], symbol, side, price)
        else:
            # Compatibility for older adapters and lightweight offline fakes.
            quantity = sum((dec(o.get('leaves') or 0) for o in self.owned(symbol)
                if ('buy' if o['side']=='1' else 'sell')==side and dec(o['price'])==price), dec(0))
        return quantity+self.pending_quantities.get((symbol, side, price), dec(0))

    def active_order(self, order_id):
        order = self.s.orders.get(order_id)
        if (order and order.get('owner')==self.job['id'] and order.get('status') not in ('2','4','8','C')
                and order.get('listed_open', True) and dec(order.get('leaves') or 0)>0):
            return order
        return None

    def pending_prices(self, symbol):
        def best(side):
            levels = self.pending_levels.get((symbol, side))
            if not levels:return None
            heap, live = levels
            while heap and heap[0] not in live:
                heapq.heappop(heap)
            if heap:return -heap[0] if side=='buy' else heap[0]
        return best('buy'), best('sell')

    def pending_level(self, key, add):
        symbol, side, price = key
        level = -price if side=='buy' else price
        heap, live = self.pending_levels.setdefault((symbol, side), ([], set()))
        if add:
            live.add(level)
            heapq.heappush(heap, level)
        else:
            live.discard(level)
            if not live:
                del self.pending_levels[symbol, side]
            elif len(heap) > 2 * len(live):
                heap[:] = live
                heapq.heapify(heap)

    def can_submit(self):
        return self.writer.ready.is_set() and (not self.max_in_flight or len(self.in_flight) < self.max_in_flight)

    def crosses_own(self, symbol, side, price, pending=None):
        check = getattr(self.s, 'crossing_own_order', None)
        if check and check(symbol, side, price):return True
        # Include this maker's not-yet-sent tasks as well as the service's
        # account-wide active/sent orders. They still occupy the same grid.
        bid, ask = self.pending_prices(symbol) if pending is None else pending
        return (ask is not None and price>=ask) if side=='buy' else (bid is not None and price<=bid)

    def reset_scan(self, state, outward=False):
        plan = state['plan']
        if plan is None:return
        limits = state['crossing_frontiers']
        state.update(iterator=plan.iter_quotes_after(limits), exhausted=False)
        if outward:
            frontiers = dict(state['frontiers'])
            for side, price in limits.items():
                old = frontiers.get(side)
                frontiers[side] = price if old is None else min(old, price) if side=='buy' else max(old, price)
            state.update(outer_iterator=plan.iter_quotes_after(frontiers), outer_exhausted=False)

    def guard_crossing_ranges(self, symbol):
        """Clip lazy scans, retaining the complete desired grid for later retry.

        Crossing is monotone on each side. A binary search finds the temporary
        boundary without constructing or walking the intervening native ticks.
        Stable boundaries need only endpoint checks on subsequent turns.
        """
        state = self.states[symbol]
        plan = state['plan']
        pending = self.pending_prices(symbol)
        limits = {}
        for side in ('buy', 'sell'):
            segments = [segment for segment in plan.segments if segment.side==side]
            if not segments:continue
            lo, hi = min(segment.first for segment in segments), max(segment.last for segment in segments)
            tick = plan.market.tick
            crosses = lambda index:self.crosses_own(symbol, side, tick*index, pending)
            near = hi if side=='buy' else lo
            if not crosses(near):continue
            old = state['crossing_frontiers'].get(side)
            if old is not None:
                index = int(old/tick)
                adjacent = index-1 if side=='buy' else index+1
                if lo<=index<=hi and crosses(index) and (adjacent<lo or adjacent>hi or not crosses(adjacent)):
                    limits[side] = old
                    continue
            far = lo if side=='buy' else hi
            if crosses(far):
                limits[side] = tick*far
                continue
            left, right = lo, hi
            while left+1<right:
                middle = (left+right)//2
                if crosses(middle)==(side=='buy'):right=middle
                else:left=middle
            limits[side] = tick*(right if side=='buy' else left)
        if limits!=state['crossing_frontiers'] or state['guarded_plan'] is not plan:
            state.update(crossing_frontiers=limits, guarded_plan=plan)
            # The full scan restores previously blocked inner ticks even if
            # the construction frontier has already advanced farther outward.
            self.reset_scan(state, outward=True)

    def publish(self, symbol, status, reason=''):
        self.states[symbol].update(status=status, reason=reason)
        self.job['market_states'][symbol] = dict(status=status, reason=reason)

    def wait_for_reference(self, symbol, exc):
        state = self.states[symbol]
        first_wait = not state['reference_wait']
        # No valid desired grid means there is no basis for declaring an
        # acknowledged order obsolete. Retain it, and discard cancellations
        # queued under the previous grid until a fresh plan can be calculated.
        state.update(key=None, plan=None, iterator=None, outer_iterator=None,
                     exhausted=True, outer_exhausted=True, invalid_refresh=False, reference_wait=True)
        state['invalid_orders'].clear()
        self.risk_cancels.discard(symbol)
        self.s.grid_plans[self.job['id']].pop(symbol, None)
        self.publish(symbol, 'reference_unavailable', str(exc))
        if first_wait:
            self.context.log(symbol + ': reference unavailable; retaining existing orders and waiting: ' + str(exc), 'warning')

    def review(self, only=None):
        from gui_strategies import reference_for, grid_reason
        for symbol in (self.symbols if only is None else (only,)):
            state = self.states[symbol]
            changed = state['invalid_refresh']
            recovering_reference = state['reference_wait']
            try:
                market = self.s.fix.markets[symbol]
                ref, bid, ask = reference_for(self.s, market, self.settings, self.job['id'])
                key = ref, bid, ask
                if key != state['key']:
                    plan = build_grid(market, ref, self.settings['bands'], bid, ask)
                    state.update(plan=plan, iterator=plan.iter_quotes(), key=key, reference=ref, exhausted=False,
                                 outer_iterator=plan.iter_quotes_after(state['frontiers']), outer_exhausted=False)
                    self.s.grid_plans[self.job['id']][symbol] = plan
                    changed = True
                    self.publish(symbol, 'building' if plan.count else 'blocked', grid_reason(plan))
                elif state['status'] == 'reference_unavailable':
                    self.reset_scan(state)
                    self.publish(symbol, 'replenishing', grid_reason(state['plan']))
            except Exception as exc:
                self.wait_for_reference(symbol, exc)
                continue
            state['reference_wait'] = False
            if changed:
                plan = state['plan']
                state['invalid_orders'] = deque(order['order_id'] for order in self.owned(symbol)
                    if plan.quote_at('buy' if order['side']=='1' else 'sell', dec(order['price'])) is None)
                state['invalid_refresh'] = False
                if state['invalid_orders']:self.risk_cancels.add(symbol)
                else:self.risk_cancels.discard(symbol)
            if recovering_reference:
                self.context.log(symbol + ': reference recovered at ' + fmt(ref) + '; '
                    + str(len(state['invalid_orders'])) + ' obsolete-price orders queued for repricing')
        self.total_desired = sum(v['plan'].count for v in self.states.values() if v['plan'])
        self.job['grid_order_count'] = self.total_desired
        if only is None:self.last_review = time.monotonic()

    def choose_market(self):
        eligible = {symbol for symbol in self.risk_cancels if time.monotonic()>=self.states[symbol]['retry_at']
                    and not self.states[symbol]['blocked_operations']}
        if eligible:
            symbol = next(s for s in self.queue if s in eligible)
            self.queue.remove(symbol); self.queue.append(symbol)
            return symbol, False
        urgent = getattr(self.s, 'urgent_markets', set()).intersection(self.symbols)
        # Urgent replenishment gets first service, but repeated fills cannot
        # permanently starve markets which still need their first quote.
        if urgent and self.priority_burst < 4:
            symbol = next(s for s in self.queue if s in urgent)
            self.s.urgent_markets.discard(symbol)
            self.priority_burst += 1
            return symbol, True
        self.priority_burst = 0
        symbol = self.queue.popleft(); self.queue.append(symbol)
        return symbol, False

    async def execute(self, kind, payload):
        from gui_strategies import action
        return await action(self.s, self.job, kind, payload)

    def hold_market(self, symbol, exc):
        state = self.states[symbol]
        operation = getattr(exc, 'operation', {})
        state['hold_reason'] = str(exc)
        if operation.get('id'):
            state['blocked_operations'].add(operation['id'])
        else:
            # Production action() always attaches the durable request. For an
            # adapter error, recover any outstanding requests from the bounded
            # unresolved index rather than installing an unrecoverable latch.
            operations = getattr(self.s, 'operations', {})
            candidates = (operations[key] for key in getattr(self.s, '_unresolved', operations)
                          if key in operations)
            for pending in candidates:
                if (pending.get('job_id') != self.job['id'] or pending.get('kind') not in ('order','cancel')
                        or pending.get('status') not in ('queued','running','unknown')):continue
                payload = pending.get('payload', {})
                affected = pending.get('symbol') or payload.get('symbol')
                if not affected and pending.get('kind')=='cancel':
                    affected = self.s.orders.get(payload.get('order_id'), {}).get('symbol')
                if not affected or affected==symbol:state['blocked_operations'].add(pending['id'])
        self.risk_cancels.discard(symbol)
        if state['blocked_operations']:
            self.publish(symbol, 'blocked', 'Awaiting authoritative reconciliation: '+str(exc))
        else:
            # Every actual send has a persisted operation before execution. No
            # unresolved mutation means this failure is safe to replan/retry.
            state.update(key=None, invalid_refresh=True, retry_at=time.monotonic()+5)
            self.publish(symbol, 'blocked', 'Waiting to retry after a local request failure: '+str(exc))
        self.wakeup.set()

    def market_available(self, symbol):
        state = self.states[symbol]
        for identity in tuple(state['blocked_operations']):
            operation = getattr(self.s, 'operations', {}).get(identity, {})
            if operation.get('status')=='completed' or (operation.get('status')=='failed' and operation.get('phase') not in ('sending','submitting','confirming')):
                state['blocked_operations'].remove(identity)
                state.update(key=None, invalid_refresh=True, retry_at=0)
        if state['blocked_operations']:
            self.risk_cancels.discard(symbol)
            self.publish(symbol, 'blocked', 'Awaiting authoritative reconciliation: '+state['hold_reason'])
            return False
        try:
            if getattr(self.s, '_recovering', False):raise ValueError('Waiting for FIX reconnection and reconciliation')
            barrier = getattr(self.s, 'check_order_barrier', None)
            if barrier:barrier(symbol)
        except Exception as exc:
            self.risk_cancels.discard(symbol)
            self.publish(symbol, 'blocked', str(exc))
            return False
        return True

    def launch(self, kind, payload, symbol, allow_paused=False):
        if self.context.stop.is_set() or getattr(self.s, '_recovering', False) or not self.can_submit():
            return False
        if self.job.get('mass_cancel_in_progress') or self.pause.is_set() and not allow_paused:
            return False
        key = None
        if kind == 'order':
            key = symbol, payload['side'], dec(payload['price'])
            if key not in self.pending_quantities:self.pending_level(key, True)
            self.pending_quantities[key] = self.pending_quantities.get(key, dec(0))+dec(payload['quantity'])
        else:
            if payload['order_id'] in self.pending_cancels:
                return False
            self.pending_cancels.add(payload['order_id'])
        mutation = dict(kind=kind, payload=dict(payload), symbol=symbol, key=key)
        task = self.writer.start(self.complete(mutation))
        self.in_flight[task] = mutation
        self.by_market[symbol] += 1
        self.job['in_flight_count'] = len(self.in_flight)
        self.job['peak_in_flight'] = max(self.job.get('peak_in_flight', 0), len(self.in_flight))
        return True

    async def complete(self, mutation):
        from gui_strategies import MutationFailed, MutationUncertain, QuoteRejected
        kind, payload, symbol, key = (mutation[x] for x in ('kind', 'payload', 'symbol', 'key'))
        state = self.states[symbol]
        try:
            if kind == 'order' and (self.pause.is_set() or self.context.stop.is_set()):
                raise ValueError('Quoting paused or stopped before launching this order')
            if kind == 'cancel' and payload.get('cancel_reason') == 'reprice':
                from gui_strategies import reference_for
                try:
                    market = self.s.fix.markets[symbol]
                    current_key = reference_for(self.s, market, self.settings, self.job['id'])
                except Exception as exc:
                    self.wait_for_reference(symbol, exc)
                    return
                # Another task can update the feed/book between scheduling
                # this cancel and executing it. Replan before cancelling under
                # a changed or unavailable reference; user controls bypass it.
                if state['plan'] is None or current_key != state['key']:
                    state.update(key=None, invalid_refresh=True)
                    return
                order = self.active_order(payload['order_id'])
                if order is None or state['plan'].quote_at(
                        'buy' if order['side']=='1' else 'sell', dec(order['price'])) is not None:
                    return
            await self.execute(kind, payload)
            if kind == 'order':
                frontier = state['frontiers'].get(payload['side'])
                state['frontiers'][payload['side']] = (min(frontier, key[2]) if frontier is not None and payload['side']=='buy'
                    else max(frontier, key[2]) if frontier is not None else key[2])
                if state['plan'] is None or state['plan'].quote_at(payload['side'], key[2]) is None:
                    # The grid changed while this request awaited its ACK.
                    # Rebuild this market's invalid inventory once on review.
                    state['invalid_refresh'] = True
        except QuoteRejected as exc:
            self.publish(symbol, 'blocked', 'Server rejected the quote: '+str(exc))
            state.update(retry_at=time.monotonic()+5)
        except MutationUncertain as exc:
            self.hold_market(symbol, exc)
        except MutationFailed as exc:
            self.publish(symbol, 'blocked', 'Waiting to retry after a definitive request failure: '+str(exc))
            state.update(key=None, invalid_refresh=True, retry_at=time.monotonic()+5)
        except ValueError as exc:
            if kind != 'order':
                self.publish(symbol, 'blocked', 'Waiting to retry cancellation: '+str(exc))
                state.update(key=None, invalid_refresh=True, retry_at=time.monotonic()+5)
            else:
                # This is a definitive local not-sent result. A paused or
                # stopped run stays idle; otherwise the tick can be replanned.
                self.publish(symbol, 'funding_wait' if 'balance' in str(exc).lower() else 'replenishing', str(exc))
                state.update(key=None, retry_at=time.monotonic()+(2 if 'balance' in str(exc).lower() else .1))
        except asyncio.CancelledError:
            self.hold_market(symbol, RuntimeError('An in-flight maker mutation was cancelled; reconcile its outcome before retrying'))
        except Exception as exc:
            self.hold_market(symbol, exc)
        finally:
            # Release pending coverage and remove the completed task together,
            # without an await, before another scheduler turn can observe them.
            if kind == 'order':
                remaining = self.pending_quantities.get(key, dec(0))-dec(payload['quantity'])
                if remaining > 0:self.pending_quantities[key] = remaining
                else:
                    self.pending_quantities.pop(key, None)
                    self.pending_level(key, False)
                    # A fill may have reached OE state while its submission
                    # still occupied this window. Preserve its exact tick for
                    # immediate repair once temporary pending coverage clears.
                    dirty = self.deferred_dirty.pop(key, set())
                    if dirty:
                        self.s.dirty_orders.setdefault(symbol, set()).update(dirty)
                        self.s.urgent_markets.add(symbol)
            else:
                self.pending_cancels.discard(payload['order_id'])
            self.in_flight.pop(asyncio.current_task(), None)
            self.by_market[symbol] -= 1
            self.job['in_flight_count'] = len(self.in_flight)
            self.job['cycles'] = self.job.get('cycles', 0)+1
            # An OE fill can arrive before its original ACK waiter finishes.
            # Re-scan after releasing pending coverage, preserving the separate
            # outward iterator so initial grid construction still advances.
            if state['plan']:
                self.reset_scan(state)
            self.wakeup.set()

    async def drain(self, raise_errors=True):
        """Settle every launched task before a lifecycle ACK or outer cleanup."""
        while self.in_flight:
            await asyncio.gather(*(asyncio.shield(task) for task in tuple(self.in_flight)), return_exceptions=True)
        # A cancelled waiter can leave its shielded transport task running.
        # Lifecycle controls must wait for that task too, even though the
        # scheduler slot has already moved to an operation-based hold.
        tasks = getattr(self.s, 'tasks', {})
        unsettled = {tasks[identity] for state in self.states.values() for identity in state['blocked_operations']
                     if identity in tasks and not tasks[identity].done()}
        if unsettled:
            await asyncio.gather(*(asyncio.shield(task) for task in unsettled), return_exceptions=True)

    def cancel_one(self, order, allow_paused=False):
        payload = {'order_id':order['order_id']}
        if not allow_paused:payload['cancel_reason'] = 'reprice'
        return self.launch('cancel', payload, order['symbol'], allow_paused)

    async def market_turn(self, symbol, urgent=False):
        from gui_strategies import grid_reason
        if self.pause.is_set() or self.context.stop.is_set() or not self.can_submit():
            return False
        state = self.states[symbol]
        if not self.market_available(symbol) or time.monotonic()<state['retry_at']:return False
        if state['invalid_refresh'] or (state['key'] is None and not state['reference_wait']):
            self.review(symbol)
        plan = state['plan']
        if plan is None:
            return False
        # Remove only invalid prices. Do not cancel valid depth because a new
        # calculation asks for a slightly different quantity at the same tick.
        while state['invalid_orders']:
            order_id = state['invalid_orders'].popleft()
            invalid = self.active_order(order_id)
            if invalid and order_id not in self.pending_cancels:
                return self.cancel_one(invalid)
        self.risk_cancels.discard(symbol)
        if not plan.count:
            return False
        market = self.s.fix.markets.get(symbol)
        if market is None:
            state.update(key=None, invalid_refresh=True)
            self.publish(symbol, 'reference_unavailable', 'Waiting for market metadata')
            return False
        self.guard_crossing_ranges(symbol)
        quote = None
        if urgent:
            dirty = getattr(self.s, 'dirty_orders', {}).get(symbol, set())
            # Consume before sending: a second fill during the ACK wait can add
            # this order ID again and must remain pending for the next turn.
            while dirty and quote is None:
                order_id = dirty.pop()
                changed = self.s.orders.get(order_id)
                if not changed:continue
                side, price = 'buy' if changed['side']=='1' else 'sell', dec(changed['price'])
                pending_key = symbol, side, price
                if self.pending_quantities.get(pending_key, dec(0)):
                    self.deferred_dirty.setdefault(pending_key, set()).add(order_id)
                candidate = plan.quote_at(side, price)
                if (candidate and self.quantity_at(symbol, side, price) < dec(candidate['quantity'])
                        and not self.crosses_own(symbol, side, price)):
                    quote = candidate
            if dirty:self.s.urgent_markets.add(symbol)
            # A missing signal detail still gets an immediate rescan, not the
            # next full-market cycle. The scan is bounded per scheduler turn.
            self.reset_scan(state)
        if quote is None and not (state['exhausted'] and state['outer_exhausted']):
            for _ in range(256):
                outer = state['use_outer'] and not state['outer_exhausted'] or state['exhausted']
                state['use_outer'] = not state['use_outer']
                stream, done = ('outer_iterator', 'outer_exhausted') if outer else ('iterator', 'exhausted')
                candidate = next(state[stream], None)
                if candidate is None:
                    state[done] = True
                    if state['exhausted'] and state['outer_exhausted']:break
                    continue
                key = candidate['side'], dec(candidate['price'])
                if self.quantity_at(symbol, *key) < dec(candidate['quantity']):
                    quote = candidate
                    break
        if quote is None:
            if state['exhausted'] and state['outer_exhausted'] and state['crossing_frontiers']:
                self.publish(symbol, 'blocked', 'Waiting for opposite account orders to close; blocked native ticks remain queued for retry')
                return False
            if state['exhausted'] and state['outer_exhausted'] and not self.by_market[symbol]:
                self.publish(symbol, 'maintaining' if plan.all_targets_met and plan.full_coverage else 'partial', grid_reason(plan))
            return not (state['exhausted'] and state['outer_exhausted'])
        key = quote['side'], dec(quote['price'])
        if self.crosses_own(symbol, *key):
            # Recheck immediately before launch as well as clipping the scans.
            # The transport repeats this check at actual send for later races.
            self.guard_crossing_ranges(symbol)
            self.reset_scan(state)
            self.publish(symbol, 'blocked', 'Waiting for an opposite account order to close before retrying this native tick')
            return False
        missing = dec(quote['quantity'])-self.quantity_at(symbol, *key)
        quantity = max(ceil(missing, market.lot), ceil(market.min_notional/dec(quote['price']), market.lot), market.lot)
        payload = dict(quote, quantity=fmt(quantity), notional=fmt(quantity*dec(quote['price'])), planned_reference=fmt(state['reference']))
        token, cost = (market.quote_token, dec(payload['notional'])*(1+market.reserve_fee_bps/BPS)) if quote['side']=='buy' else (market.base_token, quantity)
        if self.s.funds.available(token) < cost:
            self.publish(symbol, 'funding_wait', 'Available balance is insufficient for the next tick; waiting for balance reconciliation')
            state.update(retry_at=time.monotonic()+1)
            self.reset_scan(state)
            return False
        self.publish(symbol, 'replenishing' if urgent else 'building', grid_reason(plan))
        return self.launch('order', payload, symbol)

    async def controls(self):
        if self.job.get('mass_cancel_in_progress'):
            await self.drain()
            if self.paused_at is None:self.paused_at=time.monotonic()
            self.job.update(status='mass_cancelling', message='FIX mass cancellation in progress; quoting is paused')
            await self.wait(.5)
            return True
        if not self.pause.is_set():
            if self.paused_at is not None:
                self.paused_at = None
                self.last_review = 0
                for state in self.states.values():state['key']=None
                self.job.update(status='running', message='Resumed; reconciling current OE state')
                self.control_ack.set()
            return False
        if self.paused_at is None:self.paused_at=time.monotonic()
        if self.cancel.is_set():
            self.job.update(status='cancelling', message='Cancelling this script’s orders; quoting is paused')
            # Settle prior submissions before taking the cancellation inventory.
            # Stream the inventory as the local writer takes each batch.
            if any(m['kind']=='order' for m in self.in_flight.values()):
                await self.drain()
            if self.context.stop.is_set():return True
            self.s.require_connected()
            if not all(self.market_available(symbol) for symbol in self.symbols):
                self.job.update(message='Quoting is paused; waiting for outstanding outcomes before cancellation')
                await self.wait(.5)
                return True
            if self.cancel_inventory is None:
                self.cancel_inventory = deque(order['order_id'] for order in self.owned())
            while self.cancel_inventory and self.can_submit():
                order = self.active_order(self.cancel_inventory.popleft())
                if order:self.cancel_one(order, allow_paused=True)
                if not getattr(self.s.fix, 'write_batch', None):
                    await asyncio.sleep(0)
                    if self.context.stop.is_set():return True
            if self.in_flight:
                await self.wait(.5)
                return True
            # One reconciliation verifies completion; it is never per order.
            await self.s.refresh_orders()
            if self.own_count():
                self.cancel_inventory = None
                return True
            self.cancel.clear()
            self.cancel_inventory = None
            for state in self.states.values():state['key']=None
            self.job.update(status='paused', pause_reason='cancelled', message='Paused; all script orders cancelled and reconciled')
        else:
            await self.drain()
            self.job.update(status='paused', message='Paused; all script orders cancelled and reconciled' if self.job.get('pause_reason')=='cancelled' else 'Paused; existing orders remain open and OE reports continue to be tracked')
        self.control_ack.set()
        await self.wait(.5)
        return True

    async def wait(self, timeout):
        tasks = [asyncio.create_task(self.wakeup.wait()), asyncio.create_task(self.context.stop.wait())]
        if not self.writer.ready.is_set():
            tasks.append(asyncio.create_task(self.writer.ready.wait()))
        try:
            await asyncio.wait(tasks, timeout=timeout, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    async def run(self):
        from gui_strategies import update_depth
        try:
            while not self.context.stop.is_set():
                woken = self.wakeup.is_set()
                self.wakeup.clear()
                try:
                    # Pause can safely retain orders during a disconnect; its
                    # acknowledgement must not depend on connection recovery.
                    if await self.controls():continue
                    if getattr(self.s, '_recovering', False):raise ValueError('Waiting for FIX reconnection and reconciliation')
                    self.s.require_connected()
                    if not self.last_review or woken or time.monotonic()-self.last_review >= self.settings['refresh_seconds']:
                        self.review()
                    acted = False
                    while self.can_submit():
                        before = len(self.in_flight)
                        for _ in self.symbols:
                            symbol, urgent = self.choose_market()
                            if await self.market_turn(symbol, urgent):
                                acted = True
                                break
                        # A turn may only advance a long grid scan. Yield to OE
                        # instead of scanning an entire covered grid at once.
                        if len(self.in_flight) == before or not getattr(self.s.fix, 'write_batch', None):
                            break
                    if self.last_telemetry is None or time.monotonic()-self.last_telemetry >= .5:
                        update_depth(self.s, self.job)
                        if not self.pause.is_set():
                            blocked = sum(s['status'] in ('blocked','reference_unavailable','funding_wait','partial') for s in self.states.values())
                            self.job.update(status='waiting' if blocked else 'running',
                                message=f"Every-tick quoting · {self.own_count():,} open / {self.total_desired:,} planned · {len(self.in_flight)} in flight · {blocked} markets with constraints")
                        self.s.save()
                        self.last_telemetry = time.monotonic()
                    if not acted:await self.wait(.5)
                    else:await asyncio.sleep(0)
                except Exception as exc:
                    self.job.update(status='waiting', message='Waiting to recover: '+str(exc))
                    try:self.s.save()
                    except Exception:pass
                    await self.wait(.5)
        finally:
            # No task is cancelled here: run_job's owner cleanup must see every
            # acknowledged submission, and must retain uncertain outcomes.
            await self.drain(raise_errors=False)
            self.control_ack.set()
            self.s.grid_plans.pop(self.job['id'], None)
