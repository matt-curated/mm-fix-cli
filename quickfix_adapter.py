"""Adapter to fix-protocol/examples/python, with a stop-on-disconnect policy.

The bundled upstream tree is unmodified. QuickFIX owns framing, dictionary
validation, heartbeats and session sequence numbers. This adapter owns the
strategy's one-connection lifecycle and converts SDK messages to its data model.
"""
import asyncio
import hashlib
import importlib
import logging
import re
import sys
import threading
import time
from dataclasses import replace
from pathlib import Path

from fix_codec import Message
from fix_runtime import MAX_QUEUED_MESSAGES, Halt, timestamp

LOG = logging.getLogger("curated-quickfix")
DEFAULT_SDK = Path(__file__).resolve().parent / "upstream" / "examples" / "python"

# IDs chosen by the request, rather than an existing order's ID. In particular,
# status requests have a fresh OrdStatusReqID and OCO lists have a ListID.
REQUEST_ID_TAGS = {"D": 11, "F": 11, "G": 11, "q": 11, "E": 66,
                   "H": 790, "AF": 584, "V": 262, "x": 320, "1": 112}


def request_identity(request):
    """Stable key shared by SDK requests and their actual QuickFIX OUT frames."""
    kind = getattr(request, "msg_type", None) or request.get(35)
    tag = REQUEST_ID_TAGS.get(kind)
    return kind, request.get(tag) if tag else None


def refresh_transact_time(request):
    """A queued request's transaction time describes its actual submission."""
    if request.get(60) is None:
        return request
    # Unlike Logon signatures, order timestamps need not be unique. Do not use
    # the Logon timestamp sequencer here: it deliberately bounds clock drift.
    now = importlib.import_module("curated_fix.messages").fix_time()
    return replace(request, fields=tuple((tag, now if tag == 60 else value)
                                        for tag, value in request.fields))


def load_sdk(path=None):
    root = Path(path or DEFAULT_SDK).resolve()
    if not (root / "curated_fix" / "session.py").is_file():
        raise Halt("fix_python_path must point to fix-protocol/examples/python")
    existing = sys.modules.get("curated_fix")
    if existing and Path(existing.__file__).resolve().parent.parent != root:
        raise Halt("a different curated_fix package is already imported")
    if str(root) not in sys.path:
        sys.path.insert(0, str(root))
    return root, importlib.import_module("curated_fix.messages"), importlib.import_module("curated_fix.report")


def build_request(kind, fields):
    """Use the repository's validated builders; preserve our intent IDs."""
    from curated_fix import messages as m
    source = Message([(35, kind)] + list(fields))
    get = source.require
    if kind == "D":
        if (get(40), get(59), get(18), get(21009), get(22)) != ("2", "1", "6", "0", "8"):
            raise Halt("only spot post-only GTC quotes are supported")
        request = m.post_only(get(55), get(54), get(38), get(44),
                              cl_ord_id=get(11), market_id=get(48), transact_time=get(60))
    elif kind == "F":
        request = m.cancel(get(41), get(55), get(54), order_id=source.get(37),
                           cl_ord_id=get(11), market_id=get(48))
        request = m.Request(kind, tuple((t, get(60) if t == 60 else v) for t, v in request.fields))
    elif kind == "x":
        if get(559) != "4":
            raise Halt("expected whole-market discovery")
        request = m.asset_list(req_id=get(320))
    elif kind == "AF":
        if get(585) != "7":
            raise Halt("expected whole-account status")
        request = m.mass_status(req_id=get(584))
    elif kind == "V":
        rows = source.groups(146, 55)
        if any(r.get(21009) != "0" or r.get(22) != "8" for r in rows):
            raise Halt("invalid spot subscription instrument")
        types = [v for t, v in fields if t == 269]
        if types != ["0", "1"]:
            raise Halt("expected bid/offer subscription")
        request = m.market_data_request([r[55] for r in rows], depth=int(get(264)), entry_types=types,
            subscription=get(263), md_req_id=get(262), market_ids={r[55]: r[48] for r in rows})
    else:
        raise Halt("unsupported strategy request: " + kind)
    # The SDK leaves MarketType out for spot; explicitly supply it in each Instrument.
    return m.Request(kind, tuple(item for pair in request.fields
        for item in ([pair, (21009, "0")] if pair[0] == 55 else [pair])))


def normalize_message(raw, names):
    """SDK parser + dictionary group boundaries, including QuickFIX's field order.

    QuickFIX serializes body fields numerically, so W.BookSeq and y.SecurityReqID
    can follow their repeating groups. The strategy expects top-level fields
    first. Do not mistake these fields for part of the last entry.
    """
    from curated_fix.report import Message as SDKMessage, MD_ENTRY_TAGS
    sdk = SDKMessage(raw)
    spec = {"W": (268, 269), "X": (268, 279), "y": (146, 55), "N": (73, 11)}.get(sdk.msg_type)
    if spec is None:
        return Message(sdk.pairs)
    count_tag, delimiter = spec
    positions = [i for i, pair in enumerate(sdk.pairs) if pair[0] == count_tag]
    if not positions and sdk.msg_type == "y":
        return Message(sdk.pairs)
    if len(positions) != 1:
        raise Halt("missing/duplicate repeating-group count")
    pos = positions[0]
    count = int(sdk.pairs[pos][1])
    if not 0 <= count <= 10000:
        raise Halt("invalid group size")
    members = MD_ENTRY_TAGS[sdk.msg_type] if sdk.msg_type in ("W", "X") else names.group_fields[count_tag]
    if sdk.msg_type == "N":
        # OrdListStatGrp only, not the union with NewOrderList's much wider
        # NoOrders group. ListOrderStatus (431) follows the group on QuickFIX.
        members = {11, 526, 14, 39, 636, 151, 84, 6, 103, 58, 354, 355}
    if sdk.msg_type == "W":
        # W has one top-level Instrument; X has an Instrument per entry.
        members = members - {55, 21009, 48, 22, 167}
    rows = sdk.groups(count_tag, delimiter, members)
    if len(rows) != count:
        raise Halt("SDK group count mismatch")
    end = pos + 1
    seen = set()
    found = 0
    while end < len(sdk.pairs) and sdk.pairs[end][0] in members:
        tag, value = sdk.pairs[end]
        if tag == delimiter:
            found += 1
            seen = set()
        if not found or tag in seen:
            raise Halt("malformed repeating group")
        seen.add(tag)
        end += 1
    if found != count:
        raise Halt("incomplete repeating group")
    top = [pair for pair in sdk.pairs[:pos] + sdk.pairs[end:] if pair[0] != 10]
    return Message(top + [(count_tag, str(count))] + [pair for row in rows for pair in row.items()])


def create_session_factory(cfg, config_dir, journal_path, *, cancel_on_disconnect=True, observe_admin=False):
    sdk_path = cfg.get("fix_python_path")
    if sdk_path:
        sdk_path = config_dir / sdk_path
    root, _, _ = load_sdk(sdk_path)
    try:
        import quickfix as fix
        from curated_fix import config as native, logon
        from curated_fix.session import FixSession, to_quickfix
    except ImportError as exc:
        raise Halt("QuickFIX is required for connected mode; install requirements.txt") from exc

    pin = cfg["connection"]["certificate_sha256"].replace(":", "").lower()
    if not re.fullmatch("[0-9a-f]{64}", pin):
        raise Halt("invalid certificate fingerprint")
    if cfg.get("fix_config_file"):
        base = native.load(config_dir / cfg["fix_config_file"])
    else:
        connection = cfg["connection"]
        base = native.Config(host=connection["host"], port=int(connection["port"]),
            sender_comp_id=connection["sender_comp_id"], key_file=(config_dir / connection["private_key_file"]).resolve(),
            ca_file=(config_dir / connection["ca_file"]).resolve(), server_name=connection.get("server_name"),
            heartbeat=int(connection.get("heartbeat_seconds", 5)), dictionary=root / "FIX44-desk.xml")
        actual = logon.public_key_hex(logon.load_private_key(base.key_file))
        if actual != connection["api_key"].lower().removeprefix("0x"):
            raise Halt("API public key does not match private key")
    if base.tls != "bridge" or not base.ca_file:
        raise Halt("maker adapter requires tls=bridge with a trusted certificate file")
    if not 5 <= base.heartbeat <= 60:
        raise Halt("heartbeat must be 5..60")
    # One newly reconciled run owns its stores. Do not reuse an example's store.
    state_root = Path(str(Path(journal_path).resolve()) + ".quickfix")
    if state_root.exists():
        raise Halt("QuickFIX run state already exists; use a new journal after reconciliation")
    base = replace(base, reset_seq_num=True, reconnect_interval=3600,
                   store_dir=state_root / "store", log_dir=state_root / "logs")
    kinds = {"OE": native.ORDER_ENTRY, "MD": native.MARKET_DATA, "DC": native.DROP_COPY}

    class MakerSession(FixSession):
        """Adds guarded lifecycle to the unmodified upstream session."""
        def __init__(self, owner, session_cfg):
            self.owner = owner
            self.expected = 1
            self.logon_attempts = 0
            super().__init__(session_cfg, cancel_on_disconnect=owner.role == "OE" and cancel_on_disconnect)

        def say(self, line):
            LOG.info("%s: %s", self.owner.role, line)

        def _settings_text(self, store, host, port):
            bridge = self._bridge
            original_open = bridge._open
            attempted = False

            def open_once():
                nonlocal attempted
                if attempted or self.owner.failed.is_set() or self.owner.closing:
                    self.owner.trip("automatic reconnect blocked; reconcile before restart")
                    return None
                attempted = True
                remote = original_open()
                if remote is None:
                    self.owner.trip(bridge.last_error or "TLS connection failed")
                    return None
                if hashlib.sha256(remote.getpeercert(binary_form=True)).hexdigest() != pin:
                    remote.close()
                    self.owner.trip("TLS certificate pin mismatch")
                    return None
                return remote

            # Upstream starts the bridge before constructing settings, but no
            # QuickFIX initiator is started yet, so no connection can race this.
            bridge._open = open_once
            text = super()._settings_text(store, host, port)
            return text.replace("[SESSION]", "LogoutTimeout=2\n[SESSION]")

        def _sign_logon(self, message):
            self.logon_attempts += 1
            if self.logon_attempts != 1 or self.owner.closing or self.owner.failed.is_set():
                self.owner.trip("second Logon blocked")
                return
            # Distinct header timestamp across OE/MD/DC; upstream signs exactly it.
            message.getHeader().setField(fix.StringField(52, timestamp()))
            super()._sign_logon(message)

        def _on_logout(self):
            self._logged_on.clear()
            if not self.owner.closing:
                self.owner.trip("session disconnected; reconcile before restart")

        def _record(self, direction, raw):
            # Exceptions must never escape a SWIG callback into the C++ engine.
            try:
                observed_ns = time.perf_counter_ns()
                msg = normalize_message(raw, self.names)
                kind = msg.require(35)
                if direction == "OUT":
                    identity = request_identity(msg)
                    if identity[1] is not None and msg.get(34) is not None:
                        # toApp/toAdmin run before the packet is transmitted.
                        # Record here, not after awaiting send(), because a fast
                        # rejection can arrive before that await resumes.
                        with self.owner.sent_lock:
                            self.owner.sent_sequences[identity] = int(msg.get(34))
                            if len(self.owner.sent_sequences) > 10000:
                                del self.owner.sent_sequences[next(iter(self.owner.sent_sequences))]
                    request_id = msg.get(11) if kind in ('D', 'F', 'G', 'q') else None
                    if request_id:
                        self.owner.sent_at_ns[request_id] = observed_ns
                        if len(self.owner.sent_at_ns) > 10000:
                            del self.owner.sent_at_ns[next(iter(self.owner.sent_at_ns))]
                    if kind in ("2", "3", "4"):
                        self.owner.trip("QuickFIX attempted recovery/reject: " + kind)
                    return
                if self.owner.closing:
                    return
                if (msg.require(49), msg.require(56)) != ("CURATED", self.cfg.sender_comp_id):
                    raise Halt("CompID mismatch")
                if int(msg.require(34)) != self.expected:
                    raise Halt("FIX sequence gap")
                if msg.get(43) == "Y" or kind in ("2", "4"):
                    raise Halt("replay/gap-fill requires reconciliation")
                self.expected += 1
                self._note_admin(importlib.import_module("curated_fix.report").Message(raw))
                if kind == "5":
                    raise Halt("server Logout: " + str(msg.get(58)))
                if kind not in ("A", "0", "1") or (observe_admin and kind == "0"):
                    msg.received_at_ns = observed_ns
                    self.owner.publish(msg)
            except Exception as exc:
                self.owner.trip(str(exc))

    class Adapter:
        def __init__(self, role, queue, journal):
            self.role, self.queue, self.journal = role, queue, journal
            self.loop = asyncio.get_running_loop()
            self.failed = threading.Event()
            self.sent_at_ns = {}
            self.sent_sequences = {}
            self.sent_lock = threading.Lock()
            self.send_lock = asyncio.Lock()
            self.closing = False
            self.client = MakerSession(self, base.with_kind(kinds[role]))

        def trip(self, reason):
            if self.closing or self.failed.is_set():
                return
            self.failed.set()
            bridge = self.client._bridge if hasattr(self, "client") else None
            if bridge:
                bridge.stop()  # Permanently closes this session's only network route.
            self.loop.call_soon_threadsafe(self.deliver, "ERROR", self.role + ": " + reason)

        def publish(self, message):
            self.loop.call_soon_threadsafe(self.deliver, self.role, message)

        def deliver(self, role, message):
            if self.closing:
                return
            if role != "ERROR" and self.queue.qsize() > MAX_QUEUED_MESSAGES:
                self.trip("application receive backlog")
                return
            self.queue.put_nowait((role, message))

        async def start(self):
            await asyncio.to_thread(self.client.start)
            if self.failed.is_set():
                raise Halt(self.role + " session failed during startup")
            self.journal.record("QUICKFIX_LOGON", {"role": self.role, "sdk_path": str(root),
                "store": str(base.store_dir), "reset_seq_num": True})

        async def send(self, kind, fields):
            await self.send_request(build_request(kind, fields))

        async def send_request(self, request):
            """Validated SDK requests for the diagnostic CLI; maker builders stay restricted."""
            error, = await self.send_requests([request])
            if error is not None:
                raise error

        async def send_requests(self, requests):
            """Send several with one journal commit, durable before the first
            is sent. Returns per request None, or why it was not sent."""
            # Also protect direct adapter users. QuickFIX continues to own its
            # sequence and admin frames; this lock covers application sends only.
            async with self.send_lock:
                task = asyncio.create_task(self._send_requests(requests))
                try:
                    return await asyncio.shield(task)
                except asyncio.CancelledError:
                    # A cancelled to_thread await does not stop the native send.
                    # Keep the lock until its outcome is known locally.
                    await task
                    raise

        def request_sequence(self, request):
            with self.sent_lock:
                return self.sent_sequences.get(request_identity(request))

        def _checked(self, request):
            if self.closing or self.failed.is_set() or not self.client.logged_on:
                raise Halt("send attempted on inactive QuickFIX session")
            allowed = {"OE": {"D", "E", "F", "G", "H", "AF", "q", "x", "1"},
                       "DC": {"H", "AF", "x", "1"}, "MD": {"V", "1"}}
            if request.msg_type not in allowed[self.role]:
                raise Halt("MsgType (35)=" + request.msg_type + " is not supported on " + self.role)
            request = refresh_transact_time(request)
            # Validate before recording/sending, in addition to QuickFIX's receive validation.
            self.client._dd.validate(to_quickfix(request, self.client._dd, base.sender_comp_id, "CURATED"))
            return request

        async def _send_requests(self, requests):
            errors, ready = [None] * len(requests), []
            for index, request in enumerate(requests):
                try:
                    ready.append((index, self._checked(request)))
                except Exception as exc:
                    errors[index] = exc
            if ready:
                self.journal.record_all([("TX_INTENT", {"session": self.role,
                    "fields": [(35, request.msg_type)] + list(request.fields)}) for _, request in ready])

                def transmit():
                    for index, request in ready:
                        try:
                            self.client.send(request)
                        except Exception as exc:
                            errors[index] = exc

                await asyncio.to_thread(transmit)
            return errors

        async def close(self):
            if self.closing:
                return
            self.closing = True
            await asyncio.to_thread(self.client.stop)

    return lambda role, queue, journal: Adapter(role, queue, journal)
