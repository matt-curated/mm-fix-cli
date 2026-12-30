"""Shared FIX v0.18 transport, strict book and durable audit helpers.
Extracted from the previously tested single-market implementation.
"""
import argparse
import asyncio
import base64
import contextlib
import hashlib
import json
import logging
import os
import re
import signal
import sqlite3
import ssl
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR, getcontext
from pathlib import Path
from fix_codec import Codec, Message, ProtocolError

getcontext().prec = 60
LOG = logging.getLogger("curated-mm")
ZERO = Decimal("0")
BPS = Decimal("10000")
# One AF answer is a report per open order: 200 live orders per market on 50
# markets is 10,000, on top of the live reports.
MAX_QUEUED_MESSAGES = 65536
MAX_STREAM_LINE = 16384
_last_stamp_ms = 0


class Halt(RuntimeError):
    pass

def dec(value):
    result = Decimal(str(value))
    if not result.is_finite():
        raise Halt("non-finite decimal")
    return result

def fmt(value):
    return format(value, "f")

def floor(value, step):
    return (value / step).to_integral_value(rounding=ROUND_FLOOR) * step

def ceil(value, step):
    return (value / step).to_integral_value(rounding=ROUND_CEILING) * step

def uid():
    return str(uuid.uuid4())

def timestamp():
    """Unique millisecond Logon payloads across OE/MD/DC in this process."""
    global _last_stamp_ms
    now = time.time_ns() // 1000000
    result = max(now, _last_stamp_ms + 1)
    if result - now > 500:
        raise Halt("clock moved backwards or excessive timestamp rate")
    _last_stamp_ms = result
    dt = datetime.fromtimestamp(result / 1000, timezone.utc)
    return dt.strftime("%Y%m%d-%H:%M:%S.") + "%03d" % (result % 1000)

class Journal:
    """Exclusive new audit file. Reopening a previous run is deliberately refused.

    A run that records more than ``max_bytes`` continues in ``<name>.part2.sqlite3``,
    ``<name>.part3.sqlite3`` and so on, so that finished parts can be archived or removed
    while it goes on. Nothing is deleted here.
    """
    MAX_BYTES = 512 * 1024 * 1024

    def __init__(self, path, max_bytes=MAX_BYTES):
        self.first = self.path = Path(path)
        self.max_bytes = max_bytes
        self.part, self.written, self.limit = 1, 0, max_bytes
        self.first.parent.mkdir(parents=True, exist_ok=True)
        self.db = self._create(self.first)

    @staticmethod
    def _create(path):
        fd = os.open(str(path), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        os.close(fd)
        db = sqlite3.connect(str(path))
        try:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("PRAGMA synchronous=FULL")
            db.execute("CREATE TABLE events (id INTEGER PRIMARY KEY, utc TEXT, kind TEXT, data TEXT)")
            db.commit()
        except BaseException:
            db.close()
            raise
        return db

    def _next_part(self):
        """Open the next part before closing this one, so a failure loses no record."""
        self.part += 1
        path = self.first.with_name(f"{self.first.stem}.part{self.part}{self.first.suffix}")
        try:
            db = self._create(path)
        except (OSError, sqlite3.Error) as exc:
            LOG.warning("journal stays in %s: cannot start %s: %s", self.path.name, path.name, exc)
            self.limit = self.written + self.max_bytes
            return
        previous, self.db, self.path = self.db, db, path
        self.written, self.limit = 0, self.max_bytes
        previous.close()

    def record(self, kind, data):
        self.record_all([(kind, data)])

    def record_all(self, rows):
        """Several events in one commit, durable when this returns."""
        texts = [(datetime.now(timezone.utc).isoformat(), kind, json.dumps(data, default=str))
                 for kind, data in rows]
        if self.written >= self.limit:
            self._next_part()
        self.db.executemany("INSERT INTO events(utc,kind,data) VALUES(?,?,?)", texts)
        self.db.commit()
        self.written += sum(len(text) for _, _, text in texts)

    def close(self):
        self.db.close()

class Book:
    def __init__(self, p):
        self.p = p
        self.bids, self.asks = {}, {}
        self.seq = None
        self.updated = 0.0

    def apply(self, msg, now):
        kind = msg.require(35)
        if kind == "W":
            if msg.require(48) != self.p.market_id or msg.require(21009) != "0" or msg.require(22) != "8":
                raise Halt("snapshot market identity mismatch")
            seq = int(msg.require(21032))
            if self.seq is not None and seq < self.seq:
                raise Halt("snapshot BookSeq moved backwards")
            bids, asks = {}, {}
            for row in msg.groups(268, 269):
                side = row[269]
                if side not in ("0", "1"):
                    raise Halt("unrequested market data type")
                price, size = dec(row[270]), dec(row[271])
                target = bids if side == "0" else asks
                if price <= 0 or size <= 0 or price in target or price % self.p.tick:
                    raise Halt("invalid/duplicate book level")
                target[price] = size
        elif kind == "X":
            if self.seq is None:
                raise Halt("incremental before snapshot")
            rows = msg.groups(268, 279)
            if not rows:
                raise Halt("empty incremental")
            seqs = {int(row[21032]) for row in rows}
            if len(seqs) != 1:
                raise Halt("inconsistent BookSeq inside X")
            seq = seqs.pop()
            # Filtered top-N updates legitimately skip matching-engine sequences.
            if seq <= self.seq:
                raise Halt("duplicate/backwards incremental BookSeq")
            bids, asks = dict(self.bids), dict(self.asks)
            for row in rows:
                if row[48] != self.p.market_id or row[21009] != "0" or row[22] != "8":
                    raise Halt("incremental market identity mismatch")
                if row[269] not in ("0", "1"):
                    raise Halt("unrequested market data type")
                target = bids if row[269] == "0" else asks
                price = dec(row[270])
                action = row[279]
                if price <= 0 or price % self.p.tick:
                    raise Halt("invalid incremental price")
                if action == "2":
                    if price not in target:
                        raise Halt("delete of absent level")
                    del target[price]
                elif action in ("0", "1"):
                    if (action == "0") == (price in target):
                        raise Halt("New/Change inconsistent with local book")
                    size = dec(row[271])
                    if size <= 0:
                        raise Halt("non-positive book size")
                    target[price] = size
                else:
                    raise Halt("unknown MDUpdateAction")
        else:
            raise Halt("not a book message")
        if bids and asks and max(bids) >= min(asks):
            raise Halt("crossed/locked book")
        self.bids, self.asks, self.seq, self.updated = bids, asks, seq, now

    def bbo(self):
        if not self.bids or not self.asks:
            return None
        return max(self.bids), min(self.asks)

class Session:
    def __init__(self, role, cfg, private_key, queue, journal):
        self.role, self.cfg, self.key, self.queue, self.journal = role, cfg, private_key, queue, journal
        self.seq, self.expected = 1, 1
        self.writer = None
        self.tasks = []
        self.lock = asyncio.Lock()
        self.last_rx = self.last_tx = time.monotonic()
        self.test = None
        self.closed = False

    async def start(self):
        context = ssl.create_default_context(cafile=self.cfg["ca_file"])
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        reader, self.writer = await asyncio.wait_for(asyncio.open_connection(
            self.cfg["host"], int(self.cfg["port"]), ssl=context,
            server_hostname=self.cfg["host"], limit=MAX_STREAM_LINE), 10)
        cert = self.writer.get_extra_info("ssl_object").getpeercert(binary_form=True)
        expected_pin = self.cfg["certificate_sha256"].replace(":", "").lower()
        if hashlib.sha256(cert).hexdigest() != expected_pin:
            raise Halt("TLS certificate pin mismatch")
        stamp = timestamp()
        payload = "\x01".join(["A", self.cfg["sender_comp_id"], "CURATED", "1", stamp]).encode("ascii")
        signature = base64.b64encode(self.key.sign(payload)).decode("ascii")
        body = [(98, "0"), (108, str(self.cfg.get("heartbeat_seconds", 5))), (141, "Y"),
                (553, self.cfg["api_key"]), (95, "88"), (96, signature)]
        if self.role == "OE":
            body.append((21000, "Y"))
        await self.send("A", body, stamp)
        logon = await asyncio.wait_for(Codec.read(reader), 10)
        self.validate(logon)
        if logon.require(35) != "A":
            raise Halt("Logon failed: " + str(logon.get(58)))
        if int(logon.require(108)) != int(self.cfg.get("heartbeat_seconds", 5)):
            raise Halt("unsupported heartbeat renegotiation")
        self.last_rx = time.monotonic()
        self.tasks = [asyncio.create_task(self.read_loop(reader)), asyncio.create_task(self.heartbeat())]
        LOG.info("%s logged on", self.role)

    def validate(self, msg):
        if msg.require(49) != "CURATED" or msg.require(56) != self.cfg["sender_comp_id"]:
            raise Halt("CompID mismatch")
        n = int(msg.require(34))
        if n != self.expected:
            raise Halt("%s FIX sequence gap: expected %s got %s" % (self.role, self.expected, n))
        # No replay support in this reference client. Never silently GapFill fills.
        if msg.get(43) == "Y" or msg.require(35) in ("2", "4"):
            raise Halt("resend/gap-fill requires explicit reconciliation")
        sent = datetime.strptime(msg.require(52), "%Y%m%d-%H:%M:%S.%f").replace(tzinfo=timezone.utc)
        if abs((datetime.now(timezone.utc) - sent).total_seconds()) > 120:
            raise Halt("peer SendingTime outside 120 seconds")
        self.expected += 1

    async def send(self, kind, body, stamp=None):
        async with self.lock:
            if self.closed or self.writer is None:
                raise Halt("send on closed session")
            fields = [(35, kind), (49, self.cfg["sender_comp_id"]), (56, "CURATED"),
                      (57, self.role), (34, str(self.seq)), (52, stamp or timestamp())] + body
            wire = Codec.encode(fields)
            safe = [(t, "<redacted>" if t in (553, 95, 96) else v) for t, v in fields]
            self.journal.record("TX_INTENT", {"session": self.role, "fields": safe})
            self.seq += 1  # Store intent before socket write; failures are UNKNOWN.
            self.writer.write(wire)
            await asyncio.wait_for(self.writer.drain(), 2)
            self.last_tx = time.monotonic()

    async def read_loop(self, reader):
        try:
            while True:
                msg = await Codec.read(reader)
                self.validate(msg)
                self.last_rx = time.monotonic()
                kind = msg.require(35)
                if kind == "1":
                    await self.send("0", [(112, msg.require(112))])
                elif kind == "0":
                    if self.test and msg.get(112) == self.test[0]:
                        self.test = None
                elif kind == "5":
                    raise Halt("server Logout: " + str(msg.get(58)))
                else:
                    if self.queue.qsize() > MAX_QUEUED_MESSAGES:
                        raise Halt("application receive backlog")
                    self.queue.put_nowait((self.role, msg))
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if not self.closed:
                self.queue.put_nowait(("ERROR", "%s: %s" % (self.role, exc)))

    async def heartbeat(self):
        interval = int(self.cfg.get("heartbeat_seconds", 5))
        try:
            while True:
                await asyncio.sleep(0.2)
                now = time.monotonic()
                if self.test and now - self.test[1] >= interval:
                    raise Halt("TestRequest timeout")
                if now - self.last_rx >= interval and self.test is None:
                    test_id = uid()
                    self.test = (test_id, now)
                    await self.send("1", [(112, test_id)])
                elif now - self.last_tx >= interval:
                    await self.send("0", [])
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if not self.closed:
                self.queue.put_nowait(("ERROR", "%s: %s" % (self.role, exc)))

    async def close(self):
        if self.closed:
            return
        if self.writer is not None:
            with contextlib.suppress(Exception):
                await self.send("5", [])
        self.closed = True
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        if self.writer is not None:
            self.writer.close()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(self.writer.wait_closed(), 2)
