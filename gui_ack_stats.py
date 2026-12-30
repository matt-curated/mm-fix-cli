"""Exact per-run OE response statistics from the durable GUI operation journal.

Read only. A reader follows new SQLite rowids plus still-changing requests.
Completed ACK samples are immutable even if later reconciliation changes the
operation's status. Nothing here runs on the FIX send or receive path.
"""
from array import array
from collections import Counter, defaultdict
from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
import math
from pathlib import Path
import sqlite3
from threading import Lock


INTERVALS = (1, 10, 60, 300, 900, 3600)
SCOPES = ('all', 'order', 'cancel', 'mass_cancel')
OUTCOMES = ('accepted', 'rejected', 'unclassified')
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
SECOND = 1_000_000
EMPTY = dict(count=0, mean_ms=None, median_ms=None, p95_ms=None)


def _micros(timestamp):
    if not timestamp or not isinstance(timestamp, str):
        return None
    try:
        instant = datetime.fromisoformat(timestamp.replace('Z', '+00:00'))
        if instant.tzinfo is None:
            instant = instant.replace(tzinfo=timezone.utc)
        return (instant - EPOCH) // timedelta(microseconds=1)
    except ValueError:
        return None


def _iso(micros):
    return (EPOCH + timedelta(microseconds=micros)).isoformat()


def _metrics(count, total, rank):
    # One-based order statistics. Keep microseconds exact until display.
    return dict(count=count, mean_ms=total / (1000 * count),
                median_ms=(rank((count + 1) // 2) + rank((count + 2) // 2)) / 2000,
                p95_ms=rank((95 * count + 99) // 100) / 1000)


def _outcome(row):
    # Reconciliation can subsequently change the local operation phase.
    # Preserve the wire result, including an already-closed cancel reject.
    if row.get('ack_outcome') in OUTCOMES:
        return row['ack_outcome']
    phase = row.get('phase') or row.get('status')
    if phase == 'acknowledged':
        return 'accepted'
    report = row.get('fix_response') or {}
    if (phase in ('rejected', 'already_terminal') or report.get('exec_type') == '8'
            or report.get('mass_cancel_response') == '0'
            or ('exec_type' not in report and report.get('type') in ('3', '9', 'j'))):
        return 'rejected'
    if report.get('exec_type') or report.get('mass_cancel_response'):
        return 'accepted'
    return 'unclassified'


class _View:
    """One selected run, scope and resolution. Only re-sort changed intervals."""

    def __init__(self, start, scope, seconds, outcome):
        self.start, self.scope, self.seconds = start, scope, seconds
        self.outcome = outcome
        self.breakdown = dict.fromkeys(OUTCOMES, 0)
        self.offsets = Counter()
        self.groups = defaultdict(lambda: array('q'))
        self.results = {}
        self.count = self.total = 0
        self.summary = EMPTY
        # Two-level whole/fractional millisecond histogram for exact ranks.
        self.whole = Counter()
        self.fraction = defaultdict(Counter)

    def update(self, streams):
        dirty = set()
        for (kind, outcome), samples in streams.items():
            if self.scope not in ('all', kind):
                continue
            for i in range(self.offsets[kind, outcome], len(samples), 2):
                stamp, latency = samples[i], samples[i + 1]
                if stamp < self.start:
                    continue
                self.breakdown[outcome] += 1
                if self.outcome not in ('all', outcome):
                    continue
                index = (stamp - self.start) // (self.seconds * SECOND)
                self.groups[index].append(latency)
                dirty.add(index)
                self.count += 1
                self.total += latency
                whole, fraction = divmod(latency, 1000)
                self.whole[whole] += 1
                self.fraction[whole][fraction] += 1
            self.offsets[kind, outcome] = len(samples)
        if dirty:
            self.summary = _metrics(self.count, self.total, self._rank)
        for index in dirty:
            values = sorted(self.groups[index])
            self.results[index] = _metrics(len(values), sum(values), lambda n: values[n - 1])

    def _rank(self, n):
        for whole in sorted(self.whole):
            if n > self.whole[whole]:
                n -= self.whole[whole]
                continue
            for part, count in sorted(self.fraction[whole].items()):
                n -= count
                if n <= 0:
                    return whole * 1000 + part

    def buckets(self, end):
        width = self.seconds * SECOND
        size = max(1, (end - self.start + width - 1) // width)
        # Long idle periods need no placeholder rows on the wire. The GUI
        # reconstructs empty spans from the time axis, never drops observations.
        indices = range(size) if size <= 4096 else sorted(self.results)
        for i in indices:
            start = self.start + i * width
            yield dict(start=_iso(start), end=_iso(min(start + width, end)),
                       **self.results.get(i, EMPTY))


class AckHistory:
    """Share a reader across requests. Query from a worker, never the FIX loop."""

    def __init__(self, path):
        self.path = Path(path).resolve()
        self._lock = Lock()
        self._reset()

    def _reset(self):
        self._cursor = 0
        self._pending = {}
        self._runs = defaultdict(lambda: defaultdict(lambda: array('q')))
        self._latest = Counter()
        self._view = self._key = None

    def _connect(self):
        return sqlite3.connect(self.path.as_uri() + '?mode=ro', uri=True)

    @staticmethod
    def _jobs(db):
        for value, in db.execute("SELECT value FROM state_records WHERE collection='jobs' ORDER BY rowid"):
            job = json.loads(value)
            if job.get('settings', {}).get('script', 'depth_maker') == 'depth_maker':
                yield {key: job.get(key) for key in
                       ('id', 'name', 'status', 'created_at', 'started_at', 'stopped_at')}

    def jobs(self):
        with closing(self._connect()) as db:
            return list(self._jobs(db))

    def _sample(self, job_id, kind, row):
        delay = row.get('ack_ms')
        if (not job_id or type(delay) not in (int, float) or
                not math.isfinite(delay) or delay < 0):
            return False
        stamp = _micros(row.get('ack_at') or row.get('finished_at'))
        if stamp is None:
            return False
        stream = self._runs[job_id][kind, _outcome(row)]
        stream.append(stamp)
        stream.append(round(delay * 1000))
        self._latest[job_id] = max(self._latest[job_id], stamp)
        return True

    def _read_row(self, rowid, value):
        op = json.loads(value)
        kind, job_id = op.get('kind'), op.get('job_id')
        running = op.get('status') in ('queued', 'running')
        consumed = self._pending.pop(rowid, 0)
        if kind == 'script_mass_cancel':
            # The parent repeats the last q response. Each completed child is
            # one independent request, even when a later market times out.
            attempts = op.get('mass_cancel', {}).get('attempts', [])
            for attempt in attempts[consumed:]:
                if not self._sample(job_id, 'mass_cancel', attempt) and not attempt.get('finished_at') and running:
                    break
                consumed += 1
        elif kind in ('order', 'cancel') and job_id:
            if self._sample(job_id, kind, op):
                return
        else:
            return
        if running:
            self._pending[rowid] = consumed

    def _sync(self, db):
        high = db.execute('SELECT max(rowid) FROM state_records').fetchone()[0] or 0
        if high < self._cursor:
            self._reset()
        # UPSERT leaves the rowid unchanged. Revisit each outstanding request
        # until the immutable wire timing arrives or it ends without a reply.
        pending = sorted(self._pending)
        for i in range(0, len(pending), 500):
            batch = pending[i:i + 500]
            params = ','.join('?' for _ in batch)
            rows = db.execute(f'SELECT rowid,value FROM state_records WHERE rowid IN ({params})', batch)
            for rowid, value in rows:
                self._read_row(rowid, value)
        # Bounded, sequential reads release the WAL snapshot between blocks.
        while self._cursor < high:
            stop = min(high, self._cursor + 8192)
            rows = db.execute("SELECT rowid,value FROM state_records NOT INDEXED "
                              "WHERE rowid>? AND rowid<=? AND collection='operations' ORDER BY rowid",
                              (self._cursor, stop))
            for rowid, value in rows:
                self._read_row(rowid, value)
                self._cursor = rowid
            self._cursor = stop

    def get(self, job_id, interval='auto', scope='all', *, outcome='all', now=None):
        if (scope not in SCOPES or str(interval) not in ('auto', *map(str, INTERVALS))
                or outcome not in ('all', 'accepted', 'rejected')):
            raise ValueError('Unknown ACK scope, outcome or interval.')
        with self._lock:
            with closing(self._connect()) as db:
                job = next((j for j in self._jobs(db) if j['id'] == job_id), None)
                if not job:
                    raise ValueError('Unknown maker run.')
                start = _micros(job['started_at'] or job['created_at'])
                if start is None:
                    raise ValueError('Missing maker run start time.')
                self._sync(db)
            stamp = _micros(now or datetime.now(timezone.utc).isoformat())
            latest = self._latest.get(job_id)
            # Include the final sample even when it falls exactly on a boundary.
            minimum_end = max(start + 1, latest + 1 if latest is not None else start)
            stopped = _micros(job['stopped_at'])
            if stopped is None and job['status'] in ('interrupted', 'stopped', 'failed'):
                stopped = minimum_end
            end = max(minimum_end, stopped if stopped is not None else stamp)
            if interval == 'auto':
                seconds = next((s for s in INTERVALS if end - start <= 120 * SECOND * s), INTERVALS[-1])
            else:
                seconds = int(interval)
            key = (job_id, start, scope, seconds, outcome)
            if self._key != key:
                self._view = _View(start, scope, seconds, outcome)
                self._key = key
            self._view.update(self._runs[job_id])
            return dict(job_id=job_id, scope=scope, started_at=_iso(start),
                        outcome=outcome, breakdown=self._view.breakdown.copy(),
                        ended_at=None if stopped is None else _iso(end), as_of=_iso(max(stamp, end)),
                        interval_seconds=seconds, summary=self._view.summary,
                        buckets=list(self._view.buckets(end)))
