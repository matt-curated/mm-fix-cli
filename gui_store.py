"""Incremental, durable GUI state. Callers explicitly supply changed root keys.

No values are wrapped or replaced: references held by an in-flight operation
remain ordinary dictionaries. A nested mutation must be saved under its root
key. Each save is atomic across collections and the optional bounded log list.
"""
import json
import os
from collections import OrderedDict
from collections.abc import Mapping, MutableMapping
from pathlib import Path
import sqlite3


COLLECTIONS = ('operations', 'jobs', 'profiles', 'ownership', 'orders')
_UPSERT = ('INSERT INTO state_records(collection, key, value) VALUES (?, ?, ?) '
           'ON CONFLICT(collection, key) DO UPDATE SET value=excluded.value')


def _encode(value):
    # Preserve the former JSON journal's Decimal/path serialization behavior.
    return json.dumps(value, ensure_ascii=False, separators=(',', ':'), default=str)


class _Records(MutableMapping):
    """Ordered ID index with a bounded tail and all live/dirty records in RAM.

    A completed operation can include kilobytes of nested FIX reports. Keep
    the IDs for cheap duplicate detection, but fetch an old payload by primary
    key only when explicitly requested. The caller still owns dirty tracking.
    """

    def __init__(self, db, name, tail, keep):
        self.db, self.name, self.tail, self.keep = db, name, tail, keep
        self.keys_in_order = {}
        self.rows = {}
        self.recent = OrderedDict()
        self.pending = set()
        self.reads = OrderedDict()

    def __len__(self):
        return len(self.keys_in_order)

    def __iter__(self):
        return iter(self.keys_in_order)

    def __reversed__(self):
        return reversed(self.keys_in_order)

    def __contains__(self, key):
        return key in self.keys_in_order

    def __getitem__(self, key):
        if key in self.rows:
            return self.rows[key]
        if key not in self.keys_in_order:
            raise KeyError(key)
        if key not in self.reads:
            row = self.db.execute('SELECT value FROM state_records WHERE collection=? AND key=?',
                                  (self.name, key)).fetchone()
            if row is None:
                raise KeyError(key)
            self.reads[key] = json.loads(row[0])
            if len(self.reads) > 64:
                self.reads.popitem(last=False)
        else:
            self.reads.move_to_end(key)
        return self.reads[key]

    def _put(self, key, value):
        if key not in self.keys_in_order:
            self.keys_in_order[key] = None
            self.recent[key] = None
            if len(self.recent) > self.tail:
                oldest, _ = self.recent.popitem(last=False)
                self._release(oldest)
        self.reads.pop(key, None)
        self.rows[key] = value

    def __setitem__(self, key, value):
        self.pending.add(key)
        self._put(key, value)

    def __delitem__(self, key):
        del self.keys_in_order[key]
        self.recent.pop(key, None)
        self.rows.pop(key, None)
        self.reads.pop(key, None)
        self.pending.discard(key)

    def _release(self, key):
        if key not in self.recent and key not in self.pending and not self.keep(self.rows[key]):
            del self.rows[key]

    def committed(self, key, value):
        self._put(key, value)
        self.pending.discard(key)
        self._release(key)


def resident(records):
    """All live rows, unsaved changes and recent history, without disk I/O."""
    return records.rows if isinstance(records, _Records) else records


def pin_record(records, key):
    """Call on mark_dirty after an in-place edit, before the next await."""
    if isinstance(records, _Records):
        if key not in records.rows:
            records.rows[key] = records[key]
            records.reads.pop(key, None)
        records.pending.add(key)


class Store:
    """SQLite WAL store; intended for one event-loop thread per instance."""

    def __init__(self, path, legacy_json_path=None):
        self.path = Path(path)
        self._compact = {}
        self.legacy_json_path = Path(legacy_json_path) if legacy_json_path else None
        self.legacy_backup_path = (self.legacy_json_path.with_name(
            self.legacy_json_path.name + '.migrated.bak') if self.legacy_json_path else None)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(self.path, os.O_CREAT | os.O_RDWR, 0o600)
        os.close(fd)
        self._connection = sqlite3.connect(self.path, isolation_level=None)
        try:
            self._connection.execute('PRAGMA journal_mode=WAL')
            self._connection.execute('PRAGMA synchronous=FULL')
            self._initialize()
        except BaseException:
            self._connection.close()
            self._connection = None
            raise

    def _initialize(self):
        db = self._connection
        db.execute('BEGIN IMMEDIATE')
        try:
            db.execute('CREATE TABLE IF NOT EXISTS state_records '
                       '(collection TEXT NOT NULL, key TEXT NOT NULL, value TEXT NOT NULL, '
                       'PRIMARY KEY(collection, key))')
            db.execute('CREATE TABLE IF NOT EXISTS state_meta '
                       '(key TEXT PRIMARY KEY, value TEXT NOT NULL) WITHOUT ROWID')
            version = db.execute("SELECT value FROM state_meta WHERE key='schema_version'").fetchone()
            if version:
                if version[0] != '1':
                    raise ValueError('Unsupported GUI state database schema: ' + version[0])
            else:
                # The committed marker is authoritative even if every row is
                # later deleted. Never restore a stale JSON snapshot on reopen.
                legacy = self.legacy_json_path
                if legacy and legacy.exists():
                    raw = legacy.read_bytes()
                    saved = json.loads(raw)
                    if not isinstance(saved, dict):
                        raise ValueError('Legacy GUI state must be a JSON object')
                    rows, _ = self._prepare(saved, None, legacy=True)
                    logs = saved.get('logs', [])
                    if not isinstance(logs, list):
                        raise ValueError('Legacy GUI logs must be a list')
                    encoded_logs = _encode(logs)
                    self._retain_legacy_backup(raw)
                    db.executemany(_UPSERT, rows)
                    db.execute('INSERT INTO state_meta(key, value) VALUES (?, ?)', ('logs', encoded_logs))
                    db.execute('INSERT INTO state_meta(key, value) VALUES (?, ?)', ('legacy_imported', str(legacy)))
                db.execute("INSERT INTO state_meta(key, value) VALUES ('schema_version', '1')")
            db.execute('COMMIT')
        except BaseException:
            if db.in_transaction:
                db.execute('ROLLBACK')
            raise

    def _retain_legacy_backup(self, raw):
        """Keep the original JSON and an exclusive, never-overwritten copy."""
        try:
            fd = os.open(self.legacy_backup_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        except FileExistsError:
            return
        try:
            with os.fdopen(fd, 'wb') as handle:
                handle.write(raw)
                handle.flush()
                os.fsync(handle.fileno())
        except BaseException:
            self.legacy_backup_path.unlink(missing_ok=True)
            raise

    @staticmethod
    def _prepare(changes, deleted, *, legacy=False):
        if not isinstance(changes, Mapping):
            raise TypeError('State changes must map collection names to changed keys')
        if not legacy and any(name not in COLLECTIONS for name in changes):
            raise ValueError('Unknown GUI state collection')
        rows = []
        for name in COLLECTIONS:
            entries = changes.get(name, {})
            if not isinstance(entries, Mapping):
                raise TypeError(name + ' changes must be a mapping')
            for key, value in entries.items():
                if not isinstance(key, str):
                    raise TypeError('GUI state keys must be strings')
                rows.append((name, key, _encode(value)))
        removals = []
        if deleted is not None:
            if not isinstance(deleted, Mapping) or any(name not in COLLECTIONS for name in deleted):
                raise ValueError('Deleted keys must map known GUI collections to keys')
            for name, keys in deleted.items():
                if isinstance(keys, (str, bytes)):
                    raise TypeError('Deleted keys must be an iterable of keys, not one string')
                for key in keys:
                    if not isinstance(key, str):
                        raise TypeError('GUI state keys must be strings')
                    removals.append((name, key))
        return rows, removals

    def load(self):
        """Read a consistent startup snapshot as ordinary dictionaries/lists."""
        return self._read({}, None)

    def load_compact(self, *, terminal, on_order=None):
        """Stream once at login. on_order sees even archived rows for fill totals.

        All nonterminal orders remain addressable in RAM, including those not
        listed on the latest status response. Unresolved mass cancels can have
        a failed operation status and still require reconciliation.
        """
        db = self._connection
        compact = {
            'operations': _Records(db, 'operations', 250, lambda op:
                op.get('status') in ('queued', 'running', 'unknown')
                or op.get('mass_cancel', {}).get('requires_reconciliation')),
            'orders': _Records(db, 'orders', 1000, lambda row: row.get('status') not in terminal),
        }
        saved = self._read(compact, on_order)
        self._compact = compact
        return saved

    def _read(self, compact, on_order):
        db = self._connection
        saved = {name: {} for name in COLLECTIONS}
        saved.update(compact)
        owners = {}
        saved['logs'] = []
        db.execute('BEGIN')
        try:
            for name, key, value in db.execute('SELECT collection, key, value FROM state_records ORDER BY rowid'):
                if name not in COLLECTIONS:
                    raise ValueError('Unknown collection in GUI state database: ' + name)
                row = json.loads(value)
                # Mass status checks consult this for every open order.
                # Share typically identical job IDs without a disk lookup.
                if compact and name == 'ownership' and isinstance(row, str):
                    row = owners.setdefault(row, row)
                if name in compact:
                    compact[name].committed(key, row)
                else:
                    saved[name][key] = row
                if name == 'orders' and on_order is not None:
                    on_order(key, row)
            row = db.execute("SELECT value FROM state_meta WHERE key='logs'").fetchone()
            if row:
                saved['logs'] = json.loads(row[0])
            db.execute('COMMIT')
        except BaseException:
            if db.in_transaction:
                db.execute('ROLLBACK')
            raise
        return saved

    def save_changes(self, changes, deleted=None, *, logs=None):
        """Upsert only supplied keys. Delete first; a supplied value wins.

        Serialize only the supplied values before beginning the transaction.
        Keep caller dirty keys until this method returns successfully. Values
        may contain nested ordinary dicts/lists and are never mutated here.
        """
        rows, removals = self._prepare(changes, deleted)
        encoded_logs = _encode(list(logs)) if logs is not None else None
        if not rows and not removals and encoded_logs is None:
            return
        db = self._connection
        db.execute('BEGIN IMMEDIATE')
        try:
            db.executemany('DELETE FROM state_records WHERE collection=? AND key=?', removals)
            db.executemany(_UPSERT, rows)
            if encoded_logs is not None:
                db.execute('INSERT INTO state_meta(key, value) VALUES (?, ?) '
                           'ON CONFLICT(key) DO UPDATE SET value=excluded.value', ('logs', encoded_logs))
            db.execute('COMMIT')
        except BaseException:
            if db.in_transaction:
                db.execute('ROLLBACK')
            raise
        # Only a successful commit allows dirty records to leave memory.
        if self._compact:
            for name, key in removals:
                if name in self._compact and key in self._compact[name]:
                    del self._compact[name][key]
            for name, records in self._compact.items():
                for key, value in changes.get(name, {}).items():
                    records.committed(key, value)

    def save_logs(self, logs):
        self.save_changes({}, logs=logs)

    def close(self):
        if self._connection is not None:
            self._connection.close()
            self._connection = None
