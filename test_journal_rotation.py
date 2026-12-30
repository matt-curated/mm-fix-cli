"""The FIX journal continues in a new part once one is full."""
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from fix_runtime import Journal


def values(path):
    with sqlite3.connect(str(path)) as db:
        return [json.loads(row[0])["n"] for row in db.execute("SELECT data FROM events ORDER BY id")]


class JournalRotation(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / "run.sqlite3"

    def part(self, number):
        return self.path.with_name(f"run.part{number}.sqlite3")

    def test_every_record_is_kept_in_order_across_parts(self):
        journal = Journal(self.path, max_bytes=30)
        for n in range(10):
            journal.record("RX", {"n": n})
        journal.close()
        parts = [self.path] + [self.part(i) for i in range(2, journal.part + 1)]
        self.assertGreater(len(parts), 2)
        self.assertEqual([n for part in parts for n in values(part)], list(range(10)))
        self.assertEqual(self.part(2).stat().st_mode & 0o777, 0o600)

    def test_a_small_run_stays_in_one_file(self):
        journal = Journal(self.path)
        journal.record("RX", {"n": 1})
        journal.close()
        self.assertEqual([p.name for p in self.path.parent.iterdir()], ["run.sqlite3"])

    def test_a_part_that_cannot_be_created_loses_no_record(self):
        journal = Journal(self.path, max_bytes=30)
        self.part(2).write_text("already here")
        with self.assertLogs("curated-mm", "WARNING"):
            for n in range(5):
                journal.record("RX", {"n": n})
        for n in range(5, 10):
            journal.record("RX", {"n": n})
        last = journal.part
        journal.close()
        self.assertEqual(self.part(2).read_text(), "already here")
        kept = [self.path] + [self.part(i) for i in range(3, last + 1)]
        self.assertEqual([n for part in kept for n in values(part)], list(range(10)))


if __name__ == "__main__":
    unittest.main()
