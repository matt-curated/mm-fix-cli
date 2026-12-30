"""Compact GUI history tests. All data lives in a temporary SQLite journal."""
from itertools import islice
from pathlib import Path
import sqlite3
import tempfile
import unittest

from gui_store import Store, pin_record, resident


TERMINAL = {'2', '4', '8', 'C'}


class CompactHistoryTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.store = Store(Path(temp.name) / 'gui-state.sqlite3')
        self.addCleanup(self.store.close)

    def populate(self):
        ops = {
            'unknown': dict(id='unknown', status='unknown', kind='order'),
            'queued': dict(id='queued', status='queued', kind='order'),
            'running': dict(id='running', status='running', kind='cancel'),
            'mass': dict(id='mass', status='failed', kind='script_mass_cancel',
                         mass_cancel={'requires_reconciliation': True}),
        }
        ops.update({str(i): dict(id=str(i), status='completed', ack_ms=i,
                                 fingerprint='fp' + str(i)) for i in range(500)})
        orders = {'open': dict(status='0'), 'absent': dict(status='1', listed_open=False)}
        orders.update({str(i): dict(status='2', filled='1', oe_revision=i)
                       for i in range(1300)})
        self.store.save_changes({'operations': ops, 'orders': orders,
                                 'ownership': {str(i): 'maker-job' for i in range(1300)}})

    def test_restore_preserves_ids_active_rows_and_tail_without_history_reads(self):
        self.populate()
        seen = {}
        saved = self.store.load_compact(terminal=TERMINAL, on_order=seen.__setitem__)
        ops, orders = saved['operations'], saved['orders']
        self.assertEqual(len(ops), 504)
        self.assertEqual(len(orders), 1302)
        self.assertEqual(len(seen), 1302)
        self.assertIs(seen['open'], orders['open'])
        self.assertIs(seen['absent'], orders['absent'])
        self.assertEqual(len(resident(ops)), 254)
        self.assertEqual(len(resident(orders)), 1002)
        self.assertTrue({'unknown', 'queued', 'running', 'mass'}.issubset(resident(ops)))
        self.assertNotIn('0', resident(orders))
        self.assertNotIn('0', resident(ops))
        statements = []
        self.store._connection.set_trace_callback(statements.append)
        self.assertIn('0', ops)
        self.assertNotIn('fresh', ops)
        self.assertEqual(ops.get('absent'), None)
        self.assertEqual(saved['ownership']['0'], 'maker-job')
        self.assertEqual([ops[k]['ack_ms'] for k in islice(reversed(ops), 250)],
                         list(range(499, 249, -1)))
        self.assertEqual([orders[k]['oe_revision'] for k in islice(reversed(orders), 1000)],
                         list(range(1299, 299, -1)))
        self.assertEqual(statements, [])
        self.assertEqual(ops['0']['fingerprint'], 'fp0')
        self.assertEqual(orders['0']['oe_revision'], 0)
        self.assertEqual(len(statements), 2)
        self.assertTrue(all('collection=' in sql and 'key=' in sql for sql in statements))
        self.assertEqual(list(ops), list(self.store.load()['operations']))
        self.assertEqual(sum(row.get('ack_ms', 0) for row in ops.values()), sum(range(500)))
        self.assertEqual(len(resident(ops)), 254)

    def test_pending_and_inflight_outlive_tail_then_archive_after_commit(self):
        ops = self.store.load_compact(terminal=TERMINAL)['operations']
        op = dict(id='first', kind='order', status='running')
        ops['first'] = op
        self.store.save_changes({'operations': {'first': op}})
        dirty = dict(id='dirty', status='completed', ack_ms=0)
        ops['dirty'] = dirty
        for batch in range(3):
            changes = {}
            for i in range(batch * 300, (batch + 1) * 300):
                changes[str(i)] = ops[str(i)] = dict(id=str(i), status='completed')
            self.store.save_changes({'operations': changes})
        self.assertIs(ops['first'], op)
        self.assertIs(ops['dirty'], dirty)
        self.assertEqual(len(resident(ops)), 252)
        op.update(status='completed', ack_ms=9)
        pin_record(ops, 'first')
        self.store.save_changes({'operations': {'first': op, 'dirty': dirty}})
        self.assertEqual(len(resident(ops)), 250)
        self.assertEqual(ops['first']['ack_ms'], 9)
        self.assertEqual(ops['dirty']['ack_ms'], 0)
        self.assertEqual(list(ops)[:2], ['first', 'dirty'])
        self.assertEqual(len(self.store.load()['operations']), 902)

    def test_cold_mutation_survives_cache_churn_and_failed_commit(self):
        self.populate()
        orders = self.store.load_compact(terminal=TERMINAL)['orders']
        row = orders['0']
        row['oe_revision'] += 1
        pin_record(orders, '0')
        for key in range(1, 250):
            self.assertEqual(orders[str(key)]['oe_revision'], key)
        self.assertIs(orders['0'], row)
        db = self.store._connection
        db.execute("""CREATE TRIGGER fail_write BEFORE UPDATE ON state_records
                      BEGIN SELECT RAISE(ABORT, 'retry'); END""")
        with self.assertRaises(sqlite3.IntegrityError):
            self.store.save_changes({'orders': {'0': orders['0']}})
        self.assertIs(resident(orders)['0'], row)
        self.assertEqual(self.store.load()['orders']['0']['oe_revision'], 0)
        db.execute('DROP TRIGGER fail_write')
        self.store.save_changes({'orders': {'0': orders['0']}})
        self.assertNotIn('0', resident(orders))
        self.assertEqual(orders['0']['oe_revision'], 1)
        self.assertEqual(self.store.load()['orders']['0']['oe_revision'], 1)

    def test_closed_order_and_reconciled_mass_cancel_become_cold(self):
        self.populate()
        saved = self.store.load_compact(terminal=TERMINAL)
        ops, orders = saved['operations'], saved['orders']
        ops['mass']['mass_cancel']['requires_reconciliation'] = False
        pin_record(ops, 'mass')
        orders['open'] = dict(status='4')
        self.store.save_changes({'operations': {'mass': ops['mass']},
                                 'orders': {'open': orders['open']}})
        self.assertNotIn('mass', resident(ops))
        self.assertNotIn('open', resident(orders))
        self.assertFalse(ops['mass']['mass_cancel']['requires_reconciliation'])
        self.assertEqual(orders['open']['status'], '4')
        self.assertEqual(len(orders), 1302)
        self.assertEqual(len(ops), 504)

    def test_plain_mappings_and_default_load_still_work(self):
        rows = {'a': dict(status='running')}
        pin_record(rows, 'a')
        self.assertIs(resident(rows), rows)
        self.store.save_changes({'operations': rows})
        self.assertIs(type(self.store.load()['operations']), dict)


if __name__ == '__main__':
    unittest.main()
