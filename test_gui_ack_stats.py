"""Run-wide and interval statistics from a temporary GUI journal, without FIX."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import tempfile
import unittest

from gui_ack_stats import AckHistory
from gui_store import Store


START = datetime(2026, 1, 2, 23, 59, 57, 123456, tzinfo=timezone.utc)
EMPTY = dict(count=0, mean_ms=None, median_ms=None, p95_ms=None)


def at(seconds):
    return (START + timedelta(seconds=seconds)).isoformat()


def instant(value):
    return datetime.fromisoformat(value.replace('Z', '+00:00'))


def operation(key, seconds, latency, **fields):
    row = dict(id=key, job_id='run', kind='order', status='completed',
               ack_ms=latency, finished_at=at(seconds))
    row.update(fields)
    return row


class AckHistoryTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / 'gui-state.sqlite3'
        self.store = Store(self.path)
        self.addCleanup(self.store.close)
        self.job = dict(id='run', name='Demo', created_at=at(-10), started_at=at(0),
                        settings={'script': 'depth_maker'}, status='running')
        self.save_job()
        self.history = AckHistory(self.path)

    def save_job(self, **fields):
        self.job.update(fields)
        self.store.save_changes({'jobs': {'run': self.job}})

    def save(self, *rows):
        self.store.save_changes({'operations': {row['id']: row for row in rows}})

    def read(self, interval='1', scope='all', now=3.5):
        return self.history.get('run', interval=interval, scope=scope, now=at(now))

    def test_entire_journal_not_activity_tail_or_average_of_buckets(self):
        self.save(*(operation(str(i), 1.1 if i > 295 else 0.1, i)
                    for i in range(300, 0, -1)))
        expected = dict(count=300, mean_ms=150.5, median_ms=150.5, p95_ms=285)
        result = self.read(now=1.5)
        self.assertEqual(result['summary'], expected)
        first, second = result['buckets']
        self.assertEqual([first['count'], second['count']], [295, 5])
        self.assertEqual([first['median_ms'], second['median_ms']], [148, 298])
        self.assertEqual([first['p95_ms'], second['p95_ms']], [281, 300])
        for interval in ('auto', '10', '60', '300', '900', '3600', '1'):
            with self.subTest(interval=interval):
                view = self.read(interval, now=1.5)
                self.assertEqual(view['summary'], expected)
                self.assertEqual(sum(b['count'] for b in view['buckets']), 300)
                if interval != 'auto':
                    self.assertEqual(view['interval_seconds'], int(interval))

    def test_boundaries_gaps_utc_and_ack_time_before_operation_completion(self):
        self.save(operation('later', 3, 42),
                  operation('legacy', 1, 9),
                  operation('early', 2, 0, ack_at=at(0.999999)),
                  operation('start', 0, 4))
        result = self.read()
        self.assertEqual(instant(result['started_at']), START)
        self.assertIsNone(result['ended_at'])
        rows = result['buckets']
        self.assertEqual([row['count'] for row in rows], [2, 1, 0, 1])
        self.assertEqual([row['mean_ms'] for row in rows], [2, 9, None, 42])
        self.assertEqual({k: rows[2][k] for k in EMPTY}, EMPTY)
        for i, row in enumerate(rows):
            self.assertEqual(instant(row['start']), instant(at(i)))
            self.assertEqual(instant(row['end']), instant(at(min(i + 1, 3.5))))

    def test_median_keeps_half_microseconds_and_repeated_values(self):
        self.save(*(operation(str(i), .2, delay)
                    for i, delay in enumerate([10.001, 10.002, 10.002, 10.001])))
        result = self.read()
        expected = dict(count=4, mean_ms=10.0015, median_ms=10.0015, p95_ms=10.002)
        self.assertEqual(result['summary'], expected)
        self.assertEqual({k: result['buckets'][0][k] for k in EMPTY}, expected)

    def test_timed_rejections_and_each_mass_cancel_attempt_once(self):
        attempts = [dict(status='acknowledged', ack_ms=20, finished_at=at(1.2)),
                    dict(status='rejected', ack_ms=30, finished_at=at(2.2)),
                    dict(status='unknown', ack_ms=None, finished_at=at(3))]
        self.save(operation('accepted', .1, 4),
                  operation('rejected', .2, 6, phase='rejected', status='failed'),
                  operation('cancel', .3, 10, kind='cancel'),
                  operation('mass', 3, 30, kind='script_mass_cancel', status='failed',
                            mass_cancel={'attempts': attempts}),
                  operation('timeout', .1, None, status='unknown', request_ms=999),
                  operation('reconciled', .2, None, phase='reconciled', request_ms=999),
                  operation('manual', .1, 999, job_id=None),
                  operation('other', .1, 999, job_id='another'),
                  operation('refresh', .1, 999, kind='refresh'))
        for scope, count, mean, median, p95 in (
                ('all', 5, 14, 10, 30), ('order', 2, 5, 5, 6),
                ('cancel', 1, 10, 10, 10), ('mass_cancel', 2, 25, 25, 30),
                ('all', 5, 14, 10, 30)):
            with self.subTest(scope=scope):
                view = self.read(scope=scope)
                self.assertEqual(view['scope'], scope)
                self.assertEqual(view['summary'], dict(count=count, mean_ms=mean,
                                                       median_ms=median, p95_ms=p95))
        self.assertEqual([b['count'] for b in self.read()['buckets']], [3, 1, 1, 0])

    def test_inflight_upserts_late_arrivals_and_polling_do_not_lose_or_repeat_acks(self):
        self.save(operation('pending', 0, None, status='queued', finished_at=None))
        self.assertEqual(self.read()['summary'], EMPTY)
        self.save(operation('pending', 0, None, status='running', finished_at=None),
                  operation('newer', 2.3, 18))
        self.assertEqual(self.read()['summary']['count'], 1)
        self.save(operation('pending', 3, 8, ack_at=at(.2), phase='acknowledged', ack_outcome='accepted'))
        expected = self.read()
        self.assertEqual([b['count'] for b in expected['buckets']], [1, 0, 1, 0])
        self.assertEqual(expected['summary']['mean_ms'], 13)
        self.save(operation('pending', 3, 8, ack_at=at(.2), phase='reconciled', ack_outcome='accepted'))
        self.assertEqual(self.read(), expected)
        self.history = AckHistory(self.path)
        self.assertEqual(self.read(), expected)

    def test_mass_cancel_gets_job_id_and_multiple_attempts_after_enqueue(self):
        mass = operation('mass', 0, None, kind='script_mass_cancel',
                         job_id=None, status='queued', finished_at=None)
        self.save(mass)
        self.assertEqual(self.read()['summary'], EMPTY)
        attempts = [dict(status='acknowledged', ack_ms=9, finished_at=at(.2))]
        mass.update(job_id='run', status='running', mass_cancel={'attempts': attempts}, ack_ms=9)
        self.save(mass)
        self.read()
        attempts.append(dict(status='acknowledged', ack_ms=21, finished_at=at(1.1)))
        mass.update(status='completed', ack_ms=21, finished_at=at(2.4))
        self.save(mass)
        result = self.read(scope='mass_cancel')
        self.assertEqual(result['summary'], dict(count=2, mean_ms=15, median_ms=15, p95_ms=21))
        self.assertEqual([b['count'] for b in result['buckets']], [1, 1, 0, 0])

    def test_long_fixed_interval_series_preserves_both_ends(self):
        self.save(operation('first', .5, 1), operation('last', 86400.5, 3))
        result = self.read(now=86400.9)
        self.assertEqual(result['interval_seconds'], 1)
        occupied = [row for row in result['buckets'] if row['count']]
        self.assertEqual([instant(row['start']) for row in occupied], [START, instant(at(86400))])
        self.assertEqual([row['mean_ms'] for row in occupied], [1, 3])
        self.assertEqual(result['summary']['count'], 2)

    def test_pause_resume_stop_and_reader_restart_preserve_the_run(self):
        self.save(operation('early', .2, 5))
        self.save_job(status='paused')
        self.assertEqual(self.read()['summary']['count'], 1)
        self.save_job(status='running')
        self.save(operation('late', 4, 15))
        self.assertEqual(self.read(now=4.5)['summary']['count'], 2)
        self.save_job(status='stopped', stopped_at=at(4.8))
        self.history = AckHistory(self.path)
        archived = self.read(now=10000)
        self.assertEqual(instant(archived['ended_at']), instant(at(4.8)))
        self.assertEqual([b['count'] for b in archived['buckets']], [1, 0, 0, 0, 1])
        self.assertEqual(archived['summary'], dict(count=2, mean_ms=10, median_ms=10, p95_ms=15))

    def test_empty_run_and_minimal_job_list(self):
        self.save_job(status='starting', started_at=None, depth={'market': {}}, message='starting')
        result = self.read()
        self.assertEqual(instant(result['started_at']), instant(at(-10)))
        self.assertEqual(result['summary'], EMPTY)
        jobs = self.history.jobs()
        self.assertEqual([j['id'] for j in jobs], ['run'])
        self.assertTrue({'depth', 'settings', 'message'}.isdisjoint(jobs[0]))

    def test_filter_by_wire_outcome_independently_of_request_type_and_reconciliation(self):
        self.save(operation('ok', .1, 8, phase='acknowledged'),
                  operation('rej', .2, 22, phase='rejected'),
                  operation('closed', .3, 30, kind='cancel', phase='already_terminal'),
                  operation('legacy', .4, 20),
                  operation('late', .5, 6, phase='reconciled', ack_outcome='accepted'))
        self.assertEqual(self.read()['breakdown'], dict(accepted=2, rejected=2, unclassified=1))
        ok = self.history.get('run', '1', outcome='accepted', now=at(3))
        self.assertEqual(ok['summary'], dict(count=2, mean_ms=7, median_ms=7, p95_ms=8))
        bad = self.history.get('run', '1', 'order', outcome='rejected', now=at(3))
        self.assertEqual(bad['summary']['mean_ms'], 22)
        self.assertEqual(bad['breakdown'], dict(accepted=2, rejected=1, unclassified=1))
        with self.assertRaises(ValueError):
            self.history.get('run', outcome='other')

    def test_unknown_run_interval_or_scope(self):
        for args in [('missing', '1', 'all'), ('run', '0', 'all'),
                     ('run', '-1', 'all'), ('run', 'auto', 'unknown')]:
            with self.subTest(args=args), self.assertRaises(ValueError):
                self.history.get(args[0], interval=args[1], scope=args[2], now=at(3))
