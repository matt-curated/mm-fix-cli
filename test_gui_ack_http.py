"""Loopback HTTP checks for the terminal and its optional read-only viewer."""
from pathlib import Path
import socket
import tempfile
from types import SimpleNamespace
import unittest

from aiohttp import ClientSession, CookieJar
from aiohttp.test_utils import TestServer

from gui import application
from gui_login import LoginHost
from gui_store import Store


class AckHttpTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.host = LoginHost(Path(directory.name), start_background=False)
        store = Store(self.host.state_dir / 'gui-state.sqlite3')
        self.addCleanup(store.close)
        start = '2026-01-02T10:00:00+00:00'
        end = '2026-01-02T10:00:02+00:00'
        store.save_changes({
            'jobs': {'a': dict(id='a', name='Demo', status='stopped', started_at=start,
                               stopped_at=end, settings={'script': 'depth_maker'}),
                     'b': dict(id='b', name='Market monitor', settings={'script': 'market_monitor'})},
            'operations': {'o': dict(id='o', kind='order', status='completed', ack_ms=2,
                                     phase='acknowledged', job_id='a', ack_at=start,
                                     payload={'symbol': 'private-symbol'})}})
        self.client = ClientSession(cookie_jar=CookieJar(unsafe=True))
        self.addAsyncCleanup(self.client.close)

    async def start(self, viewer):
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', 0))
            port = sock.getsockname()[1]
        app = application(self.host, port, analytics_only=viewer)
        server = TestServer(app, port=port)
        await server.start_server()
        self.addAsyncCleanup(server.close)
        url = f'http://127.0.0.1:{port}'
        stats = url + '/api/ack-stats?job_id=a&scope=order&interval=1&outcome=accepted'
        self.assertEqual((await self.client.get(stats)).status, 403)
        async with self.client.get(url + '/') as response:
            self.assertEqual(response.status, 200)
            self.assertIn('ack-panel', await response.text())
        for headers in ({'Origin': 'https://foreign.invalid'}, {'Host': 'foreign.invalid'}):
            self.assertEqual((await self.client.get(stats, headers=headers)).status, 403)
        return url, stats

    async def test_terminal_requires_login_and_serves_statistics(self):
        url, stats = await self.start(False)
        self.assertEqual((await self.client.get(stats)).status, 403)
        self.host.service = SimpleNamespace(prices=SimpleNamespace(allow_daily_reference=False))
        self.assertTrue((await (await self.client.get(url + '/api/bootstrap')).json())['ack_stats'])
        async with self.client.get(stats) as response:
            self.assertEqual(response.status, 200)
            self.assertEqual(response.headers['Cache-Control'], 'no-store')
            view = await response.json()
            self.assertEqual(view['summary']['count'], 1)
            self.assertEqual(view['outcome'], 'accepted')
            self.assertEqual([b['count'] for b in view['buckets']], [1, 0])
            self.assertNotIn('private-symbol', str(view))
        self.assertEqual((await self.client.get(url + '/api/ack-stats?job_id=b')).status, 400)
        self.assertEqual((await self.client.get(stats + '&interval=0')).status, 400)

    async def test_viewer_exposes_only_the_maker_list_and_aggregates(self):
        url, stats = await self.start(True)
        config = await (await self.client.get(url + '/api/bootstrap')).json()
        self.assertTrue(config['analytics_only'])
        self.assertNotIn('csrf', config)
        state = await (await self.client.get(url + '/api/state')).json()
        self.assertEqual(set(state), {'jobs'})
        self.assertEqual([j['id'] for j in state['jobs']], ['a'])
        self.assertNotIn('settings', state['jobs'][0])
        self.assertEqual((await self.client.get(stats)).status, 200)
        for path in ('action', 'login'):
            self.assertEqual((await self.client.get(url + '/api/' + path)).status, 404)
            self.assertEqual((await self.client.post(url + '/api/' + path, json={})).status, 403)
        self.assertIsNone(self.host.service)
