import asyncio
import hashlib
import importlib.util
import json
import select
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch
from datetime import datetime, timezone
from pathlib import Path

from all_markets import demo_snapshot, market_data_request, run_connected, synthetic_fixture
from catalog import MetadataCollector, load_catalog, resolve_markets
from fix_codec import Message
from fix_runtime import Halt, Journal, dec
from portfolio import Portfolio
from quickfix_adapter import build_request, create_session_factory, load_sdk, normalize_message

load_sdk()
from curated_fix import dictionary, logon
from curated_fix.messages import Request

HAS_QUICKFIX = importlib.util.find_spec("quickfix") is not None


@unittest.skipUnless(HAS_QUICKFIX, "install requirements.txt for real QuickFIX tests")
class DictionaryAdapterTests(unittest.TestCase):
    def setUp(self):
        import quickfix
        self.dd = quickfix.DataDictionary(str(dictionary.DEFAULT_PATH))
        self.names = dictionary.load()
        self.markets, balances, limits, policies = synthetic_fixture(load_catalog())
        self.engine = Portfolio(self.markets, balances, limits, policies)

    def wire(self, kind, fields, validate=True):
        from curated_fix.session import to_quickfix
        msg = to_quickfix(Request(kind, tuple(fields)), self.dd, "CURATED", "MM")
        if validate:
            self.dd.validate(msg)
        return msg.toString()

    def test_real_quickfix_w_reorders_top_level_tags_after_entries(self):
        m = self.markets[0]
        raw = self.wire("W", demo_snapshot(m).fields[1:])
        self.assertGreater(raw.index("21032="), raw.index("268="))
        self.assertGreater(raw.index("21009="), raw.index("268="))
        normalized = normalize_message(raw, self.names)
        self.engine.on_market_data(normalized, 1)
        self.assertEqual(self.engine.books[m.market_id].bbo(), (dec("99"), dec("101")))

    def test_real_quickfix_empty_w_preserves_top_level_identity(self):
        m = self.markets[0]
        raw = self.wire("W", [(262, "empty")] + m.instrument() + [(21032, "2"), (268, "0")])
        msg = normalize_message(raw, self.names)
        self.assertEqual(msg.groups(268, 269), [])
        self.assertEqual(msg.require(21009), "0")

    def test_real_quickfix_y_trailing_request_id_and_fragment_flag(self):
        from test_all_markets import rows_for, metadata_message
        collector = MetadataCollector("discovery")
        for part, flag in ((self.markets[:20], "N"), (self.markets[20:], "Y")):
            fields = metadata_message("discovery", rows_for(part), 42, flag).fields[1:]
            fields.insert(1, (322, "response"))
            raw = self.wire("y", fields)
            self.assertGreater(raw.index("320="), raw.index("146="))
            collector.accept(normalize_message(raw, self.names))
        self.assertEqual(len(resolve_markets(collector.rows, load_catalog())), 42)

    def test_real_quickfix_multimarket_x(self):
        fields = [(262, "book"), (268, "2")]
        for m in self.markets[:2]:
            self.engine.on_market_data(demo_snapshot(m), 1)
            fields += [(279, "1"), (269, "0")] + m.instrument() + [(270, "99"), (271, "50"), (21032, "9")]
        msg = normalize_message(self.wire("X", fields), self.names)
        self.engine.on_market_data(msg, 2)
        self.assertTrue(all(self.engine.books[m.market_id].seq == 9 for m in self.markets[:2]))

    def test_sdk_builders_and_dictionary_accept_all_strategy_requests(self):
        for m in self.markets:
            self.engine.on_market_data(demo_snapshot(m), 1)
        action = self.engine.plan(1, time.time())
        original = dict(action.fields)
        request = build_request(action.kind, action.fields)
        self.assertEqual(request.get(11), original[11])
        self.assertEqual(request.get(48), original[48])
        self.wire(request.msg_type, request.fields)
        for kind, fields in [
            ("F", [(11, "cancel-1"), (41, original[11]), (54, original[54]), (60, original[60])] + self.markets[0].instrument()),
            ("x", [(320, "all"), (559, "4")]),
            ("AF", [(584, "account"), (585, "7")]),
            ("V", market_data_request(self.markets, "subscription")),
            ("V", market_data_request(self.markets, "snapshot", subscribe=False))]:
            req = build_request(kind, fields)
            self.wire(kind, req.fields)
            if kind == "V":
                self.assertEqual(len(req.all(48)), 42)

    def test_malformed_group_is_rejected(self):
        with self.assertRaises(Halt):
            normalize_message("35=W\x01268=2\x01269=0\x01270=99\x01271=1\x01", self.names)


@unittest.skipUnless(HAS_QUICKFIX, "install requirements.txt for real QuickFIX tests")
class QuickfixLifecycleTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
        from cryptography.hazmat.primitives import serialization
        self.tmp = tempfile.TemporaryDirectory()
        self.folder = Path(self.tmp.name)
        self.key = Ed25519PrivateKey.generate()
        (self.folder / "key.pem").write_bytes(self.key.private_bytes(serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8, serialization.NoEncryption()))
        self.cfg = {"connection": {"host": "127.0.0.1", "port": 1, "sender_comp_id": "MM",
            "private_key_file": "key.pem", "ca_file": "ca.pem", "heartbeat_seconds": 5,
            "api_key": logon.public_key_hex(self.key), "certificate_sha256": "0" * 64}}
        self.queue = asyncio.Queue()
        self.journal = Journal(self.folder / "journal.sqlite3")

    def tearDown(self):
        self.journal.close()
        self.tmp.cleanup()

    async def test_gapfill_reject_and_possdup_permanently_stop_adapter(self):
        for i, fields in enumerate(([(35, "4")], [(35, "8"), (43, "Y")], [(35, "0"), (34, "99")])):
            make = create_session_factory(self.cfg, self.folder, self.folder / f"run-{i}.sqlite3")
            session = make("DC", self.queue, self.journal)
            pairs = fields + [(49, "CURATED"), (56, "MM"), (34, "1")]
            session.client._record("IN", "".join(f"{t}={v}\x01" for t, v in pairs))
            role, message = await asyncio.wait_for(self.queue.get(), 1)
            self.assertEqual(role, "ERROR")
            self.assertTrue(session.failed.is_set())
            with self.assertRaises(Halt):
                await session.send("x", [(320, "x"), (559, "4")])
            await session.close()

    async def test_quickfix_generated_resend_request_stops(self):
        make = create_session_factory(self.cfg, self.folder, self.folder / "run.sqlite3")
        session = make("DC", self.queue, self.journal)
        session.client._record("OUT", "35=2\x017=1\x0116=0\x01")
        self.assertEqual((await self.queue.get())[0], "ERROR")
        await session.close()

    async def test_valid_requests_share_a_commit_and_an_invalid_one_is_left_out(self):
        from curated_fix import messages
        make = create_session_factory(self.cfg, self.folder, self.folder / 'batch.sqlite3')
        session = make('OE', self.queue, self.journal)
        sent = []
        session.client._logged_on.set()
        session.client.send = sent.append
        good = [messages.limit('btc_usdt', 'buy', '1', str(p)) for p in (98, 99)]
        with patch.object(self.journal, 'record_all', wraps=self.journal.record_all) as record:
            errors = await session.send_requests([good[0], messages.Request('V', ((262, 'x'),)), good[1]])
        self.assertEqual([r.get(11) for r in sent], [r.get(11) for r in good])
        self.assertEqual([type(e) for e in errors], [type(None), Halt, type(None)])
        self.assertEqual(record.call_count, 1)
        self.assertEqual(len(record.call_args.args[0]), 2)
        await session.close()

    async def test_native_ini_is_read_without_reusing_its_store(self):
        ini = self.folder / "client.ini"
        ini.write_text("[gateway]\nhost=127.0.0.1\nport=1\nca_file=ca.pem\n[session]\nsender_comp_id=FROM_INI\nkey_file=key.pem\nstore_dir=original-store\n")
        self.cfg["fix_config_file"] = "client.ini"
        make = create_session_factory(self.cfg, self.folder, self.folder / "run.sqlite3")
        session = make("MD", self.queue, self.journal)
        self.assertEqual(session.client.cfg.sender_comp_id, "FROM_INI")
        self.assertEqual(session.client.cfg.target_sub_id, "MD")
        self.assertNotEqual(session.client.cfg.store_dir, self.folder / "original-store")
        self.assertTrue(session.client.cfg.reset_seq_num)
        self.assertFalse(session.client.cancel_on_disconnect)
        await session.close()

    async def test_smoke_session_disables_account_wide_cod_only_when_requested(self):
        import quickfix as fix
        for enabled in (True, False):
            make = create_session_factory(self.cfg, self.folder, self.folder / (str(enabled) + '.sqlite3'),
                                          cancel_on_disconnect=enabled)
            session = make('OE', self.queue, self.journal)
            message = fix.Message()
            for tag, value in [(35, 'A'), (49, 'MM'), (56, 'CURATED'), (34, '1')]:
                message.getHeader().setField(fix.StringField(tag, value))
            session.client._sign_logon(message)
            self.assertEqual(message.isSetField(21000), enabled)
            await session.close()

    async def test_bridge_opens_only_once_even_if_quickfix_retries(self):
        from types import SimpleNamespace
        cert = b"test certificate bytes"
        self.cfg["connection"]["certificate_sha256"] = hashlib.sha256(cert).hexdigest()
        make = create_session_factory(self.cfg, self.folder, self.folder / "once.sqlite3")
        session = make("DC", self.queue, self.journal)
        opened, stopped = [], []
        remote = SimpleNamespace(getpeercert=lambda binary_form: cert)
        def open_remote():
            opened.append(True)
            return remote
        bridge = SimpleNamespace(_open=open_remote, stop=lambda: stopped.append(True))
        session.client._bridge = bridge
        session.client._settings_text(self.folder, "127.0.0.1", 1)
        self.assertIs(bridge._open(), remote)
        self.assertIsNone(bridge._open())
        self.assertEqual(len(opened), 1)
        self.assertTrue(stopped)
        self.assertTrue(session.failed.is_set())
        await session.close()

    async def test_leaf_certificate_pin_mismatch_closes_connection(self):
        from types import SimpleNamespace
        make = create_session_factory(self.cfg, self.folder, self.folder / "pin.sqlite3")
        session = make("DC", self.queue, self.journal)
        closed = []
        remote = SimpleNamespace(getpeercert=lambda binary_form: b"wrong cert", close=lambda: closed.append(True))
        session.client._bridge = SimpleNamespace(_open=lambda: remote, stop=lambda: None)
        session.client._settings_text(self.folder, "127.0.0.1", 1)
        self.assertIsNone(session.client._bridge._open())
        self.assertEqual(closed, [True])
        role, reason = await asyncio.wait_for(self.queue.get(), 1)
        self.assertEqual(role, "ERROR")
        self.assertIn("pin mismatch", reason)
        await session.close()


@unittest.skipUnless(HAS_QUICKFIX, "install requirements.txt for real QuickFIX tests")
class RealQuickfixGatewayTests(unittest.IsolatedAsyncioTestCase):
    async def test_42_markets_over_real_tls_and_quickfix_with_sdk_gateway(self):
        from cryptography import x509
        from cryptography.hazmat.primitives import serialization
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            key = Ed25519PrivateKey.generate()
            (folder / "key.pem").write_bytes(key.private_bytes(serialization.Encoding.PEM,
                serialization.PrivateFormat.PKCS8, serialization.NoEncryption()))
            script = Path(__file__).parent / "test_support" / "gateway42.py"
            proc = subprocess.Popen([sys.executable, str(script), tmp, "MM=" + logon.public_key_hex(key)],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            try:
                ready = await asyncio.to_thread(select.select, [proc.stdout], [], [], 15)
                self.assertTrue(ready[0], "local gateway startup timeout")
                line = proc.stdout.readline()
                self.assertTrue(line, "local gateway failed: " + (proc.stderr.read() if proc.poll() is not None else ""))
                info = json.loads(line)
                cert = x509.load_pem_x509_certificate(Path(info["cert"]).read_bytes())
                selected = load_catalog()
                markets, balances, limits, _ = synthetic_fixture(selected)
                cfg = {"exclusive_account": True, "transport": "quickfix", "max_application_messages_per_second": 100,
                    "initial_state": {"asof_utc": datetime.now(timezone.utc).isoformat(), "exec_seq": 0, "balances": balances},
                    "asset_limits": limits, "strategy_defaults": {},
                    "quote_budgets": {m.quote_symbol: {"order_notional": "10", "max_loss_quote": "25"} for m in markets},
                    "connection": {"host": "127.0.0.1", "server_name": "fix.fake.test", "port": info["port"],
                        "sender_comp_id": "MM", "api_key": logon.public_key_hex(key), "private_key_file": "key.pem",
                        "ca_file": info["cert"], "heartbeat_seconds": 5,
                        "certificate_sha256": hashlib.sha256(cert.public_bytes(serialization.Encoding.DER)).hexdigest()}}
                stop = asyncio.Event()
                async def watch():
                    while not stop.is_set():
                        file = folder / "activity.json"
                        if file.exists() and json.loads(file.read_text())["new"] >= 84:
                            stop.set()
                            return
                        await asyncio.sleep(0.05)
                watcher = asyncio.create_task(watch())
                try:
                    await asyncio.wait_for(run_connected(cfg, selected, folder, folder / "run.sqlite3", stop_event=stop), 30)
                finally:
                    watcher.cancel()
                    await asyncio.gather(watcher, return_exceptions=True)
                activity = json.loads((folder / "activity.json").read_text())
                self.assertEqual(activity, {"new": 84, "cancel": 84, "fills": 1})
                with sqlite3.connect(folder / "run.sqlite3") as db:
                    final = json.loads(db.execute("SELECT data FROM events WHERE kind='STOP'").fetchone()[0])
                    self.assertEqual(db.execute("SELECT COUNT(*) FROM events WHERE kind='QUICKFIX_LOGON'").fetchone()[0], 3)
                self.assertTrue(final["confirmed_terminal"])
                self.assertEqual(final["state"]["market_count"], 42)
                self.assertEqual(len(final["state"]["balances"]), 35)
                expected = dec(balances[markets[0].base_symbol]) + markets[0].lot
                self.assertEqual(dec(final["state"]["balances"][markets[0].base_token]), expected)
                logons = [json.loads(s) for s in (folder / "logons.jsonl").read_text().splitlines()]
                self.assertEqual([m["57"] for m in logons], ["DC", "MD", "OE"])
            finally:
                if proc.poll() is None:
                    proc.stdin.close()
                    try:
                        await asyncio.to_thread(proc.wait, 5)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        await asyncio.to_thread(proc.wait, 5)
                proc.stdout.close()
                proc.stderr.close()


if __name__ == "__main__":
    unittest.main()
