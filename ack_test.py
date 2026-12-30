#!/usr/bin/env python3
"""Order ACK latency from the command line (testnet), as the GUI's Activity page measures it.

  ack_test.py --key-file FILE         preview: what would be placed; no order
  ack_test.py --key-file FILE --go    run depth_maker, print the ACK statistics, cancel its orders

FILE holds the account's master key (64 hex digits). The test starts a GUI backend of its own on a
free local port, signs in, and stops it at the end. Without --key-file it uses the GUI already
signed in on --port. One account can have one FIX session of a kind: do not run it with --key-file
while the same account is signed in elsewhere.
"""
import argparse
import atexit
import http.cookiejar
import json
import math
from pathlib import Path
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
import uuid

p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
p.add_argument('--key-file', type=Path, help='master key file; starts and stops its own backend')
p.add_argument('--go', action='store_true', help='place orders')
p.add_argument('--market', default='bnb_usdt')
p.add_argument('--band', default='0.2', help='percent around the external price')
p.add_argument('--target', default='2000', help='depth on each side, in the quote token')
p.add_argument('--in-flight', type=int, help='optional request window, 0 for uncapped (default on updated servers)')
p.add_argument('--count', type=int, default=80, help='ACKs to collect')
p.add_argument('--timeout', type=float, default=60, help='seconds')
p.add_argument('--port', type=int, default=8790, help='the running GUI, without --key-file')
a = p.parse_args()


def start_backend():
    with socket.socket() as probe:
        probe.bind(('127.0.0.1', 0))
        port = probe.getsockname()[1]
    state = tempfile.mkdtemp(prefix='ack-test-')
    log = open(Path(state) / 'gui.log', 'w')
    child = subprocess.Popen([sys.executable, str(Path(__file__).resolve().parent / 'gui.py'), '--port', str(port),
                              '--config', str(Path(state) / 'none.json'), '--state-dir', state],
                             stdout=log, stderr=log, start_new_session=True)

    def stop():
        child.send_signal(signal.SIGTERM)
        try:
            child.wait(120)
            shutil.rmtree(state, ignore_errors=True)
        except subprocess.TimeoutExpired:
            print(f'the backend (pid {child.pid}) is still stopping; its log is in {state}')
    atexit.register(stop)
    for _ in range(100):
        with socket.socket() as probe:
            if probe.connect_ex(('127.0.0.1', port)) == 0:
                return port
        if child.poll() is not None:
            sys.exit('the backend did not start: ' + (Path(state) / 'gui.log').read_text()[-500:])
        time.sleep(.1)
    sys.exit('the backend did not start')


if a.key_file:
    a.port = start_backend()
URL = f'http://127.0.0.1:{a.port}'
web = urllib.request.build_opener(urllib.request.ProxyHandler({}),
                                  urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))


def call(path, body=None):
    headers = {'Origin': URL, 'Content-Type': 'application/json', 'X-CSRF-Token': csrf} if body is not None else {}
    data = json.dumps(body).encode() if body is not None else None
    try:
        with web.open(urllib.request.Request(URL + path, data, headers), timeout=30) as r:
            return json.load(r)
    except urllib.error.HTTPError as e:
        sys.exit(f'GUI refused {path}: {e.read().decode()[:300]}')


def act(kind, payload, wait=60):
    op = call('/api/action', {'request_id': str(uuid.uuid4()), 'kind': kind, 'payload': payload})['operation_id']
    end = time.time() + wait
    while time.time() < end:
        row = next((o for o in call('/api/state')['operations'] if o['id'] == op), None)
        if row and row['status'] not in ('queued', 'running'):
            if row['status'] != 'completed':
                raise RuntimeError(f"{kind}: {row['status']}: {row.get('error')}")
            return row.get('result') or {}
        time.sleep(.2)
    raise RuntimeError(f'{kind}: no result in {wait}s')


def pct(v, q):
    return v[max(0, math.ceil(len(v) * q) - 1)]


web.open(URL + '/', timeout=10).read()
boot = call('/api/bootstrap')
if a.in_flight is None:
    a.in_flight = 0 if boot.get('uncapped_maker') else 32
csrf = boot['csrf']
if boot['login_required']:
    if not a.key_file:
        sys.exit('Not signed in: sign in on the web page, or give --key-file.')
    call('/api/login', {'master_key': a.key_file.read_text().strip()})
state = call('/api/state')
end = time.time() + 60
while a.key_file and time.time() < end and not (state.get('connected') and state.get('last_refresh')):
    time.sleep(.5)
    state = call('/api/state')
if not (state.get('connected') and all(state['sessions'].values())):
    sys.exit(f"FIX sessions are not all up: {state['sessions']}")
if a.market not in {m['symbol'] for m in state['markets']}:
    sys.exit(f'Unknown market {a.market}')
settings = dict(script='depth_maker', name='ack_test', symbols=[a.market], max_in_flight=a.in_flight,
                bands=[dict(percent=a.band, bid_target=a.target, ask_target=a.target)])
if not a.go:
    print(json.dumps(act('script_preview', settings), indent=1)[:2500])
    sys.exit('\nPreview only, no order placed. Add --go to run.')

job, acks = act('script_start', settings)['job_id'], {}
print(f'job {job[:8]} on {a.market}, in-flight limit {a.in_flight or "uncapped"}', flush=True)
last = time.time()
end = last + a.timeout
try:
    while time.time() < end and len(acks) < a.count and time.time() - last < 15:
        for o in call('/api/state')['operations']:
            if o.get('job_id') == job and o['kind'] == 'order' and o.get('ack_ms') is not None and o['id'] not in acks:
                acks[o['id']] = o
                last = time.time()
        time.sleep(.2)
except KeyboardInterrupt:
    print('interrupted')
finally:
    print('stopping and cancelling this run\'s orders ...', flush=True)
    try:
        status = act('script_stop', {'job_id': job}, 180).get('status')
    except BaseException as e:
        status = f'UNKNOWN ({e})'
    left = sum(1 for o in call('/api/state')['orders'] if o.get('owner') == job and o.get('leaves') not in (None, '0')
               and o.get('status') in ('0', '1') and o.get('listed_open', True))
    print(f'stop: {status}; orders of this run still open: {left}' + ('' if status == 'stopped' and not left else '  <-- check the Market maker page'))
if not acks:
    row = next(j for j in call('/api/state')['jobs'] if j['id'] == job)
    sys.exit(f"No ACK recorded: {row['status']}: {row.get('message')}")
rows = list(acks.values())
ms = sorted(o['ack_ms'] for o in rows)
bad = [o for o in rows if o['status'] != 'completed']
span = (max(o['received_at_ns'] for o in rows) - min(o['sent_at_ns'] for o in rows)) / 1e9
print(f"ACKs {len(ms)} (not accepted {len(bad)})  min {ms[0]:.0f}  median {statistics.median(ms):.0f}  "
      f"P95 {pct(ms, .95):.0f}  max {ms[-1]:.0f} ms  {len(ms) / span:.0f}/s")
for text in sorted({str(o.get('error'))[:160] for o in bad}):
    print('  not accepted:', text)
