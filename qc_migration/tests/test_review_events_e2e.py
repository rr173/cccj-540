"""End-to-end tests for the business-change subscriptions over HTTP.

These tests stand up the real Socket.IO worker (fakeredis backing store),
drive terminals over real WebSocket connections and the audit programs over
the real aiohttp HTTP routes.  They cover the ticket's end-to-end
guarantees:

* two audit programs open their own subscriptions and read the same
  station-ordered event stream (opinion events with number + original JSON,
  one event per adjudication batch with the complete receipt);
* confirmations are independent and durable: a worker restart keeps each
  program's watermark, and unacknowledged events are re-read with unchanged
  identifiers;
* while a program is offline the station keeps accepting opinions, rulings
  and compactions, and the offline program still catches up afterwards --
  including opinions that new exports no longer show;
* a real OS-level SIGKILL plus a hand-injected torn trailing journal frame:
  confirmed watermarks and business survive, the torn event is repaired,
  and every subscription resumes.
"""

import asyncio
import json
import logging
import os
import signal
import socket
import struct
import subprocess
import sys
import time

import aiohttp
import pytest
import pytest_asyncio

from qc_migration.review_events import EVENTS_JOURNAL_NAME
from qc_migration.terminal import Terminal
from qc_migration.worker import create_worker

VENV_PY = sys.executable

PAYLOADS = [
    {'entry': 'QC-001', 'note': '一号意见 ✓', 'reading': 1.0},
    {'entry': 'QC-002', 'note': '二号意见', 'reading': 2.0},
    {'entry': 'QC-003', 'note': '三号意见', 'reading': 3.0},
    {'entry': 'QC-004', 'note': '四号意见', 'reading': 4.0},
    {'entry': 'QC-005', 'note': '五号意见', 'reading': 5.0},
    {'entry': 'QC-006', 'note': '六号意见', 'reading': 6.0},
]


def _free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


class _FakeRedis:
    def __init__(self):
        import fakeredis
        self.server = fakeredis.FakeServer()

    def factory(self):
        import fakeredis.aioredis

        async def make(_url):
            return fakeredis.aioredis.FakeRedis(server=self.server)
        return make


async def _start_worker(tmp_path, name='ledger'):
    sio_port = _free_port()
    control_port = _free_port()
    fake = _FakeRedis()
    ledger_dir = str(tmp_path / name)
    worker = create_worker(
        group='qc-subs', worker_id='wsub',
        redis_url='redis://fake:6379/0', channel='socketio-subs',
        sio_port=sio_port, control_port=control_port,
        redis_factory=fake.factory(), log_level=logging.ERROR,
        ledger_dir=ledger_dir)
    runners = await worker['start']()
    return {
        'sio_port': sio_port, 'control_port': control_port,
        'ledger_dir': ledger_dir, 'worker': worker, 'runners': runners,
    }


async def _stop_worker(handle):
    for runner in handle['runners']:
        await runner.cleanup()
    await handle['worker']['manager'].shutdown()
    handle['worker']['review_ledger'].close()


@pytest_asyncio.fixture
async def worker(tmp_path):
    handle = await _start_worker(tmp_path)
    yield handle
    await _stop_worker(handle)


@pytest_asyncio.fixture
async def http():
    async with aiohttp.ClientSession() as session:
        yield session


async def _http(session, port, method, path, **kwargs):
    url = f'http://127.0.0.1:{port}{path}'
    async with session.request(method, url, **kwargs) as resp:
        return resp.status, await resp.json(content_type=None)


async def _submit_n_terms(port, payloads, name='sterm', start_seq=1):
    term = Terminal(name, f'http://127.0.0.1:{port}', room='subs')
    await term.start()
    try:
        for i, payload in enumerate(payloads, start=start_seq):
            ack = await term.client.call('submit_review', payload,
                                         namespace=term.namespace, timeout=10)
            assert ack['ok'] and ack['seq'] == i, ack
    finally:
        await term.stop()


async def _open_sub(session, port, name):
    status, body = await _http(session, port, 'POST',
                               '/reviews/subscriptions', json={'name': name})
    assert status == 200, body
    assert body['ok'] and body['subscription']['name'] == name
    return body


async def _read_all(session, port, name, page_limit=2):
    """Drain a subscription over HTTP following the resumable reads."""
    events = []
    after = None
    while True:
        params = {'limit': page_limit}
        if after is not None:
            params['after'] = after
        status, body = await _http(
            session, port, 'GET', f'/reviews/subscriptions/{name}/events',
            params=params)
        assert status == 200, body
        events.extend(body['events'])
        if body['done']:
            return events
        after = body['next']


async def test_subscription_lifecycle_over_http(worker, http):
    port = worker['sio_port']
    # Both audit programs open their own subscription up front.
    await _open_sub(http, port, 'audit-1')
    await _open_sub(http, port, 'audit-2')

    await _submit_n_terms(port, PAYLOADS)

    # The supervisor rules on two opinions in one batch.
    status, body = await _http(http, port, 'POST', '/reviews/queue/enqueue',
                               json={'ids': [2, 4]})
    assert status == 200, body
    status, body = await _http(http, port, 'POST',
                               '/reviews/queue/adjudicate',
                               json={'request_id': 'req-001',
                                     'decisions': [
                                         {'id': 2, 'verdict': '维持'},
                                         {'id': 4, 'verdict': '退回重检'}]})
    assert status == 200, body
    receipt = body['receipt']

    # Replaying the same request produces no new event.
    status, body = await _http(http, port, 'POST',
                               '/reviews/queue/adjudicate',
                               json={'request_id': 'req-001',
                                     'decisions': [
                                         {'id': 2, 'verdict': '维持'},
                                         {'id': 4, 'verdict': '退回重检'}]})
    assert status == 200 and body['replayed'] is True

    # Both programs read the same station-ordered stream: six opinion
    # events then exactly one ruling event with the complete receipt.
    for name in ('audit-1', 'audit-2'):
        events = await _read_all(http, port, name)
        assert [e['event_id'] for e in events] == list(range(1, 8))
        assert [e['type'] for e in events] == ['opinion'] * 6 + ['ruling']
        assert events[1]['seq'] == 2
        assert events[1]['data'] == PAYLOADS[1]
        assert events[6]['request_id'] == 'req-001'
        assert events[6]['receipt'] == receipt

    # audit-1 confirms a contiguous prefix; audit-2 stays behind.
    status, body = await _http(http, port, 'POST',
                               '/reviews/subscriptions/audit-1/ack',
                               json={'upto': 4})
    assert status == 200 and body['ack'] == 4 and body['previous_ack'] == 0

    # Next read continues right after the confirmation; unacknowledged
    # events are re-readable with unchanged identifiers.
    events = await _read_all(http, port, 'audit-1')
    assert [e['event_id'] for e in events] == [5, 6, 7]
    again = await _read_all(http, port, 'audit-1')
    assert [e['event_id'] for e in again] == [5, 6, 7]
    events2 = await _read_all(http, port, 'audit-2')
    assert [e['event_id'] for e in events2] == list(range(1, 8))

    # The supervisor organizes the first half while audit-2 is "offline".
    status, body = await _http(http, port, 'POST', '/reviews/compact',
                               json={'cutoff': 3})
    assert status == 200, body
    # A freshly opened export no longer shows the organized opinions...
    status, body = await _http(http, port, 'POST', '/reviews/exports')
    assert status == 200
    export = body['export']
    assert export['first_seq'] == 4
    status, body = await _http(
        http, port, 'POST', f"/reviews/exports/{export['export_id']}/close",
        json={'token': export['token']})
    assert status == 200
    # ...but the offline program still catches up on all of them, in order.
    events2 = await _read_all(http, port, 'audit-2')
    assert [e['event_id'] for e in events2] == list(range(1, 8))
    assert events2[0]['data'] == PAYLOADS[0]
    assert events2[2]['seq'] == 3
    status, body = await _http(http, port, 'POST',
                               '/reviews/subscriptions/audit-2/ack',
                               json={'upto': 7})
    assert status == 200 and body['ack'] == 7


async def test_subscription_progress_survives_worker_restart(tmp_path, http):
    handle = await _start_worker(tmp_path)
    port = handle['sio_port']
    try:
        await _open_sub(http, port, 'audit-1')
        await _submit_n_terms(port, PAYLOADS[:4])
        status, body = await _http(http, port, 'POST',
                                   '/reviews/subscriptions/audit-1/ack',
                                   json={'upto': 2})
        assert status == 200
    finally:
        await _stop_worker(handle)

    # A brand-new worker on the same ledger directory resumes everything.
    handle = await _start_worker(tmp_path)
    port = handle['sio_port']
    try:
        status, body = await _http(http, port, 'GET',
                                   '/reviews/subscriptions/audit-1')
        assert status == 200
        assert body['subscription']['ack'] == 2
        events = await _read_all(http, port, 'audit-1')
        assert [e['event_id'] for e in events] == [3, 4]
        assert events[0]['data'] == PAYLOADS[2]
        # Business continues: new submissions extend the same stream.
        await _submit_n_terms(port, PAYLOADS[4:], name='sterm-2',
                              start_seq=5)
        events = await _read_all(http, port, 'audit-1')
        assert [e['event_id'] for e in events] == [3, 4, 5, 6]
    finally:
        await _stop_worker(handle)


async def test_subscription_http_errors(worker, http):
    port = worker['sio_port']
    # Opening without a name is a 400.
    status, body = await _http(http, port, 'POST', '/reviews/subscriptions',
                               json={})
    assert status == 400
    # Unknown subscription: read, ack and describe are 404.
    status, _ = await _http(http, port, 'GET',
                            '/reviews/subscriptions/ghost/events')
    assert status == 404
    status, _ = await _http(http, port, 'POST',
                            '/reviews/subscriptions/ghost/ack',
                            json={'upto': 1})
    assert status == 404
    status, _ = await _http(http, port, 'GET', '/reviews/subscriptions/ghost')
    assert status == 404

    await _open_sub(http, port, 'audit-1')
    await _submit_n_terms(port, PAYLOADS[:2])
    # Acknowledging beyond the high watermark is a 400.
    status, body = await _http(http, port, 'POST',
                               '/reviews/subscriptions/audit-1/ack',
                               json={'upto': 99})
    assert status == 400
    # A malformed cursor is a 400; the ack target field accepts aliases.
    status, _ = await _http(http, port, 'GET',
                            '/reviews/subscriptions/audit-1/events',
                            params={'after': 'not-a-number'})
    assert status == 400
    status, body = await _http(http, port, 'POST',
                               '/reviews/subscriptions/audit-1/ack',
                               json={'event_id': 1})
    assert status == 200 and body['ack'] == 1
    # The status endpoint reports the subscription summary.
    status, body = await _http(http, port, 'GET', '/reviews/status')
    assert status == 200
    assert body['subscriptions']['high_watermark'] == 2
    assert body['subscriptions']['subscriptions'][0]['ack'] == 1


def _wait_for_port(port, timeout=15.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.settimeout(0.5)
            try:
                sock.connect(('127.0.0.1', port))
                return
            except OSError:
                time.sleep(0.2)
    raise RuntimeError(f'worker on port {port} did not come up')


def _spawn_worker_process(ledger_dir, sio_port, control_port):
    repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    env = dict(os.environ)
    env['PYTHONPATH'] = repo_root + os.pathsep + env.get('PYTHONPATH', '')
    # The ledger and Socket.IO event handlers are purely local; point the
    # manager at an unreachable Redis so the process needs no external
    # dependency (it retries that connection in the background without ever
    # blocking terminal traffic or ledger operations).
    cmd = [
        VENV_PY, '-I', '-m', 'qc_migration.worker',
        '--group', 'qc-kill', '--worker-id', 'wkill-sub',
        '--redis-url', 'redis://127.0.0.1:6399/0',
        '--sio-port', str(sio_port),
        '--control-port', str(control_port),
        '--ledger-dir', ledger_dir,
    ]
    return subprocess.Popen(
        cmd, cwd=repo_root, env=env,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT)


def test_sigkill_torn_events_journal_recovery(tmp_path):
    """SIGKILL mid-stream plus a torn trailing event frame: confirmed
    business and subscription progress survive, the interrupted event is
    repaired, and every subscription resumes."""
    sio_port = _free_port()
    control_port = _free_port()
    ledger_dir = str(tmp_path / 'ledger')

    proc = _spawn_worker_process(ledger_dir, sio_port, control_port)
    try:
        _wait_for_port(sio_port)

        async def phase_one():
            term = Terminal(
                'kill-sub-term', f'http://127.0.0.1:{sio_port}', room='r')
            async with aiohttp.ClientSession() as session:
                await term.start()
                try:
                    # Both audit programs subscribe before the round starts.
                    await _open_sub(session, sio_port, 'audit-1')
                    await _open_sub(session, sio_port, 'audit-2')
                    for i, payload in enumerate(PAYLOADS, start=1):
                        ack = await term.client.call(
                            'submit_review', payload,
                            namespace=term.namespace, timeout=10)
                        assert ack['ok'] and ack['seq'] == i
                    # One ruling, then audit-1 confirms part of the stream.
                    status, body = await _http(
                        session, sio_port, 'POST',
                        '/reviews/queue/enqueue', json={'ids': [1]})
                    assert status == 200
                    status, body = await _http(
                        session, sio_port, 'POST',
                        '/reviews/queue/adjudicate',
                        json={'request_id': 'req-kill',
                              'decisions': [{'id': 1, 'verdict': '维持'}]})
                    assert status == 200
                    status, body = await _http(
                        session, sio_port, 'POST',
                        '/reviews/subscriptions/audit-1/ack',
                        json={'upto': 3})
                    assert status == 200 and body['ack'] == 3
                finally:
                    await term.stop()

        asyncio.run(phase_one())

        # Hard kill: no graceful shutdown.
        proc.send_signal(signal.SIGKILL)
        proc.wait(timeout=10)
    finally:
        if proc.poll() is None:
            proc.kill()

    # Inject a torn trailing frame: the kill interrupted an event append.
    journal = os.path.join(ledger_dir, EVENTS_JOURNAL_NAME)
    with open(journal, 'ab') as fh:
        body = json.dumps({'type': 'opinion', 'event': 99, 'seq': 99,
                           'at': 'torn'}).encode()
        fh.write(struct.pack('>Q', len(body)))
        fh.write(body[:11])
        fh.flush()
        os.fsync(fh.fileno())

    proc = _spawn_worker_process(ledger_dir, sio_port, control_port)
    try:
        _wait_for_port(sio_port)

        async def phase_two():
            term = Terminal(
                'kill-sub-term-2', f'http://127.0.0.1:{sio_port}', room='r')
            async with aiohttp.ClientSession() as session:
                await term.start()
                try:
                    # Confirmed progress survived; the torn frame is gone.
                    status, body = await _http(
                        session, sio_port, 'GET',
                        '/reviews/subscriptions/audit-1')
                    assert status == 200
                    assert body['subscription']['ack'] == 3
                    assert body['subscription']['high_watermark'] == 7

                    # audit-1 resumes exactly after its confirmation.
                    events = await _read_all(session, sio_port, 'audit-1')
                    assert [e['event_id'] for e in events] == [4, 5, 6, 7]
                    assert events[-1]['type'] == 'ruling'
                    assert events[-1]['receipt']['request_id'] == 'req-kill'

                    # audit-2 (never confirmed anything) re-reads the whole
                    # stream with unchanged identifiers and original JSON.
                    events = await _read_all(session, sio_port, 'audit-2')
                    assert [e['event_id'] for e in events] == \
                        list(range(1, 8))
                    assert events[0]['data'] == PAYLOADS[0]
                    assert events[6]['type'] == 'ruling'

                    # The station keeps working: new opinions extend the
                    # stream, a new ruling appends exactly one event, and
                    # compaction still respects the offline subscription.
                    for i, payload in enumerate(PAYLOADS[:2], start=7):
                        ack = await term.client.call(
                            'submit_review', payload,
                            namespace=term.namespace, timeout=10)
                        assert ack['ok'] and ack['seq'] == i
                    status, body = await _http(
                        session, sio_port, 'POST', '/reviews/compact',
                        json={'cutoff': 4})
                    assert status == 200
                    events = await _read_all(session, sio_port, 'audit-2')
                    assert [e['event_id'] for e in events] == \
                        list(range(1, 10))
                    assert events[0]['data'] == PAYLOADS[0]
                finally:
                    await term.stop()

        asyncio.run(phase_two())
    finally:
        if proc.poll() is None:
            proc.kill()
        proc.wait(timeout=10)
