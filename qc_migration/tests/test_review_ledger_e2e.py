"""End-to-end tests for the durable review ledger through a real worker.

These tests stand up the actual Socket.IO worker (fakeredis backing store),
drive terminals over real WebSocket connections and drive the supervisor over
the real aiohttp HTTP routes, including:

* a successful ``submit_review`` returning the assigned sequence number and
  the same opinion becoming exportable with its original JSON content;
* the full supervisor flow (open -> page -> restart -> resume -> compact ->
  close) and the two-export limit over HTTP;
* a real OS-level ``SIGKILL`` of the worker process proving that confirmed
  opinions, the open export and the compaction result all survive, while the
  worker keeps serving terminals and exports after restart.
"""

import asyncio
import json
import logging
import os
import signal
import socket
import subprocess
import sys
import time
from contextlib import asynccontextmanager

import aiohttp
import pytest
import pytest_asyncio

from qc_migration.terminal import Terminal
from qc_migration.worker import create_worker

VENV_PY = sys.executable


def _free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


class _FakeRedis:
    """Minimal in-process fake redis factory for one worker."""

    def __init__(self):
        import fakeredis
        self.server = fakeredis.FakeServer()

    def factory(self):
        import fakeredis.aioredis

        async def make(_url):
            return fakeredis.aioredis.FakeRedis(server=self.server)
        return make


@pytest_asyncio.fixture
async def worker(tmp_path):
    sio_port = _free_port()
    control_port = _free_port()
    fake = _FakeRedis()
    ledger_dir = str(tmp_path / 'ledger')
    w = create_worker(
        group='qc-ledger', worker_id='w1',
        redis_url='redis://fake:6379/0', channel='socketio-ledger',
        sio_port=sio_port, control_port=control_port,
        redis_factory=fake.factory(), log_level=logging.ERROR,
        ledger_dir=ledger_dir)
    runners = await w['start']()
    yield {
        'sio_port': sio_port, 'control_port': control_port,
        'ledger_dir': ledger_dir, 'worker': w,
    }
    for runner in runners:
        await runner.cleanup()
    await w['manager'].shutdown()
    w['review_ledger'].close()


@pytest_asyncio.fixture
async def http():
    async with aiohttp.ClientSession() as session:
        yield session


async def _http(session, port, method, path, **kwargs):
    url = f'http://127.0.0.1:{port}{path}'
    async with session.request(method, url, **kwargs) as resp:
        return resp.status, await resp.json(content_type=None)


async def _open_export(session, port):
    status, body = await _http(session, port, 'POST', '/reviews/exports')
    assert status == 200, body
    return body['export']


async def _submit(term, payload):
    return await term.client.call('submit_review', payload,
                                  namespace=term.namespace, timeout=10)


@pytest.mark.asyncio
async def test_submit_is_persisted_and_exportable_over_http(worker, http):
    port = worker['sio_port']
    term = Terminal('t1', f'http://127.0.0.1:{port}', room='r')
    await term.start()
    try:
        payloads = [
            {'entry': 'QC-1', 'verdict': 'pass', 'note': '合格'},
            {'entry': 'QC-2', 'verdict': 'fail', 'evidence': [1, 2, 3]},
            {'entry': 'QC-3', 'verdict': 'pass'},
        ]
        acks = []
        for payload in payloads:
            acks.append(await _submit(term, payload))
        assert [ack['seq'] for ack in acks] == [1, 2, 3]
        assert all(ack['ok'] and ack['received_by'] == 'w1' for ack in acks)
        assert [ack['echo'] for ack in acks] == payloads
    finally:
        await term.stop()

    export = await _open_export(http, port)
    assert export['count'] == 3
    status, body = await _http(
        http, port, 'GET',
        f"/reviews/exports/{export['export_id']}/pages?limit=2",
        params={'token': export['token']})
    assert status == 200, body
    page = body['page']
    assert [r['seq'] for r in page['records']] == [1, 2]
    assert page['done'] is False and page['next_cursor'] == 3

    status, body = await _http(
        http, port, 'GET',
        f"/reviews/exports/{export['export_id']}/pages",
        params={'token': export['token'], 'cursor': page['next_cursor']})
    page2 = body['page']
    assert [r['data'] for r in page2['records']] == payloads[2:]
    assert page2['done'] is True
    # Original JSON content is preserved byte-for-byte semantically.
    assert page['records'][0]['data'] == payloads[0]


@pytest.mark.asyncio
async def test_snapshot_range_and_two_export_limit(worker, http):
    port = worker['sio_port']
    term = Terminal('t2', f'http://127.0.0.1:{port}', room='r')
    await term.start()
    try:
        for i in range(5):
            await _submit(term, {'i': i})
    finally:
        await term.stop()

    first = await _open_export(http, port)
    assert (first['first_seq'], first['last_seq']) == (1, 5)

    term = Terminal('t2b', f'http://127.0.0.1:{port}', room='r')
    await term.start()
    try:
        for i in range(5, 8):
            await _submit(term, {'i': i})
    finally:
        await term.stop()

    second = await _open_export(http, port)
    assert second['count'] == 8
    status, _ = await _http(http, port, 'POST', '/reviews/exports')
    assert status == 409

    # The first export's range is unchanged by later submissions.
    status, body = await _http(
        http, port, 'GET',
        f"/reviews/exports/{first['export_id']}/pages?limit=100",
        params={'token': first['token']})
    assert [r['seq'] for r in body['page']['records']] == list(range(1, 6))

    status, body = await _http(
        http, port, 'POST',
        f"/reviews/exports/{first['export_id']}/close",
        json={'token': first['token']})
    assert status == 200 and body['closed']['open_exports'] == 1
    # A slot frees up after closing.
    third = await _open_export(http, port)
    assert (third['first_seq'], third['last_seq']) == (1, 8)
    await _http(http, port, 'POST',
                f"/reviews/exports/{second['export_id']}/close",
                json={'token': second['token']})
    await _http(http, port, 'POST',
                f"/reviews/exports/{third['export_id']}/close",
                json={'token': third['token']})


@pytest.mark.asyncio
async def test_compaction_and_retention_over_http(worker, http):
    port = worker['sio_port']
    term = Terminal('t3', f'http://127.0.0.1:{port}', room='r')
    await term.start()
    try:
        for i in range(20):
            await _submit(term, {'i': i, 'pad': 'q' * 200})
    finally:
        await term.stop()

    snapshot = await _open_export(http, port)

    status, body = await _http(http, port, 'POST', '/reviews/compact',
                               json={'cutoff': 15})
    assert status == 200, body
    assert body['compaction']['cutoff'] == 15

    # Bad cutoff is rejected with 409.
    status, body = await _http(http, port, 'POST', '/reviews/compact',
                               json={'cutoff': 15})
    assert status == 409

    # Open export still reads the full pre-compaction history.
    status, body = await _http(
        http, port, 'GET',
        f"/reviews/exports/{snapshot['export_id']}/pages?limit=100",
        params={'token': snapshot['token']})
    assert [r['seq'] for r in body['page']['records']] == list(range(1, 21))

    # New export only sees seq 16..20.
    fresh = await _open_export(http, port)
    assert (fresh['first_seq'], fresh['last_seq']) == (16, 20)

    # Submissions during/after compaction keep monotonic numbering.
    term = Terminal('t3b', f'http://127.0.0.1:{port}', room='r')
    await term.start()
    try:
        ack = await _submit(term, {'i': 20})
        assert ack['seq'] == 21
    finally:
        await term.stop()

    # Closing the snapshot releases its pinned history.
    status, body = await _http(
        http, port, 'POST',
        f"/reviews/exports/{snapshot['export_id']}/close",
        json={'token': snapshot['token']})
    assert status == 200 and body['closed']['removed_segments']
    status, body = await _http(http, port, 'GET', '/reviews/status')
    assert body['ledger']['compaction_cutoff'] == 15
    assert all(seg['lo'] > 15 for seg in body['ledger']['segments'])

    status, _ = await _http(
        http, port, 'POST',
        f"/reviews/exports/{fresh['export_id']}/close",
        json={'token': fresh['token']})
    assert status == 200


@pytest.mark.asyncio
async def test_repeated_compaction_keeps_open_export_complete(worker, http):
    """Regression: advancing compactions must not drop a pinned export's data."""
    port = worker['sio_port']
    term = Terminal('t5', f'http://127.0.0.1:{port}', room='r')
    await term.start()
    total = 90
    try:
        for i in range(total):
            ack = await _submit(term, {'i': i, 'pad': 'p' * 200})
            assert ack['seq'] == i + 1
    finally:
        await term.stop()

    snapshot = await _open_export(http, port)

    # Several advancing cutoffs crossing multiple segment boundaries.
    for cutoff in (20, 45, 70, 88):
        status, body = await _http(http, port, 'POST', '/reviews/compact',
                                   json={'cutoff': cutoff})
        assert status == 200, body

    # Drain the original export from seq 1; nothing may be missing or reordered.
    seen = []
    cursor = 1
    while True:
        status, body = await _http(
            http, port, 'GET',
            f"/reviews/exports/{snapshot['export_id']}/pages",
            params={'token': snapshot['token'], 'cursor': cursor,
                    'limit': 16})
        assert status == 200, body
        page = body['page']
        seen.extend(r['seq'] for r in page['records'])
        if page['done']:
            break
        cursor = page['next_cursor']
    assert seen == list(range(1, total + 1))

    # A fresh export only exposes records above the latest cutoff.
    fresh = await _open_export(http, port)
    assert (fresh['first_seq'], fresh['last_seq']) == (89, total)
    status, _ = await _http(
        http, port, 'POST',
        f"/reviews/exports/{snapshot['export_id']}/close",
        json={'token': snapshot['token']})
    assert status == 200
    status, _ = await _http(
        http, port, 'POST',
        f"/reviews/exports/{fresh['export_id']}/close",
        json={'token': fresh['token']})
    assert status == 200


@pytest.mark.asyncio
async def test_bad_credentials_and_params(worker, http):
    port = worker['sio_port']
    term = Terminal('t4', f'http://127.0.0.1:{port}', room='r')
    await term.start()
    try:
        await _submit(term, {'i': 0})
    finally:
        await term.stop()
    export = await _open_export(http, port)

    status, _ = await _http(
        http, port, 'GET',
        f"/reviews/exports/{export['export_id']}/pages",
        params={'token': 'nope'})
    assert status == 404
    status, _ = await _http(
        http, port, 'GET',
        '/reviews/exports/unknown/pages',
        params={'token': export['token']})
    assert status == 404
    status, _ = await _http(
        http, port, 'GET',
        f"/reviews/exports/{export['export_id']}/pages",
        params={'token': export['token'], 'limit': 'abc'})
    assert status == 400
    status, _ = await _http(http, port, 'POST', '/reviews/compact',
                            json={'cutoff': 'x'})
    assert status == 400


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
        '--group', 'qc-kill', '--worker-id', 'wkill',
        '--redis-url', 'redis://127.0.0.1:6399/0',
        '--sio-port', str(sio_port),
        '--control-port', str(control_port),
        '--ledger-dir', ledger_dir,
    ]
    return subprocess.Popen(
        cmd, cwd=repo_root, env=env,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT)


async def _submit_n(term, count, start=0):
    for i in range(start, start + count):
        ack = await term.client.call(
            'submit_review', {'i': i, 'note': f'意见-{i}'},
            namespace=term.namespace, timeout=10)
        assert ack['ok']
        assert ack['seq'] == i + 1


def test_sigkill_restart_preserves_ledger_and_export(tmp_path):
    """Real forced termination, then a brand-new process on the same dir."""
    sio_port = _free_port()
    control_port = _free_port()
    ledger_dir = str(tmp_path / 'ledger')

    proc = _spawn_worker_process(ledger_dir, sio_port, control_port)
    try:
        _wait_for_port(sio_port)

        async def phase_one():
            term = Terminal(
                'kill-term', f'http://127.0.0.1:{sio_port}', room='r')
            async with aiohttp.ClientSession() as session:
                await term.start()
                try:
                    await _submit_n(term, 12)
                    async with session.post(
                            f'http://127.0.0.1:{sio_port}/reviews/exports'
                            ) as resp:
                        credential = (await resp.json())['export']
                    # Page partway, leaving a persisted cursor behind.
                    async with session.get(
                            f"http://127.0.0.1:{sio_port}/reviews/"
                            f"exports/{credential['export_id']}/pages",
                            params={'token': credential['token'],
                                    'limit': 5}) as resp:
                        assert resp.status == 200
                        page = (await resp.json())['page']
                        assert [r['seq'] for r in page['records']] == \
                            list(range(1, 6))
                    async with session.post(
                            'http://127.0.0.1:'
                            f'{sio_port}/reviews/compact',
                            json={'cutoff': 8}) as resp:
                        assert resp.status == 200
                    return credential
                finally:
                    await term.stop()

        credential = asyncio.run(phase_one())

        # Hard kill: no graceful shutdown, no flush beyond the per-write
        # fsyncs that already happened before each terminal ack.
        proc.send_signal(signal.SIGKILL)
        proc.wait(timeout=10)
    finally:
        if proc.poll() is None:
            proc.kill()

    # Restart a completely new process against the same ledger directory.
    proc = _spawn_worker_process(ledger_dir, sio_port, control_port)
    try:
        _wait_for_port(sio_port)

        async def phase_two():
            term = Terminal(
                'kill-term-2', f'http://127.0.0.1:{sio_port}', room='r')
            async with aiohttp.ClientSession() as session:
                await term.start()
                try:
                    # 1. Previously confirmed opinions survived.
                    status, body = await _http(
                        session, sio_port, 'GET', '/reviews/status')
                    assert body['ledger']['last_seq'] == 12
                    assert body['ledger']['compaction_cutoff'] == 8

                    # 2. Export survives and resumes at its old cursor.
                    status, body = await _http(
                        session, sio_port, 'GET',
                        f"/reviews/exports/"
                        f"{credential['export_id']}/pages",
                        params={'token': credential['token'],
                                'limit': 100})
                    assert status == 200
                    page = body['page']
                    assert [r['seq'] for r in page['records']] == \
                        list(range(6, 13))
                    assert page['done'] is True
                    # Its pre-compaction range is intact, incl. seq <= 8.
                    status, body = await _http(
                        session, sio_port, 'GET',
                        f"/reviews/exports/"
                        f"{credential['export_id']}/pages",
                        params={'token': credential['token'],
                                'cursor': 1, 'limit': 100})
                    seqs = [r['seq'] for r in body['page']['records']]
                    assert seqs == list(range(1, 13))

                    # 3. New submissions continue the numbering cleanly.
                    for i in range(12, 15):
                        ack = await term.client.call(
                            'submit_review', {'i': i},
                            namespace=term.namespace, timeout=10)
                        assert ack['seq'] == i + 1

                    # 4. A new export only sees post-cutoff records.
                    fresh = await _open_export(session, sio_port)
                    assert fresh['first_seq'] == 9
                    assert fresh['last_seq'] == 15
                    status, body = await _http(
                        session, sio_port, 'GET',
                        f"/reviews/exports/{fresh['export_id']}/pages",
                        params={'token': fresh['token'], 'limit': 100})
                    assert [r['seq'] for r in
                            body['page']['records']] == \
                        list(range(9, 16))

                    # 5. Close both; history is reclaimed.
                    await _http(
                        session, sio_port, 'POST',
                        f"/reviews/exports/"
                        f"{credential['export_id']}/close",
                        json={'token': credential['token']})
                    status, body = await _http(
                        session, sio_port, 'POST',
                        f"/reviews/exports/{fresh['export_id']}/close",
                        json={'token': fresh['token']})
                    assert status == 200
                finally:
                    await term.stop()

        asyncio.run(phase_two())
    finally:
        if proc.poll() is None:
            proc.send_signal(signal.SIGTERM)
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
