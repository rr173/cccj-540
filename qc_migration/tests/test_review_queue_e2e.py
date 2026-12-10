"""End-to-end tests for the supervisor review queue through a real worker.

These tests stand up the actual Socket.IO worker (fakeredis backing store),
drive terminals over real WebSocket connections and drive the supervisor over
the real aiohttp HTTP routes.  They cover the ticket's end-to-end guarantees:

* enqueue by ledger number, pending list with number + original JSON over
  HTTP, including after compaction removed the opinion from new exports;
* idempotent batch adjudication keyed by a supervisor request id, conflict
  rejection on changed verdicts and whole-batch rejection when any id is not
  pending;
* two concurrent supervisors submitting overlapping legal batches: exactly
  one batch takes effect and the loser's unique ids stay adjudicatable;
* a real OS-level ``SIGKILL`` plus a hand-injected torn trailing journal
  frame: confirmed receipts survive, the interrupted batch is all-pending
  after restart, retrying its request returns one complete receipt, the
  pinned export resumes and new opinions/batches keep working.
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

from qc_migration.terminal import Terminal
from qc_migration.worker import create_worker
from qc_migration.review_queue import QUEUE_JOURNAL_NAME

VENV_PY = sys.executable

PAYLOADS = [
    {'entry': 'QC-001', 'verdict': 'disputed', 'note': '质检意见 ✓ 维持候选'},
    {'entry': 'QC-002', 'verdict': 'disputed', 'evidence': [1, 2, 3],
     'note': '退回候选'},
    {'entry': 'QC-003', 'verdict': 'disputed', 'nested': {'a': [True, None]}},
    {'entry': 'QC-004', 'verdict': 'disputed', 'note': '四号意见'},
    {'entry': 'QC-005', 'verdict': 'disputed', 'note': '五号意见'},
    {'entry': 'QC-006', 'verdict': 'disputed', 'note': '六号意见'},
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


@pytest_asyncio.fixture
async def worker(tmp_path):
    sio_port = _free_port()
    control_port = _free_port()
    fake = _FakeRedis()
    ledger_dir = str(tmp_path / 'ledger')
    w = create_worker(
        group='qc-queue', worker_id='wq',
        redis_url='redis://fake:6379/0', channel='socketio-queue',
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


async def _submit_n_terms(port, payloads, name='qterm'):
    term = Terminal(name, f'http://127.0.0.1:{port}', room='rq')
    await term.start()
    try:
        for i, payload in enumerate(payloads, start=1):
            ack = await term.client.call('submit_review', payload,
                                         namespace=term.namespace, timeout=10)
            assert ack['ok'] and ack['seq'] == i, ack
    finally:
        await term.stop()


async def _enqueue(session, port, ids, path='/reviews/queue/enqueue',
                   **extra):
    body = {'ids': ids, **extra}
    return await _http(session, port, 'POST', path, json=body)


async def _adjudicate(session, port, request_id, decisions,
                      path='/reviews/queue/adjudicate'):
    return await _http(session, port, 'POST', path,
                       json={'request_id': request_id,
                             'decisions': decisions})


@pytest.mark.asyncio
async def test_queue_full_lifecycle_over_http(worker, http):
    port = worker['sio_port']
    await _submit_n_terms(port, PAYLOADS[:4])

    # Empty pending list is a clean complete snapshot.
    status, body = await _http(http, port, 'GET', '/reviews/queue')
    assert status == 200, body
    assert body['items'] == [] and body['count'] == 0
    assert body['queue']['pending_count'] == 0

    # Enqueue by number; the response and the list both carry id + raw JSON.
    status, body = await _enqueue(http, port, [1, 2, 3, 4])
    assert status == 200, body
    assert body['count'] == 4
    assert [i['id'] for i in body['enqueued']] == [1, 2, 3, 4]
    assert body['enqueued'][0]['opinion'] == PAYLOADS[0]
    assert body['enqueued'][1]['original']['data'] == PAYLOADS[1]

    status, body = await _http(http, port, 'GET', '/reviews/queue')
    assert status == 200
    items = body['items']
    assert [i['id'] for i in items] == [1, 2, 3, 4]
    assert [i['original_json'] for i in items] == PAYLOADS[:4]
    # The nested/unicode payload round-trips through HTTP JSON.
    assert items[0]['original_json']['note'] == PAYLOADS[0]['note']
    assert items[2]['original_json'] == PAYLOADS[2]

    # First legal batch: ids 1,2 with the two canonical verdicts.
    decisions = [
        {'id': 1, 'verdict': '维持'},
        {'id': 2, 'verdict': '退回重检'},
    ]
    status, body = await _adjudicate(http, port, 'req-e2e-1', decisions)
    assert status == 200, body
    receipt = body['receipt']
    assert receipt['request_id'] == 'req-e2e-1'
    assert [d['id'] for d in receipt['decisions']] == [1, 2]
    assert [d['verdict'] for d in receipt['decisions']] == \
        ['维持', '退回重检']
    assert body['request_id'] == 'req-e2e-1'

    # Decided items leave the pending list.
    status, body = await _http(http, port, 'GET', '/reviews/queue')
    assert [i['id'] for i in body['items']] == [3, 4]

    # Idempotent retry with the same request and the same verdicts returns
    # the original receipt (and is flagged as a replay).
    status, replay = await _adjudicate(http, port, 'req-e2e-1', decisions)
    assert status == 200, replay
    assert replay['replayed'] is True
    assert replay['receipt'] == receipt

    # Same request id, changed verdict -> explicit 409, no state change.
    changed = [
        {'id': 1, 'verdict': '退回重检'},
        {'id': 2, 'verdict': '退回重检'},
    ]
    status, conflict = await _adjudicate(http, port, 'req-e2e-1', changed)
    assert status == 409, conflict
    assert conflict['error'] == 'request_id_conflict'
    assert conflict['request_id'] == 'req-e2e-1'
    status, body = await _http(http, port, 'GET',
                               '/reviews/queue/requests/req-e2e-1')
    assert status == 200
    assert [d['verdict'] for d in body['receipt']['decisions']] == \
        ['维持', '退回重检']

    # A batch mixing a pending id with an unknown id is rejected wholesale.
    status, rejected = await _adjudicate(http, port, 'req-bad', [
        {'id': 3, 'verdict': '维持'},
        {'id': 99, 'verdict': '维持'}])
    assert status == 409, rejected
    assert rejected['error'] == 'batch_not_pending'
    assert {b['id'] for b in rejected['blocked']} == {99}
    # 3 is still pending and the bad request has no receipt.
    status, body = await _http(http, port, 'GET', '/reviews/queue')
    assert [i['id'] for i in body['items']] == [3, 4]
    status, _ = await _http(http, port, 'GET',
                            '/reviews/queue/requests/req-bad')
    assert status == 404

    # Re-enqueueing a decided id is refused.
    status, body = await _enqueue(http, port, [1])
    assert status == 409, body
    assert body['error'] == 'enqueue_rejected'
    assert body['rejected'][0]['reason'] == 'already_decided'

    # Finish the remaining pending ids with a map-style body and English
    # verdict codes through the /decide alias.
    status, body = await _http(
        http, port, 'POST', '/reviews/queue/decide',
        json={'requestId': 'req-e2e-2',
              'verdicts': {'3': 'uphold', '4': 'recheck'}})
    assert status == 200, body
    assert body['replayed'] is False
    codes = {d['id']: d['verdict_code'] for d in body['receipt']['decisions']}
    assert codes == {3: 'uphold', 4: 'return_recheck'}

    status, body = await _http(http, port, 'GET', '/reviews/queue')
    assert body['items'] == [] and body['count'] == 0
    status, body = await _http(http, port, 'GET',
                               '/reviews/queue/requests')
    assert status == 200
    assert {r['request_id'] for r in body['receipts']} == \
        {'req-e2e-1', 'req-e2e-2'}

    # The combined status endpoint now carries queue counters.
    status, body = await _http(http, port, 'GET', '/reviews/status')
    assert status == 200
    assert body['queue']['pending_count'] == 0
    assert body['queue']['decided_count'] == 4
    assert body['ledger']['last_seq'] == 4


@pytest.mark.asyncio
async def test_queue_keeps_originals_through_compaction_and_export(
        worker, http):
    port = worker['sio_port']
    await _submit_n_terms(port, PAYLOADS, name='qterm-compact')

    # Open and pin an export before anything is organized.
    status, body = await _http(http, port, 'POST', '/reviews/exports')
    assert status == 200, body
    export = body['export']
    assert (export['first_seq'], export['last_seq']) == (1, 6)

    # Enqueue everything, then organize seq <= 4.
    status, body = await _enqueue(http, port, [1, 2, 3, 4, 5, 6])
    assert status == 200, body
    status, body = await _http(http, port, 'POST', '/reviews/compact',
                               json={'cutoff': 4})
    assert status == 200, body

    # A fresh export only sees 5..6 ...
    status, fresh_body = await _http(http, port, 'POST', '/reviews/exports')
    assert status == 200
    fresh = fresh_body['export']
    assert (fresh['first_seq'], fresh['last_seq']) == (5, 6)

    # ...but the queue still lists all six originals, including seq 1..4
    # that compaction moved out of new exports and (eventually) off disk.
    status, body = await _http(http, port, 'GET', '/reviews/queue')
    assert status == 200
    items = {i['id']: i for i in body['items']}
    assert sorted(items) == [1, 2, 3, 4, 5, 6]
    assert items[1]['original_json'] == PAYLOADS[0]
    assert items[4]['original_json'] == PAYLOADS[3]

    # The pinned original export still reads the complete pre-compaction
    # range through HTTP pagination.
    seen = []
    cursor = 1
    while True:
        status, page_body = await _http(
            http, port, 'GET',
            f"/reviews/exports/{export['export_id']}/pages",
            params={'token': export['token'], 'cursor': cursor,
                    'limit': 2})
        assert status == 200, page_body
        page = page_body['page']
        seen.extend(r['seq'] for r in page['records'])
        if page['done']:
            break
        cursor = page['next_cursor']
    assert seen == list(range(1, 7))

    # Adjudicate ids 1 and 2 from the queue despite their segments being
    # history; the receipt is complete.
    status, body = await _adjudicate(http, port, 'compact-batch', [
        {'id': 1, 'verdict': '维持'},
        {'id': 2, 'verdict': '退回重检'}])
    assert status == 200, body
    assert [d['id'] for d in body['receipt']['decisions']] == [1, 2]
    status, body = await _http(http, port, 'GET', '/reviews/queue')
    assert [i['id'] for i in body['items']] == [3, 4, 5, 6]

    # Closing the pinned export lets the ledger reclaim history segments;
    # the queue copies remain untouched and adjudicatable.
    status, _ = await _http(
        http, port, 'POST',
        f"/reviews/exports/{export['export_id']}/close",
        json={'token': export['token']})
    assert status == 200
    status, _ = await _http(
        http, port, 'POST',
        f"/reviews/exports/{fresh['export_id']}/close",
        json={'token': fresh['token']})
    assert status == 200
    status, body = await _http(http, port, 'GET', '/reviews/queue')
    assert {i['id'] for i in body['items']} == {3, 4, 5, 6}
    status, body = await _adjudicate(http, port, 'after-reclaim', [
        {'id': 3, 'verdict': '维持'}])
    assert status == 200, body

    # Terminals keep submitting throughout; numbering stays gap-free and
    # the new opinion is enqueueable.
    term = Terminal('qterm-after', f'http://127.0.0.1:{port}', room='rq')
    await term.start()
    try:
        ack = await term.client.call('submit_review', {'i': 6},
                                     namespace=term.namespace, timeout=10)
        assert ack['seq'] == 7
    finally:
        await term.stop()
    status, body = await _enqueue(http, port, [7])
    assert status == 200, body
    assert body['enqueued'][0]['opinion'] == {'i': 6}


@pytest.mark.asyncio
async def test_route_aliases_and_alternative_body_shapes(worker, http):
    port = worker['sio_port']
    await _submit_n_terms(port, PAYLOADS[:2], name='qterm-alias')

    # Alternative prefix + alternative id field name.
    status, body = await _http(
        http, port, 'POST', '/reviews/review-queue/enqueue',
        json={'seqs': ['1', '2']})
    assert status == 200, body
    assert [i['id'] for i in body['enqueued']] == [1, 2]

    # Top-level pending alias reads the same snapshot.
    status, body = await _http(http, port, 'GET', '/reviews/pending')
    assert status == 200
    assert [i['id'] for i in body['items']] == [1, 2]

    # POST to the collection root dispatches on the body shape; the map
    # verdict form with a camel-case request id is accepted.
    status, body = await _http(
        http, port, 'POST', '/reviews/queue',
        json={'requestId': 'alias-rid',
              'verdicts': {'1': 'uphold', '2': 'recheck'}})
    assert status == 200, body
    assert body['replayed'] is False
    codes = {d['id']: d['verdict_code'] for d in body['receipt']['decisions']}
    assert codes == {1: 'uphold', 2: 'return_recheck'}

    # The underscore prefix and the singular receipt alias both retrieve it.
    status, body = await _http(
        http, port, 'GET',
        '/reviews/review_queue/receipt/alias-rid')
    assert status == 200, body
    assert body['receipt']['request_id'] == 'alias-rid'

    # The top-level /reviews/adjudicate alias replays the original receipt.
    status, body = await _http(
        http, port, 'POST', '/reviews/adjudicate',
        json={'request_id': 'alias-rid',
              'decisions': [{'id': 1, 'verdict': '维持'},
                            {'id': 2, 'verdict': '退回重检'}]})
    assert status == 200, body
    assert body['replayed'] is True
    assert [d['verdict'] for d in body['receipt']['decisions']] == \
        ['uphold', 'recheck']  # original raw spellings are echoed

    status, body = await _http(http, port, 'GET', '/reviews/queue/status')
    assert status == 200
    assert body['queue']['pending_count'] == 0
    assert body['queue']['decided_count'] == 2


@pytest.mark.asyncio
async def test_two_supervisors_concurrent_overlapping_batches(worker, http):
    port = worker['sio_port']
    await _submit_n_terms(port, PAYLOADS[:5], name='qterm-conc')
    status, body = await _enqueue(http, port, [1, 2, 3, 4, 5])
    assert status == 200, body

    async def submit(rid, pairs):
        return await _adjudicate(
            http, port, rid,
            [{'id': sid, 'verdict': verdict} for sid, verdict in pairs])

    (status_a, body_a), (status_b, body_b) = await asyncio.gather(
        submit('supervisor-A', [(1, '维持'), (2, '维持')]),
        submit('supervisor-B', [(2, '退回重检'), (3, '退回重检')]))

    outcomes = sorted([(status_a, body_a), (status_b, body_b)])
    applied = [o for o in outcomes if o[0] == 200]
    rejected = [o for o in outcomes if o[0] == 409]
    assert len(applied) == 1, outcomes
    assert len(rejected) == 1, outcomes
    loser_body = rejected[0][1]
    assert loser_body['error'] == 'batch_not_pending'
    assert any(b['id'] == 2 and b['reason'] == 'already_decided'
               for b in loser_body['blocked'])

    winner_body = applied[0][1]
    winner_rid = winner_body['request_id']
    winner_ids = {d['id'] for d in winner_body['receipt']['decisions']}
    assert winner_ids in ({1, 2}, {2, 3})

    # The shared id 2 carries exactly the winner's verdict; the loser's
    # unique id (3 if A won, 1 if B won) is still pending and adjudicatable.
    status, body = await _http(http, port, 'GET', '/reviews/queue')
    pending_ids = [i['id'] for i in body['items']]
    if winner_rid == 'supervisor-A':
        assert pending_ids == [3, 4, 5]
        unique_id = 3
        assert body['items'][0]['id'] == 3
    else:
        assert pending_ids == [1, 4, 5]
        unique_id = 1

    status, body = await _adjudicate(http, port, 'unique-after-contention', [
        {'id': unique_id, 'verdict': '维持'}])
    assert status == 200, body
    status, body = await _http(http, port, 'GET', '/reviews/queue')
    assert [i['id'] for i in body['items']] == [4, 5]

    # The loser request never became a receipt; the winner replays cleanly.
    loser_rid = 'supervisor-B' if winner_rid == 'supervisor-A' \
        else 'supervisor-A'
    status, _ = await _http(http, port, 'GET',
                             f'/reviews/queue/requests/{loser_rid}')
    assert status == 404
    status, replay = await _adjudicate(
        http, port, winner_rid,
        winner_body['receipt']['decisions'])
    assert status == 200 and replay['replayed'] is True


# ----------------------------------------------------------------------
# real process + SIGKILL + torn journal frame
# ----------------------------------------------------------------------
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


def _spawn_worker_process(ledger_dir, sio_port, control_port, log_path=None):
    repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    env = dict(os.environ)
    env['PYTHONPATH'] = repo_root + os.pathsep + env.get('PYTHONPATH', '')
    cmd = [
        VENV_PY, '-I', '-m', 'qc_migration.worker',
        '--group', 'qc-kill-queue', '--worker-id', 'wqkill',
        '--redis-url', 'redis://127.0.0.1:6399/0',
        '--sio-port', str(sio_port),
        '--control-port', str(control_port),
        '--ledger-dir', ledger_dir,
    ]
    if log_path is not None:
        log_fh = open(log_path, 'wb')
        return subprocess.Popen(
            cmd, cwd=repo_root, env=env,
            stdout=log_fh, stderr=subprocess.STDOUT)
    return subprocess.Popen(
        cmd, cwd=repo_root, env=env,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT)


def _inject_torn_batch_frame(ledger_dir, request_id='R2'):
    """Append a length-prefixed decide frame whose payload is cut mid-write."""
    journal = os.path.join(ledger_dir, QUEUE_JOURNAL_NAME)
    body = json.dumps({
        'type': 'decide', 'revision': 3, 'request_id': request_id,
        'receipt': {
            'request_id': request_id, 'status': 'applied', 'count': 2,
            'applied_at': '2026-01-01T00:00:00+00:00',
            'decisions': [
                {'id': 3, 'seq': 3, 'verdict': '维持',
                 'verdict_code': 'uphold',
                 'verdict_label': '维持'},
                {'id': 4, 'seq': 4, 'verdict': '退回重检',
                 'verdict_code': 'return_recheck',
                 'verdict_label': '退回重检'}]},
        'decisions': [{'seq': 3}, {'seq': 4}],
    }).encode('utf-8')
    with open(journal, 'ab') as fh:
        fh.write(struct.pack('>Q', len(body)))
        fh.write(body[: len(body) // 4])  # partial payload: torn write
        fh.flush()
        os.fsync(fh.fileno())


def test_sigkill_torn_queue_batch_recovery(tmp_path):
    sio_port = _free_port()
    control_port = _free_port()
    ledger_dir = str(tmp_path / 'ledger')

    proc = _spawn_worker_process(
        ledger_dir, sio_port, control_port,
        log_path=str(tmp_path / 'worker-phase1.log'))
    try:
        _wait_for_port(sio_port)

        async def phase_one():
            term = Terminal('qkill-term',
                            f'http://127.0.0.1:{sio_port}', room='rq')
            async with aiohttp.ClientSession() as session:
                await term.start()
                try:
                    for i, payload in enumerate(PAYLOADS, start=1):
                        ack = await term.client.call(
                            'submit_review', payload,
                            namespace=term.namespace, timeout=10)
                        assert ack['seq'] == i
                    # Pin export [1,6], page only the first three so the
                    # persisted resume cursor is 4.
                    async with session.post(
                            f'http://127.0.0.1:{sio_port}/reviews/exports'
                            ) as resp:
                        credential = (await resp.json())['export']
                    async with session.get(
                            f'http://127.0.0.1:{sio_port}/reviews/'
                            f'exports/{credential["export_id"]}/pages',
                            params={'token': credential['token'],
                                    'limit': 3}) as resp:
                        page = (await resp.json())['page']
                        assert [r['seq'] for r in page['records']] == [1, 2, 3]
                        assert page['next_cursor'] == 4
                    # Enqueue all six while every opinion is unorganized...
                    async with session.post(
                            f'http://127.0.0.1:{sio_port}/reviews/queue/'
                            f'enqueue', json={'ids': [1, 2, 3, 4, 5, 6]}
                            ) as resp:
                        assert resp.status == 200, await resp.text()
                    # ...confirm one batch R1 before death...
                    async with session.post(
                            f'http://127.0.0.1:{sio_port}/reviews/queue/'
                            f'adjudicate',
                            json={'request_id': 'R1',
                                  'decisions': [
                                      {'id': 1, 'verdict': '维持'},
                                      {'id': 2, 'verdict': '退回重检'}]}) as resp:
                        assert resp.status == 200
                        r1 = (await resp.json())['receipt']
                    # ...and only then organize the first three; the open
                    # export pins them and the queue keeps its own copies.
                    async with session.post(
                            f'http://127.0.0.1:{sio_port}/reviews/compact',
                            json={'cutoff': 3}) as resp:
                        assert resp.status == 200
                    return credential, r1
                finally:
                    await term.stop()

        credential, r1_receipt = asyncio.run(phase_one())

        proc.send_signal(signal.SIGKILL)
        proc.wait(timeout=10)
    finally:
        if proc.poll() is None:
            proc.kill()

    # Simulate the worker's final batch save landing only partially.
    _inject_torn_batch_frame(ledger_dir)

    proc = _spawn_worker_process(
        ledger_dir, sio_port, control_port,
        log_path=str(tmp_path / 'worker-phase2.log'))
    try:
        _wait_for_port(sio_port)

        async def phase_two():
            term = Terminal('qkill-term-2',
                            f'http://127.0.0.1:{sio_port}', room='rq')
            async with aiohttp.ClientSession() as session:
                await term.start()
                try:
                    # 1. Ledger + compaction survived.
                    status, body = await _http(
                        session, sio_port, 'GET', '/reviews/status')
                    assert body['ledger']['last_seq'] == 6
                    assert body['ledger']['compaction_cutoff'] == 3

                    # 2. The torn R2 batch is entirely absent: 3,4 still
                    # pending with their original JSON; 5,6 too.
                    status, body = await _http(
                        session, sio_port, 'GET', '/reviews/queue')
                    assert status == 200, body
                    pending = body['items']
                    assert [i['id'] for i in pending] == [3, 4, 5, 6]
                    by_id = {i['id']: i for i in pending}
                    assert by_id[3]['original_json'] == PAYLOADS[2]
                    assert by_id[4]['original_json'] == PAYLOADS[3]

                    # 3. Previously confirmed receipt R1 is retrievable and
                    # replays to the exact original receipt.
                    status, body = await _http(
                        session, sio_port, 'GET',
                        '/reviews/queue/requests/R1')
                    assert status == 200, body
                    assert body['receipt'] == r1_receipt
                    status, replay = await _adjudicate(
                        session, sio_port, 'R1', [
                            {'id': 1, 'verdict': '维持'},
                            {'id': 2, 'verdict': '退回重检'}])
                    assert status == 200
                    assert replay['replayed'] is True
                    assert replay['receipt'] == r1_receipt

                    # Changed verdicts on R1 are still refused.
                    status, conflict = await _adjudicate(
                        session, sio_port, 'R1', [
                            {'id': 1, 'verdict': '退回重检'},
                            {'id': 2, 'verdict': '退回重检'}])
                    assert status == 409
                    assert conflict['error'] == 'request_id_conflict'

                    # 4. Retry the interrupted original request R2: one
                    # complete receipt, whole batch now decided.
                    status, r2 = await _adjudicate(
                        session, sio_port, 'R2', [
                            {'id': 3, 'verdict': '维持'},
                            {'id': 4, 'verdict': '退回重检'}])
                    assert status == 200, r2
                    assert r2['replayed'] is False
                    assert [d['id'] for d in r2['receipt']['decisions']] == \
                        [3, 4]
                    assert [d['verdict'] for d in
                            r2['receipt']['decisions']] == \
                        ['维持', '退回重检']
                    status, body = await _http(
                        session, sio_port, 'GET', '/reviews/queue')
                    assert [i['id'] for i in body['items']] == [5, 6]

                    # 5. The pinned export resumes at its persisted cursor
                    # (4) and an explicit cursor reads the full snapshot.
                    status, body = await _http(
                        session, sio_port, 'GET',
                        f"/reviews/exports/{credential['export_id']}/pages",
                        params={'token': credential['token'], 'limit': 100})
                    assert status == 200, body
                    page = body['page']
                    assert [r['seq'] for r in page['records']] == [4, 5, 6]
                    assert page['done'] is True
                    status, body = await _http(
                        session, sio_port, 'GET',
                        f"/reviews/exports/{credential['export_id']}/pages",
                        params={'token': credential['token'],
                                'cursor': 1, 'limit': 100})
                    assert [r['seq'] for r in body['page']['records']] == \
                        list(range(1, 7))

                    # 6. New opinions keep the numbering and new batches run.
                    for i in range(6, 9):
                        ack = await term.client.call(
                            'submit_review', {'i': i, 'fresh': True},
                            namespace=term.namespace, timeout=10)
                        assert ack['seq'] == i + 1
                    status, body = await _enqueue(
                        session, sio_port, [7, 8])
                    assert status == 200, body
                    status, r3 = await _adjudicate(
                        session, sio_port, 'R3', [
                            {'id': 7, 'verdict': '维持'},
                            {'id': 8, 'verdict': '维持'}])
                    assert status == 200, r3
                    status, body = await _http(
                        session, sio_port, 'GET', '/reviews/queue')
                    assert [i['id'] for i in body['items']] == [5, 6]
                    status, body = await _http(
                        session, sio_port, 'GET', '/reviews/queue/status')
                    assert body['queue']['pending_count'] == 2
                    assert body['queue']['decided_count'] == 6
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
