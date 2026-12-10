"""Unit and durability tests for :class:`qc_migration.review_queue.ReviewQueue`.

These tests pin down the supervisor review-queue contract from the ticket:

* enqueue accepts only current-ledger, unorganized, never-queued numbers and
  the pending list exposes each number together with its original JSON;
* the queue keeps a private durable copy, so compaction and segment
  reclamation never remove a queued opinion's text or block adjudication;
* adjudication is a whole-batch commit keyed by a supervisor-chosen
  ``request_id``: all ids pending -> one receipt with per-item verdicts;
  any non-pending id -> the whole batch is rejected with no state change;
* an effective request replays to the identical receipt; the same request id
  with changed verdicts is explicitly rejected and changes nothing;
* concurrent overlapping batches have exactly one winner while the loser's
  unique ids stay pending; enqueue/compaction races serialize to one order;
* a hard-kill-style torn trailing journal frame is truncated on recovery:
  confirmed receipts survive and an unanswered batch is either fully decided
  or fully pending.
"""

import json
import os
import struct
import threading

import pytest

from qc_migration.review_ledger import ReviewLedger
from qc_migration.review_queue import (
    BatchNotPending,
    EnqueueRejected,
    ReceiptNotFound,
    RequestConflict,
    ReviewQueue,
    QueueValidationError,
    QUEUE_JOURNAL_NAME,
    normalize_verdict,
)


@pytest.fixture
def ledger(tmp_path):
    led = ReviewLedger(str(tmp_path / 'ledger'),
                        segment_max_bytes=64 * 1024)
    yield led
    led.close()


@pytest.fixture
def queue(ledger):
    return ReviewQueue(ledger)


def _seed(ledger, n, prefix='意见'):
    payloads = []
    for i in range(1, n + 1):
        payload = {'entry': f'QC-{i:03d}', 'note': f'{prefix}-{i}',
                   'values': [i, i * 2], 'ok': True}
        ledger.append(payload, sid=f'term-{i % 2}')
        payloads.append(payload)
    return payloads


def _decide(queue, request_id, pairs):
    """Convenience: pairs is a list of (seq, verdict)."""
    return queue.adjudicate(
        request_id, [{'id': seq, 'verdict': verdict}
                     for seq, verdict in pairs])


# ----------------------------------------------------------------------
# enqueue + listing
# ----------------------------------------------------------------------
def test_enqueue_and_list_exposes_id_and_original_json(ledger, queue):
    payloads = _seed(ledger, 3)
    result = queue.enqueue([1, 2, 3])
    assert result['count'] == 3
    assert [item['id'] for item in result['enqueued']] == [1, 2, 3]

    snapshot = queue.list_queue()
    assert snapshot['pending_count'] == 3
    assert snapshot['count'] == 3
    items = snapshot['items']
    assert [item['seq'] for item in items] == [1, 2, 3]
    for item, payload in zip(items, payloads):
        assert item['status'] == 'pending'
        # The original terminal JSON is available under every natural key.
        assert item['opinion'] == payload
        assert item['original_json'] == payload
        assert item['data'] == payload
        assert item['json'] == payload
        # The full ledger record (number + metadata + JSON) is retained too.
        assert item['original']['seq'] == item['id']
        assert item['original']['data'] == payload
        assert item['record'] == item['original']
        assert item['sid'] in ('term-0', 'term-1')
        assert item['enqueued_at']


def test_enqueue_accepts_string_ids_and_single_scalar(queue, ledger):
    _seed(ledger, 3)
    result = queue.enqueue(['1', '02'])
    assert [i['id'] for i in result['enqueued']] == [1, 2]
    assert queue.list_queue()['pending_count'] == 2
    # A bare scalar is accepted as one id.
    assert queue.enqueue(3)['count'] == 1
    assert [i['id'] for i in queue.list_queue()['items']] == [1, 2, 3]


def test_enqueue_rejects_unknown_and_duplicate(ledger, queue):
    _seed(ledger, 5)
    queue.enqueue([1, 2])

    # Unknown number (beyond the ledger watermark).
    with pytest.raises(EnqueueRejected) as exc:
        queue.enqueue([99])
    assert exc.value.rejected[0]['reason'] == 'unknown'
    # Nothing was added by the failed strict call.
    assert queue.list_queue()['pending_count'] == 2

    # Already queued (pending).
    with pytest.raises(EnqueueRejected) as exc:
        queue.enqueue([2])
    assert exc.value.rejected[0]['reason'] == 'already_queued'
    assert queue.list_queue()['pending_count'] == 2

    # An already decided id can never be re-enqueued.
    queue.adjudicate('R', [{'id': 1, 'verdict': '维持'}])
    with pytest.raises(EnqueueRejected) as exc:
        queue.enqueue([1])
    assert exc.value.rejected[0]['reason'] == 'already_decided'
    assert [i['id'] for i in queue.list_queue()['items']] == [2]


def test_compacted_id_is_ineligible(ledger, queue):
    _seed(ledger, 5)
    ledger.compact(3)
    with pytest.raises(EnqueueRejected) as exc:
        queue.enqueue([1])
    assert exc.value.rejected[0]['reason'] == 'organized'
    # seq 4 and 5 remain eligible.
    result = queue.enqueue([4, 5])
    assert result['count'] == 2


def test_non_strict_enqueue_reports_skips_and_adds_eligible(ledger, queue):
    _seed(ledger, 4)
    queue.enqueue([1])
    ledger.compact(2)
    result = queue.enqueue([1, 2, 3, 4], strict=False)
    added = {i['id'] for i in result['enqueued']}
    assert added == {3, 4}
    reasons = {s['id']: s['reason'] for s in result['skipped']}
    # 1 was already queued before compaction; 2 is organized.
    assert reasons[1] == 'already_queued'
    assert reasons[2] == 'organized'
    assert [i['id'] for i in queue.list_queue()['items']] == [1, 3, 4]


def test_enqueue_validates_ids(queue):
    with pytest.raises(QueueValidationError):
        queue.enqueue([])
    with pytest.raises(QueueValidationError):
        queue.enqueue([0])
    with pytest.raises(QueueValidationError):
        queue.enqueue(['not-a-number'])
    with pytest.raises(QueueValidationError):
        queue.enqueue([True])


def test_pending_list_is_a_complete_snapshot_with_revision(queue, ledger):
    _seed(ledger, 4)
    before = queue.list_queue()
    assert before['revision'] == 0 and before['items'] == []
    queue.enqueue([1, 2])
    snap1 = queue.list_queue()
    assert snap1['revision'] == 1 and snap1['pending_count'] == 2
    # Reads are stable snapshots.
    assert queue.list_queue()['items'] == snap1['items']


def test_list_filters_and_pagination(queue, ledger):
    _seed(ledger, 6)
    queue.enqueue([1, 2, 3, 4, 5, 6])
    _decide(queue, 'R', [(1, '维持'), (2, '退回重检')])

    pending = queue.list_queue(status='pending')
    assert [i['id'] for i in pending['items']] == [3, 4, 5, 6]
    decided = queue.list_queue(status='decided')
    assert [i['id'] for i in decided['items']] == [1, 2]
    assert decided['items'][0]['verdict'] == '维持'
    all_items = queue.list_queue(status='all')
    assert [i['id'] for i in all_items['items']] == list(range(1, 7))

    page = queue.list_queue(status='pending', limit=2)
    assert [i['id'] for i in page['items']] == [3, 4]
    assert page['next_cursor'] == 5 and page['done'] is False
    rest = queue.list_queue(status='pending', cursor=page['next_cursor'])
    assert [i['id'] for i in rest['items']] == [5, 6]
    assert rest['done'] is True

    with pytest.raises(QueueValidationError):
        queue.list_queue(status='bogus')


# ----------------------------------------------------------------------
# compaction independence
# ----------------------------------------------------------------------
def test_queued_original_survives_compaction_and_segment_reclaim(
        tmp_path):
    directory = str(tmp_path / 'ledger')
    led = ReviewLedger(directory, segment_max_bytes=4096)
    _seed(led, 60, prefix='压实')
    q = ReviewQueue(led)
    q.enqueue(list(range(1, 61)))
    # Open an export pinning nothing relevant after close; compact hard and
    # close no exports so history segments are swept and unlinked.
    compact_result = led.compact(55)
    assert compact_result['removed_segments']
    # No export is open: every surviving ledger segment starts above cutoff.
    status = led.status()
    assert all(seg['lo'] > 55 for seg in status['segments'])

    pending = q.list_queue(limit=10000)
    assert pending['pending_count'] == 60
    by_id = {item['id']: item for item in pending['items']}
    # The original JSON for compacted-away seq 1 is still fully present and
    # adjudicable from the queue's private copy.
    assert by_id[1]['opinion']['entry'] == 'QC-001'
    receipt, _ = q.adjudicate('after-compact',
                              [{'id': 1, 'verdict': '维持'},
                               {'id': 2, 'verdict': '退回重检'}])
    assert [d['id'] for d in receipt['decisions']] == [1, 2]
    assert {i['id'] for i in q.list_queue()['items']} == \
        set(range(3, 61))
    led.close()


def test_enqueue_and_compaction_are_linearizable(tmp_path):
    """Stress the shared lock: every outcome must be a valid total order."""
    directory = str(tmp_path / 'ledger')
    led = ReviewLedger(directory)
    _seed(led, 200)
    q = ReviewQueue(led)
    errors = []

    def enqueuer(start):
        try:
            for i in range(start, start + 20):
                try:
                    q.enqueue([i])
                except EnqueueRejected:
                    pass  # organized or already queued: both legal outcomes
        except Exception as exc:  # pragma: no cover
            errors.append(exc)

    def compactor():
        try:
            for cutoff in range(10, 201, 10):
                try:
                    led.compact(cutoff)
                except Exception:
                    pass
        except Exception as exc:  # pragma: no cover
            errors.append(exc)

    threads = [threading.Thread(target=enqueuer, args=(s,))
               for s in (1, 21, 41, 61, 81, 101, 121, 141, 161, 181)]
    cthread = threading.Thread(target=compactor)
    cthread.start()
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    cthread.join()
    assert not errors

    # Invariant: every queue item carries its original record and the list
    # length matches the queue counters.
    snapshot = q.list_queue(status='all', limit=100000)
    assert len(snapshot['items']) == q.status()['total_enqueued']
    for item in snapshot['items']:
        assert item['original']['seq'] == item['id']
        assert 'note' in item['opinion']

    # Reopen both and replay the journal: state must match exactly.
    led.close()
    led2 = ReviewLedger(directory)
    q2 = ReviewQueue(led2)
    assert q2.status()['total_enqueued'] == q.status()['total_enqueued']
    assert q2.status()['request_count'] == q.status()['request_count']
    assert {i['id'] for i in q2.list_queue(status='all', limit=100000)['items']} == \
        {i['id'] for i in snapshot['items']}
    led2.close()


# ----------------------------------------------------------------------
# adjudication atomicity / idempotency / conflicts
# ----------------------------------------------------------------------
def test_adjudicate_batch_applies_atomically_and_returns_receipt(queue,
                                                                ledger):
    _seed(ledger, 4)
    queue.enqueue([1, 2, 3, 4])
    receipt, replayed = _decide(queue, 'req-001', [
        (1, '维持'), (2, '退回重检'), (3, '维持')])
    assert replayed is False
    assert receipt['request_id'] == 'req-001'
    assert receipt['status'] == 'applied'
    assert receipt['count'] == 3
    assert [d['id'] for d in receipt['decisions']] == [1, 2, 3]
    assert [d['verdict'] for d in receipt['decisions']] == \
        ['维持', '退回重检', '维持']
    assert [d['verdict_code'] for d in receipt['decisions']] == \
        ['uphold', 'return_recheck', 'uphold']
    assert receipt['verdicts'] == {'1': '维持', '2': '退回重检', '3': '维持'}

    pending = [i['id'] for i in queue.list_queue()['items']]
    assert pending == [4]
    decided = {i['id']: i for i in queue.list_queue(status='all')['items']
               if i['status'] == 'decided'}
    assert decided[2]['verdict'] == '退回重检'
    assert decided[2]['request_id'] == 'req-001'

    # Receipt is retrievable directly.
    assert queue.get_receipt('req-001') == receipt
    assert [r['request_id'] for r in queue.list_receipts()] == ['req-001']
    with pytest.raises(ReceiptNotFound):
        queue.get_receipt('nope')


def test_batch_rejected_when_any_id_not_pending_changes_nothing(queue,
                                                                ledger):
    _seed(ledger, 5)
    queue.enqueue([1, 2, 3])
    _decide(queue, 'first', [(1, '维持')])  # 1 decided

    # Batch mixes a decided id, a pending id and a never-enqueued id.
    with pytest.raises(BatchNotPending) as exc:
        _decide(queue, 'bad-batch',
                [(1, '维持'), (2, '退回重检'), (9, '维持')])
    blocked = {(b['id'], b['reason']) for b in exc.value.blocked}
    assert (1, 'already_decided') in blocked
    assert (9, 'not_enqueued') in blocked
    assert exc.value.pending_ids == [2]

    # Whole batch did not apply: 2 and 3 remain pending, no receipt exists.
    assert [i['id'] for i in queue.list_queue()['items']] == [2, 3]
    with pytest.raises(ReceiptNotFound):
        queue.get_receipt('bad-batch')
    # The pending unique id can still be adjudicated on its own.
    receipt, _ = _decide(queue, 'retry-2', [(2, '退回重检')])
    assert receipt['count'] == 1
    assert [i['id'] for i in queue.list_queue()['items']] == [3]


def test_duplicate_ids_in_batch_are_validation_errors(queue, ledger):
    _seed(ledger, 3)
    queue.enqueue([1, 2])
    with pytest.raises(QueueValidationError):
        queue.adjudicate('dup', [
            {'id': 1, 'verdict': '维持'},
            {'id': 1, 'verdict': '退回重检'}])
    # Nothing changed.
    assert [i['id'] for i in queue.list_queue()['items']] == [1, 2]
    with pytest.raises(QueueValidationError):
        queue.adjudicate('empty', [])
    with pytest.raises(QueueValidationError):
        queue.adjudicate('bad-verdict', [{'id': 1, 'verdict': '胡说'}])
    with pytest.raises(QueueValidationError):
        queue.adjudicate('', [{'id': 1, 'verdict': '维持'}])


def test_idempotent_replay_returns_original_receipt(queue, ledger):
    _seed(ledger, 2)
    queue.enqueue([1, 2])
    first, _ = _decide(queue, 'idem', [(1, '维持'), (2, '退回重检')])

    # Same ids and verdicts, different accepted spelling/order of the map.
    second, replayed = queue.adjudicate(
        'idem', {2: 'recheck', 1: 'uphold'})
    assert replayed is True
    assert second == first  # the exact committed receipt is returned
    assert second['applied_at'] == first['applied_at']
    # State unchanged and no extra receipt.
    assert len(queue.list_receipts()) == 1
    assert queue.status()['decided_count'] == 2


def test_same_request_id_different_verdicts_is_conflict(queue, ledger):
    _seed(ledger, 2)
    queue.enqueue([1, 2])
    first, _ = _decide(queue, 'rid', [(1, '维持'), (2, '维持')])

    with pytest.raises(RequestConflict) as exc:
        _decide(queue, 'rid', [(1, '退回重检'), (2, '维持')])
    assert exc.value.request_id == 'rid'
    assert exc.value.stored_receipt == first

    # No state changed: the stored verdicts stand and the receipt is intact.
    stored = queue.get_receipt('rid')
    assert [d['verdict_code'] for d in stored['decisions']] == \
        ['uphold', 'uphold']
    decided = {i['id']: i for i in queue.list_queue(status='decided')['items']}
    assert decided[1]['verdict'] == '维持'
    assert decided[2]['verdict'] == '维持'
    # A retry with the original verdicts still returns the original receipt.
    replay, replayed = _decide(queue, 'rid', [(1, '维持'), (2, '维持')])
    assert replayed is True and replay == first


def test_verdict_aliases_normalize():
    assert normalize_verdict('维持')[0] == 'uphold'
    assert normalize_verdict('Uphold')[0] == 'uphold'
    assert normalize_verdict(' 退回重检 ')[0] == 'return_recheck'
    assert normalize_verdict('return-for-recheck')[1] == '退回重检'
    assert normalize_verdict('recheck')[0] == 'return_recheck'


# ----------------------------------------------------------------------
# concurrency: two supervisors, overlapping legal batches
# ----------------------------------------------------------------------
def test_concurrent_overlapping_batches_have_one_winner(queue, ledger):
    _seed(ledger, 5)
    queue.enqueue([1, 2, 3, 4, 5])
    outcomes = {}
    errors = []
    barrier = threading.Barrier(2)

    def batch_a():
        barrier.wait()
        try:
            receipt, _ = queue.adjudicate(
                'A', [{'id': 1, 'verdict': '维持'},
                      {'id': 2, 'verdict': '维持'}])
            outcomes['A'] = ('applied', receipt)
        except BatchNotPending as exc:
            outcomes['A'] = ('rejected', exc)
        except Exception as exc:  # pragma: no cover
            errors.append(exc)

    def batch_b():
        barrier.wait()
        try:
            receipt, _ = queue.adjudicate(
                'B', [{'id': 2, 'verdict': '退回重检'},
                      {'id': 3, 'verdict': '退回重检'}])
            outcomes['B'] = ('applied', receipt)
        except BatchNotPending as exc:
            outcomes['B'] = ('rejected', exc)
        except Exception as exc:  # pragma: no cover
            errors.append(exc)

    ta = threading.Thread(target=batch_a)
    tb = threading.Thread(target=batch_b)
    ta.start(); tb.start(); ta.join(); tb.join()
    assert not errors

    applied = [name for name, (status, _) in outcomes.items()
               if status == 'applied']
    rejected = [name for name, (status, _) in outcomes.items()
                if status == 'rejected']
    assert len(applied) == 1 and len(rejected) == 1
    winner = applied[0]
    loser = rejected[0]

    # The winner's whole batch is decided with its exact verdicts.
    receipt = outcomes[winner][1]
    decided = {i['id']: i for i in
               queue.list_queue(status='decided', limit=100)['items']}
    for decision in receipt['decisions']:
        assert decided[decision['id']]['request_id'] == winner
        assert decided[decision['id']]['verdict'] == decision['verdict']

    # The loser was rejected wholesale because of the shared id; its unique
    # id remains pending and can still be adjudicated.
    loser_blocked = outcomes[loser][1].blocked
    shared = 2
    assert any(b['id'] == shared for b in loser_blocked)
    unique_id = 3 if winner == 'A' else 1
    pending_ids = [i['id'] for i in queue.list_queue()['items']]
    assert unique_id in pending_ids
    assert 4 in pending_ids and 5 in pending_ids
    receipt2, _ = queue.adjudicate(
        'after-contention', [{'id': unique_id, 'verdict': '维持'}])
    assert receipt2['count'] == 1
    assert unique_id not in [i['id'] for i in queue.list_queue()['items']]

    # Both request ids are coherent on restart.
    queue.close()
    q2 = ReviewQueue(ledger)
    assert q2.get_receipt(winner)['request_id'] == winner
    with pytest.raises(ReceiptNotFound):
        q2.get_receipt(loser)


def test_many_concurrent_distinct_batches_all_apply(queue, ledger):
    _seed(ledger, 100)
    queue.enqueue(list(range(1, 101)))
    errors = []

    def worker(start):
        try:
            for seq in range(start, start + 10):
                queue.adjudicate(f'r-{seq}',
                                 [{'id': seq,
                                   'verdict': '维持' if seq % 2 else '退回重检'}])
        except Exception as exc:  # pragma: no cover
            errors.append(exc)

    threads = [threading.Thread(target=worker, args=(s,))
               for s in range(1, 101, 10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors
    assert queue.status()['decided_count'] == 100
    assert queue.list_queue()['items'] == []
    assert queue.status()['request_count'] == 100


# ----------------------------------------------------------------------
# crash recovery / torn writes
# ----------------------------------------------------------------------
def test_restart_replays_enqueue_and_receipts(tmp_path):
    directory = str(tmp_path / 'ledger')
    led = ReviewLedger(directory)
    _seed(led, 4)
    q = ReviewQueue(led)
    q.enqueue([1, 2, 3])
    q.adjudicate('R1', [{'id': 1, 'verdict': '维持'}])
    q.close(); led.close()

    led2 = ReviewLedger(directory)
    q2 = ReviewQueue(led2)
    snap = q2.list_queue()
    assert [i['id'] for i in snap['items']] == [2, 3]
    assert snap['items'][0]['opinion']['entry'] == 'QC-002'
    receipt = q2.get_receipt('R1')
    assert receipt['decisions'][0]['verdict'] == '维持'
    # The decided item stays out of the pending list and cannot re-enqueue.
    with pytest.raises(EnqueueRejected):
        q2.enqueue([1])
    q2.close(); led2.close()


@pytest.mark.parametrize('damage', ['partial_payload', 'partial_prefix',
                                   'garbage_tail'])
def test_torn_trailing_batch_frame_is_atomic_after_restart(tmp_path, damage):
    directory = str(tmp_path / 'ledger')
    led = ReviewLedger(directory)
    _seed(led, 6)
    q = ReviewQueue(led)
    q.enqueue([1, 2, 3, 4, 5, 6])
    q.adjudicate('CONFIRMED', [{'id': 1, 'verdict': '维持'},
                               {'id': 2, 'verdict': '退回重检'}])
    q.close(); led.close()

    journal = os.path.join(directory, QUEUE_JOURNAL_NAME)
    size_before = os.path.getsize(journal)
    batch_body = json.dumps({
        'type': 'decide', 'revision': 3, 'request_id': 'UNANSWERED',
        'receipt': {'request_id': 'UNANSWERED', 'count': 2, 'decisions': [
            {'id': 3, 'seq': 3, 'verdict': '维持',
             'verdict_code': 'uphold'},
            {'id': 4, 'seq': 4, 'verdict': '退回重检',
             'verdict_code': 'return_recheck'}]},
        'decisions': [{'seq': 3}, {'seq': 4}],
    }).encode('utf-8')
    with open(journal, 'ab') as fh:
        if damage == 'partial_payload':
            fh.write(struct.pack('>Q', len(batch_body)))
            fh.write(batch_body[: len(batch_body) // 3])
        elif damage == 'partial_prefix':
            fh.write(b'\x00\x00\x00\x00\x00')  # truncated 8-byte prefix
        else:
            fh.write(struct.pack('>Q', len(batch_body)))
            fh.write(b'not-json-at-all{{{')
        fh.flush()
        os.fsync(fh.fileno())

    # Recovery must repair the tail.
    led2 = ReviewLedger(directory)
    q2 = ReviewQueue(led2)
    assert os.path.getsize(journal) < size_before + len(batch_body) + 8
    # Previously confirmed receipt survives...
    assert q2.get_receipt('CONFIRMED')['count'] == 2
    # ...and the unanswered batch is entirely absent: 3,4 still pending.
    pending = [i['id'] for i in q2.list_queue()['items']]
    assert pending == [3, 4, 5, 6]
    with pytest.raises(ReceiptNotFound):
        q2.get_receipt('UNANSWERED')

    # The supervisor retries the original request: one complete receipt and
    # the whole batch decides.
    receipt, replayed = q2.adjudicate(
        'UNANSWERED', [{'id': 3, 'verdict': '维持'},
                       {'id': 4, 'verdict': '退回重检'}])
    assert replayed is False
    assert [d['id'] for d in receipt['decisions']] == [3, 4]
    assert [i['id'] for i in q2.list_queue()['items']] == [5, 6]

    # Retrying the confirmed request still returns its original receipt.
    old, old_replay = q2.adjudicate(
        'CONFIRMED', [{'id': 1, 'verdict': '维持'},
                      {'id': 2, 'verdict': '退回重检'}])
    assert old_replay is True
    assert old['request_id'] == 'CONFIRMED'
    q2.close(); led2.close()


def test_journal_survives_worker_style_kill_between_frames(tmp_path):
    """Full frames already fsynced are all adopted on a fresh instance."""
    directory = str(tmp_path / 'ledger')
    led = ReviewLedger(directory)
    _seed(led, 3)
    q = ReviewQueue(led)
    q.enqueue([1, 2, 3])
    q.adjudicate('B1', [{'id': 1, 'verdict': '维持'}])
    q.adjudicate('B2', [{'id': 2, 'verdict': '维持'}])
    # Simulate SIGKILL without close(): drop object references and reopen.
    del q, led
    led2 = ReviewLedger(directory)
    q2 = ReviewQueue(led2)
    assert [r['request_id'] for r in q2.list_receipts()] == ['B1', 'B2']
    assert [i['id'] for i in q2.list_queue()['items']] == [3]
    q2.close(); led2.close()


def test_queue_journal_is_ignored_by_ledger_recovery(tmp_path):
    """The queue file must not be treated as an orphan segment."""
    directory = str(tmp_path / 'ledger')
    led = ReviewLedger(directory)
    _seed(led, 2)
    q = ReviewQueue(led)
    q.enqueue([1, 2])
    q.close(); led.close()
    names = os.listdir(directory)
    assert QUEUE_JOURNAL_NAME in names
    # A fresh ledger recovery leaves the journal untouched and usable.
    led2 = ReviewLedger(directory)
    q2 = ReviewQueue(led2)
    assert q2.status()['total_enqueued'] == 2
    assert QUEUE_JOURNAL_NAME in os.listdir(directory)
    led2.close()
