"""Unit and durability tests for :class:`qc_migration.review_events`.

The tests cover the subscription guarantees from the ticket:

* station-ordered, gap-free change events: one per committed opinion (with
  the opinion number and original JSON) and one per committed adjudication
  batch (with the complete receipt); replayed ruling requests add none;
* named subscriptions with independent, durable acknowledgement watermarks;
  unacknowledged events re-read with unchanged identifiers, across restarts;
* subscriptions only see business committed after they opened;
* compaction never removes events an offline subscription can still read:
  the ledger retains the referenced segments until every subscription has
  acknowledged past them;
* crash recovery: torn journal tails are truncated, a committed operation
  whose event never reached disk is re-journaled exactly once, and
  confirmed watermarks survive;
* the disk budget: ~40 MiB of incompressible opinions with one offline
  subscription stays under 48 MiB of ledger + subscription files after the
  first half is organized away.
"""

import base64
import json
import os
import struct
import threading

import pytest

from qc_migration.review_events import (
    EVENTS_JOURNAL_NAME,
    SUBSCRIPTIONS_STATE_NAME,
    ReviewEventStore,
    SubscriptionNotFound,
    SubscriptionValidationError,
)
from qc_migration.review_ledger import ReviewLedger
from qc_migration.review_queue import ReviewQueue

MI = 1024 * 1024


@pytest.fixture
def stack(tmp_path):
    """A ledger + queue + event store on one directory."""
    directory = str(tmp_path / 'ledger')
    ledger = ReviewLedger(directory, segment_max_bytes=64 * 1024)
    queue = ReviewQueue(ledger)
    store = ReviewEventStore(ledger, queue)
    yield Simple(directory, ledger, queue, store)
    ledger.close()


class Simple:
    def __init__(self, directory, ledger, queue, store):
        self.directory = directory
        self.ledger = ledger
        self.queue = queue
        self.store = store


def _reopen(directory, segment_max_bytes=64 * 1024):
    """Simulate a worker restart on the same directory."""
    ledger = ReviewLedger(directory, segment_max_bytes=segment_max_bytes)
    queue = ReviewQueue(ledger)
    store = ReviewEventStore(ledger, queue)
    return ledger, queue, store


def _read_all(store, name, page_size=7):
    """Drain every unacknowledged event of a subscription, page by page."""
    events = []
    after = None
    while True:
        page = store.read_events(name, after=after, limit=page_size)
        events.extend(page['events'])
        if page['done']:
            return events
        after = page['next']


def _adjudicate(queue, request_id, *pairs):
    return queue.adjudicate(
        request_id, [{'id': seq, 'verdict': verdict}
                     for seq, verdict in pairs])


# ----------------------------------------------------------------------
# event content and ordering
# ----------------------------------------------------------------------
def test_events_follow_station_order_and_content(stack):
    stack.store.open_subscription('audit-1')
    stack.ledger.append({'case': 'QC-1', 'reading': 1.5}, sid='t1')
    stack.ledger.append({'case': 'QC-2'}, sid='t2')
    stack.queue.enqueue([1, 2])
    receipt, replayed = _adjudicate(stack.queue, 'req-1',
                                    (1, '维持'), (2, '退回重检'))
    assert not replayed
    stack.ledger.append({'case': 'QC-3'}, sid='t1')

    events = _read_all(stack.store, 'audit-1')
    assert [e['event_id'] for e in events] == [1, 2, 3, 4]
    assert [e['type'] for e in events] == [
        'opinion', 'opinion', 'ruling', 'opinion']
    # Opinion events carry the number and the original JSON.
    assert events[0]['seq'] == 1
    assert events[0]['data'] == {'case': 'QC-1', 'reading': 1.5}
    assert events[0]['record']['sid'] == 't1'
    assert events[1]['data'] == {'case': 'QC-2'}
    assert events[3]['seq'] == 3
    # One event for the whole batch, carrying the complete receipt.
    assert events[2]['request_id'] == 'req-1'
    assert events[2]['receipt'] == receipt
    assert events[2]['receipt']['count'] == 2
    assert [d['seq'] for d in events[2]['receipt']['decisions']] == [1, 2]


def test_subscription_sees_only_post_open_business(stack):
    stack.ledger.append({'case': 'before'}, sid='t1')
    stack.queue.enqueue([1])
    _adjudicate(stack.queue, 'req-before', (1, '维持'))

    stack.store.open_subscription('audit-1')
    assert _read_all(stack.store, 'audit-1') == []

    stack.ledger.append({'case': 'after'}, sid='t1')
    stack.queue.enqueue([2])
    _adjudicate(stack.queue, 'req-after', (2, '维持'))
    events = _read_all(stack.store, 'audit-1')
    assert [e['type'] for e in events] == ['opinion', 'ruling']
    assert events[0]['data'] == {'case': 'after'}
    assert events[1]['request_id'] == 'req-after'


def test_business_predating_the_store_is_not_journaled(tmp_path):
    directory = str(tmp_path / 'ledger')
    ledger = ReviewLedger(directory)
    queue = ReviewQueue(ledger)
    for i in range(3):
        ledger.append({'i': i})
    queue.enqueue([1])
    _adjudicate(queue, 'req-old', (1, '维持'))

    # The store starts now: nothing historical may appear, and the crash
    # repair must not invent events for the pre-store business either.
    store = ReviewEventStore(ledger, queue)
    store.open_subscription('audit-1')
    assert _read_all(store, 'audit-1') == []

    ledger.close()
    ledger, queue, store = _reopen(directory, segment_max_bytes=(
        4 * 1024 * 1024))
    store.open_subscription('audit-2')
    assert _read_all(store, 'audit-2') == []
    ledger.append({'i': 3})
    events = _read_all(store, 'audit-2')
    assert [e['seq'] for e in events] == [4]
    ledger.close()


def test_replayed_and_conflicting_rulings_produce_no_new_events(stack):
    stack.store.open_subscription('audit-1')
    stack.ledger.append({'case': 'QC-1'})
    stack.ledger.append({'case': 'QC-2'})
    stack.queue.enqueue([1, 2])
    _adjudicate(stack.queue, 'req-1', (1, '维持'), (2, '退回重检'))
    high = stack.store.status()['high_watermark']

    # Idempotent replay: same request id, same verdicts.
    receipt, replayed = _adjudicate(stack.queue, 'req-1',
                                    (1, '维持'), (2, '退回重检'))
    assert replayed
    assert stack.store.status()['high_watermark'] == high

    # Conflicting reuse of the request id is rejected and journals nothing.
    from qc_migration.review_queue import RequestConflict
    with pytest.raises(RequestConflict):
        _adjudicate(stack.queue, 'req-1', (1, '退回重检'), (2, '维持'))
    assert stack.store.status()['high_watermark'] == high

    # A rejected batch (not pending) journals nothing either.
    from qc_migration.review_queue import BatchNotPending
    with pytest.raises(BatchNotPending):
        _adjudicate(stack.queue, 'req-2', (1, '维持'))
    assert stack.store.status()['high_watermark'] == high


# ----------------------------------------------------------------------
# acknowledgement semantics
# ----------------------------------------------------------------------
def test_ack_progress_is_independent_and_resumable(stack):
    stack.store.open_subscription('audit-1')
    stack.store.open_subscription('audit-2')
    for i in range(10):
        stack.ledger.append({'i': i})

    # audit-1 confirms a contiguous prefix; audit-2 is untouched.
    result = stack.store.acknowledge('audit-1', 6)
    assert result['ack'] == 6 and result['previous_ack'] == 0
    assert result['advanced'] is True

    page = stack.store.read_events('audit-1')
    assert [e['event_id'] for e in page['events']] == [7, 8, 9, 10]
    page = stack.store.read_events('audit-2')
    assert [e['event_id'] for e in page['events']] == list(range(1, 11))

    # Re-reading the unacknowledged tail returns identical identifiers.
    again = stack.store.read_events('audit-1')
    assert [e['event_id'] for e in again['events']] == [7, 8, 9, 10]

    # Confirming an already-covered id is a no-op, not an error.
    noop = stack.store.acknowledge('audit-1', 3)
    assert noop['ack'] == 6 and noop['advanced'] is False

    # The two subscriptions advance independently.
    stack.store.acknowledge('audit-2', 10)
    assert stack.store.get_subscription('audit-1')['ack'] == 6
    assert stack.store.get_subscription('audit-2')['ack'] == 10
    assert stack.store.read_events('audit-2')['events'] == []


def test_ack_beyond_high_watermark_is_rejected(stack):
    stack.store.open_subscription('audit-1')
    stack.ledger.append({'i': 1})
    with pytest.raises(SubscriptionValidationError):
        stack.store.acknowledge('audit-1', 5)
    assert stack.store.get_subscription('audit-1')['ack'] == 0


def test_open_is_idempotent_and_keeps_progress(stack):
    first = stack.store.open_subscription('audit-1')
    assert first['created'] is True
    stack.ledger.append({'i': 1})
    stack.store.acknowledge('audit-1', 1)

    reopened = stack.store.open_subscription('audit-1')
    assert reopened['created'] is False
    assert reopened['subscription']['ack'] == 1
    assert reopened['subscription']['start'] == 1

    other = stack.store.open_subscription('audit-2')
    assert other['created'] is True
    assert other['subscription']['ack'] == 1  # starts at the current tail
    assert stack.store.get_subscription('audit-1')['ack'] == 1


def test_unknown_subscription_raises(stack):
    with pytest.raises(SubscriptionNotFound):
        stack.store.read_events('nope')
    with pytest.raises(SubscriptionNotFound):
        stack.store.acknowledge('nope', 1)
    with pytest.raises(SubscriptionNotFound):
        stack.store.get_subscription('nope')
    with pytest.raises(SubscriptionValidationError):
        stack.store.open_subscription('   ')


def test_explicit_cursor_can_reread_unacked_window_only(stack):
    stack.store.open_subscription('audit-1')
    for i in range(6):
        stack.ledger.append({'i': i})
    stack.store.acknowledge('audit-1', 2)
    # An explicit cursor below the ack is clamped to the ack.
    page = stack.store.read_events('audit-1', after=1)
    assert [e['event_id'] for e in page['events']] == [3, 4, 5, 6]
    # A cursor inside the unacked window re-reads from there.
    page = stack.store.read_events('audit-1', after=4)
    assert [e['event_id'] for e in page['events']] == [5, 6]


def test_concurrent_appends_produce_contiguous_events(stack):
    stack.store.open_subscription('audit-1')
    errors = []

    def submit(i):
        try:
            stack.ledger.append({'i': i})
        except Exception as exc:  # pragma: no cover
            errors.append(exc)

    threads = [threading.Thread(target=submit, args=(i,)) for i in range(40)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert not errors
    events = _read_all(stack.store, 'audit-1')
    assert [e['event_id'] for e in events] == list(range(1, 41))
    # Every journaled opinion event resolves to its ledger record.
    assert sorted(e['seq'] for e in events) == list(range(1, 41))


# ----------------------------------------------------------------------
# restart durability
# ----------------------------------------------------------------------
def test_restart_preserves_events_progress_and_order(stack):
    stack.store.open_subscription('audit-1')
    stack.store.open_subscription('audit-2')
    for i in range(5):
        stack.ledger.append({'i': i}, sid=f't{i}')
    stack.queue.enqueue([2, 3])
    _adjudicate(stack.queue, 'req-1', (2, '维持'), (3, '退回重检'))
    stack.ledger.append({'i': 5})
    stack.store.acknowledge('audit-1', 4)
    stack.ledger.close()

    ledger, queue, store = _reopen(stack.directory)
    # Watermarks and the journal survived; identifiers are unchanged.
    assert store.get_subscription('audit-1')['ack'] == 4
    assert store.get_subscription('audit-2')['ack'] == 0
    events = _read_all(store, 'audit-2')
    assert [e['event_id'] for e in events] == list(range(1, 8))
    assert [e['type'] for e in events] == [
        'opinion'] * 5 + ['ruling', 'opinion']
    assert events[5]['receipt']['request_id'] == 'req-1'
    resumed = _read_all(store, 'audit-1')
    assert [e['event_id'] for e in resumed] == [5, 6, 7]

    # Business, compaction and catch-up all continue after the restart.
    ledger.append({'i': 6})
    ledger.compact(3)
    stack2 = store.read_events('audit-1')
    assert stack2['events'][-1]['seq'] == 7
    ledger.close()


def test_torn_event_journal_tail_is_truncated(stack):
    stack.store.open_subscription('audit-1')
    for i in range(4):
        stack.ledger.append({'i': i})
    stack.ledger.close()

    # A kill mid-write leaves a partial trailing frame behind.
    journal = os.path.join(stack.directory, EVENTS_JOURNAL_NAME)
    with open(journal, 'ab') as fh:
        body = json.dumps({'type': 'opinion', 'event': 5, 'seq': 5}).encode()
        fh.write(struct.pack('>Q', len(body)))
        fh.write(body[:7])
        fh.flush()
        os.fsync(fh.fileno())

    ledger, queue, store = _reopen(stack.directory)
    assert store.status()['high_watermark'] == 4
    events = _read_all(store, 'audit-1')
    assert [e['event_id'] for e in events] == [1, 2, 3, 4]
    # The station keeps journaling after the repair.
    ledger.append({'i': 4})
    assert _read_all(store, 'audit-1')[-1]['event_id'] == 5
    ledger.close()


def test_recovery_rejournals_opinion_event_lost_to_a_kill(stack):
    stack.store.open_subscription('audit-1')
    stack.ledger.append({'i': 1})
    # Simulate a kill between the durable ledger commit and the event
    # journal append: the record is on disk, its event is not.
    stack.ledger._event_listener = None
    stack.ledger.append({'i': 2, 'note': '丢失的事件'})
    stack.ledger.close()

    ledger, queue, store = _reopen(stack.directory)
    events = _read_all(store, 'audit-1')
    assert [e['event_id'] for e in events] == [1, 2]
    assert [e['seq'] for e in events] == [1, 2]
    assert events[1]['data'] == {'i': 2, 'note': '丢失的事件'}
    assert events[1].get('repaired') is True
    # The repair is stable: another restart does not duplicate the event.
    ledger.close()
    ledger, queue, store = _reopen(stack.directory)
    assert store.status()['high_watermark'] == 2
    ledger.close()


def test_recovery_rejournals_ruling_event_lost_to_a_kill(stack):
    stack.store.open_subscription('audit-1')
    stack.ledger.append({'i': 1})
    stack.queue.enqueue([1])
    stack.queue._event_listener = None
    receipt, _ = _adjudicate(stack.queue, 'req-lost', (1, '维持'))
    stack.ledger.close()

    ledger, queue, store = _reopen(stack.directory)
    events = _read_all(store, 'audit-1')
    assert [e['type'] for e in events] == ['opinion', 'ruling']
    assert events[1]['request_id'] == 'req-lost'
    assert events[1]['receipt'] == receipt
    assert events[1].get('repaired') is True
    # Replaying the request still produces no further event.
    ledger.close()
    ledger, queue, store = _reopen(stack.directory)
    assert store.status()['high_watermark'] == 2
    ledger.close()


def test_confirmed_ack_survives_an_interrupted_state_commit(stack):
    stack.store.open_subscription('audit-1')
    for i in range(3):
        stack.ledger.append({'i': i})
    stack.store.acknowledge('audit-1', 2)
    # A crashed commit can only leave the tmp file behind; the committed
    # state stays the last complete one.
    tmp = os.path.join(stack.directory, SUBSCRIPTIONS_STATE_NAME + '.tmp')
    with open(tmp, 'w') as fh:
        fh.write('{"subscriptions": {"audit-1": {"ack":')
    stack.ledger.close()

    ledger, queue, store = _reopen(stack.directory)
    assert not os.path.exists(tmp)
    assert store.get_subscription('audit-1')['ack'] == 2
    assert [e['event_id'] for e in _read_all(store, 'audit-1')] == [3]
    ledger.close()


# ----------------------------------------------------------------------
# compaction and retention
# ----------------------------------------------------------------------
def test_compaction_keeps_offline_subscription_catchable(stack):
    stack.store.open_subscription('audit-online')
    stack.store.open_subscription('audit-offline')
    for i in range(30):
        stack.ledger.append({'i': i, 'pad': 'p' * 1000})
    stack.queue.enqueue([5, 6])
    _adjudicate(stack.queue, 'req-1', (5, '维持'), (6, '退回重检'))

    # The online program keeps up; the offline one never reads.
    online = _read_all(stack.store, 'audit-online')
    stack.store.acknowledge('audit-online', online[-1]['event_id'])

    stack.ledger.compact(20)
    # New exports only see the tail...
    fresh = stack.ledger.open_export()
    assert fresh['first_seq'] == 21
    stack.ledger.close_export(fresh['export_id'], fresh['token'])
    # ...but the offline subscription still catches up on everything, in
    # the original order, with the original JSON of organized-away opinions.
    events = _read_all(stack.store, 'audit-offline')
    assert [e['event_id'] for e in events] == list(range(1, 32))
    assert events[4]['seq'] == 5
    assert events[4]['data'] == {'i': 4, 'pad': 'p' * 1000}
    assert events[30]['type'] == 'ruling'
    assert events[30]['receipt']['request_id'] == 'req-1'

    # Once the offline program confirms, the organized history is reclaimed.
    result = stack.store.acknowledge('audit-offline', events[-1]['event_id'])
    assert result['reclaimed_segments']
    assert stack.ledger.disk_bytes() < 200 * 1024


def test_export_snapshot_range_unchanged_by_subscription_retention(stack):
    stack.store.open_subscription('audit-1')
    for i in range(20):
        stack.ledger.append({'i': i})
    export = stack.ledger.open_export()
    stack.ledger.compact(15)
    # The pre-compaction export keeps its full original range even though
    # the subscription also pins the history.
    records = []
    cursor = None
    while True:
        page = stack.ledger.read_page(export['export_id'], export['token'],
                                      limit=6, cursor=cursor)
        records.extend(page['records'])
        if page['done']:
            break
        cursor = page['next_cursor']
    assert [r['seq'] for r in records] == list(range(1, 21))
    stack.ledger.close_export(export['export_id'], export['token'])
    # The subscription's own visible range is intact too.
    assert len(_read_all(stack.store, 'audit-1')) == 20


def test_40mib_opinions_offline_subscription_stays_within_48mib(tmp_path):
    """The ticket's scale scenario: ~40 MiB of incompressible opinions, two
    subscriptions (one offline), a few small rulings, then the supervisor
    organizes the first half away.  The offline program must still catch up
    on every event while ledger + subscription files stay <= 48 MiB."""
    directory = str(tmp_path / 'ledger')
    ledger = ReviewLedger(directory, segment_max_bytes=4 * MI)
    queue = ReviewQueue(ledger)
    store = ReviewEventStore(ledger, queue)
    store.open_subscription('audit-online')
    store.open_subscription('audit-offline')

    target = 40 * MI
    written = 0
    n = 0
    while written < target:
        blob = base64.b64encode(os.urandom(60 * 1024)).decode()
        ledger.append({'case': n, 'blob': blob})
        written += len(blob)
        n += 1
    assert ledger.disk_bytes() >= 40 * MI  # genuinely hard-to-compress data

    # The supervisor rules on a few (small) opinions.
    queue.enqueue([1, 2, 3])
    _adjudicate(queue, 'req-1', (1, '维持'), (2, '退回重检'))
    _adjudicate(queue, 'req-2', (3, '维持'))

    # An export opened before the compaction keeps its original range.
    pre_export = ledger.open_export()

    # The online program reads and confirms everything so far.
    online_events = _read_all(store, 'audit-online', page_size=64)
    assert len(online_events) == n + 2
    store.acknowledge('audit-online', online_events[-1]['event_id'])

    # The supervisor organizes the first half of the opinions.
    cutoff = n // 2
    ledger.compact(cutoff)

    # The budget: everything on disk (ledger segments, queue journal,
    # events journal, subscription state) stays within 48 MiB.
    total = ledger.disk_bytes()
    assert total <= 48 * MI, f'budget violated: {total} bytes'

    # The offline subscription still catches up on *every* event, in the
    # original station order, with the original JSON of every opinion --
    # including the organized-away first half.
    events = _read_all(store, 'audit-offline', page_size=64)
    assert len(events) == n + 2
    assert [e['event_id'] for e in events] == list(range(1, n + 3))
    opinion_events = [e for e in events if e['type'] == 'opinion']
    ruling_events = [e for e in events if e['type'] == 'ruling']
    assert [e['seq'] for e in opinion_events] == list(range(1, n + 1))
    assert opinion_events[0]['data']['case'] == 0
    # The original JSON round-trips verbatim (60 KiB -> 81920 base64 chars).
    assert len(opinion_events[0]['data']['blob']) == 81920
    assert [e['request_id'] for e in ruling_events] == ['req-1', 'req-2']
    assert ruling_events[0]['receipt']['count'] == 2

    # A newly opened export only sees the unorganized tail.
    fresh = ledger.open_export()
    assert fresh['first_seq'] == cutoff + 1
    assert fresh['count'] == n - cutoff
    ledger.close_export(fresh['export_id'], fresh['token'])

    # The pre-compaction export still reads its full original range.
    page = ledger.read_page(pre_export['export_id'], pre_export['token'],
                            limit=3, cursor=1)
    assert [r['seq'] for r in page['records']] == [1, 2, 3]
    ledger.close_export(pre_export['export_id'], pre_export['token'])

    # Once the offline program confirms everything, the organized history
    # is physically reclaimed and the footprint collapses to the live tail.
    result = store.acknowledge('audit-offline', events[-1]['event_id'])
    assert result['reclaimed_segments']
    final = ledger.disk_bytes()
    assert final <= 48 * MI
    assert final < 30 * MI  # roughly the unorganized second half
    ledger.close()
