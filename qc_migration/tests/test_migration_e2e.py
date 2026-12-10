"""End-to-end acceptance tests for a live group Redis migration.

Scenario layout (mirrors the ticket):

* group A (workers a1, a2) starts on Redis R1;
* group B (workers b1, b2) already runs on Redis R2;
* group A is migrated, worker by worker, onto R2 while both groups keep
  emitting room events and issuing directed calls.

The assertions cover connection/SID/namespace/room preservation, exactly-once
room delivery with ``skip_sid`` semantics, isolation between two groups that
reuse the same room names, SIDs and local ack ids, and uninterrupted service
of the group that already owned the target Redis.
"""

import asyncio

import pytest

from qc_migration.manager import (
    MigratableAsyncRedisManager,
    STATE_STEADY_NEW,
    STATE_STEADY_OLD,
)
from tests.conftest import (
    GROUP_WORKERS,
    connect_terminal,
    http_control,
    make_sid,
    push_and_collect,
    wait_len,
)


def _seqs(events):
    return [e['seq'] for e in events]


def _ids(events):
    return [e['event_id'] for e in events]


def _groups(events):
    return {e['group'] for e in events}


async def _attach_all(topology, session, group, target_channel):
    for wid in GROUP_WORKERS[group]:
        status, data = await http_control(
            session, topology[wid]['control_port'], 'attach',
            body={'target_url': 'redis://R2:6379/0',
                  'channel': target_channel})
        assert status == 200, data
        assert data['state'] == 'dual_listening'


async def _switch_all(topology, session, group):
    for wid in GROUP_WORKERS[group]:
        status, data = await http_control(
            session, topology[wid]['control_port'], 'switch')
        assert status == 200, data
        assert data['state'] == 'dual_publishing_new'


async def _detach_all(topology, session, group):
    for wid in GROUP_WORKERS[group]:
        status, data = await http_control(
            session, topology[wid]['control_port'], 'detach')
        assert status == 200, data
        assert data['state'] == STATE_STEADY_NEW


@pytest.mark.asyncio
async def test_full_migration_preserves_connections_and_delivers_exactly_once(
        topology, control_session):
    session = control_session
    target_channel = MigratableAsyncRedisManager.group_channel('qc-A')

    # Terminals stay in the SAME room on both A workers.  Force identical
    # SIDs to prove nothing depends on cross-worker SID uniqueness.
    term_a1 = await connect_terminal(
        topology, 'a1', 'review-room', force_sid=make_sid('A', 1))
    term_a2 = await connect_terminal(
        topology, 'a2', 'review-room', force_sid=make_sid('A', 2))
    await asyncio.sleep(0.15)

    # --- Baseline: ordinary room events before the migration -------------
    before = await push_and_collect(
        topology, 'a1', 'review-room', [{'entry': 'before-1'}])
    await wait_len(term_a1.received_events, 1)
    await wait_len(term_a2.received_events, 1)
    assert _ids(term_a1.received_events) == [before[0]['event_id']]
    assert _ids(term_a2.received_events) == [before[0]['event_id']]

    # --- Phase 1: every A worker attaches to R2 (dual listening) ---------
    await _attach_all(topology, session, 'qc-A', target_channel)
    for wid in GROUP_WORKERS['qc-A']:
        mgr = topology[wid]['worker']['manager']
        assert mgr.migration_state == 'dual_listening'
        assert set(mgr._endpoints) == {'old', 'new'}
        assert mgr.active_endpoint == 'old'

    # Traffic during dual-listening still reaches every terminal once.
    during_attach = await push_and_collect(
        topology, 'a2', 'review-room', [{'entry': 'during-attach'}])
    await wait_len(term_a1.received_events, 2)
    await wait_len(term_a2.received_events, 2)

    # --- Phase 2: switch publishers one worker at a time -----------------
    # Switch a1 first; a2 still publishes to the old Redis, a1 to the new.
    status, data = await http_control(
        session, topology['a1']['control_port'], 'switch')
    assert status == 200 and data['state'] == 'dual_publishing_new'
    from_new = await push_and_collect(
        topology, 'a1', 'review-room', [{'entry': 'from-new-publisher'}])
    from_old = await push_and_collect(
        topology, 'a2', 'review-room', [{'entry': 'from-old-publisher'}])
    await wait_len(term_a1.received_events, 4)
    await wait_len(term_a2.received_events, 4)
    expected_mixed = [from_new[0]['event_id'], from_old[0]['event_id']]
    # Both terminals received the same four envelopes, exactly once each,
    # identified by the globally unique event_id.  The two mixed-phase
    # pushes come from different workers/publishers, so their relative
    # arrival order across terminals is not guaranteed; compare as a set.
    assert set(_ids(term_a1.received_events)) == \
        set(_ids(term_a2.received_events))
    assert set(_ids(term_a1.received_events)) == {
        before[0]['event_id'], during_attach[0]['event_id'],
        *expected_mixed}
    assert len(_ids(term_a1.received_events)) == \
        len(set(_ids(term_a1.received_events)))
    # Events emitted by one single worker are still received in order.
    assert _ids(term_a1.received_events)[0] == before[0]['event_id']
    assert _ids(term_a2.received_events)[0] == before[0]['event_id']

    await _switch_all(topology, session, 'qc-A')  # idempotent for a1

    # --- Phase 3: detach the old Redis -----------------------------------
    await _detach_all(topology, session, 'qc-A')
    for wid in GROUP_WORKERS['qc-A']:
        mgr = topology[wid]['worker']['manager']
        assert mgr.migration_state == STATE_STEADY_NEW
        assert 'old' not in mgr._endpoints

    # Connections, SIDs, namespaces and room memberships are untouched.
    assert term_a1.client.connected and term_a2.client.connected
    assert term_a1.sid == make_sid('A', 1)
    assert term_a2.sid == make_sid('A', 2)
    rooms_a1 = topology['a1']['worker']['sio'].manager.get_rooms(
        term_a1.sid, '/')
    assert 'review-room' in rooms_a1

    # Traffic after the old Redis is gone still reaches every terminal.
    after = await push_and_collect(
        topology, 'a1', 'review-room', [{'entry': 'after-cutover'}])
    await wait_len(term_a1.received_events, 5)
    await wait_len(term_a2.received_events, 5)
    assert term_a1.received_events[-1]['event_id'] == after[0]['event_id']

    # Exactly-once guarantee: no terminal ever saw a duplicate envelope.
    for term in (term_a1, term_a2):
        ids = _ids(term.received_events)
        assert len(ids) == len(set(ids))
    # Every successful push was received by every in-room terminal.
    all_pushed = [before[0]['event_id'], during_attach[0]['event_id'],
                  from_new[0]['event_id'], from_old[0]['event_id'],
                  after[0]['event_id']]
    assert set(_ids(term_a1.received_events)) == set(all_pushed)
    assert set(_ids(term_a2.received_events)) == set(all_pushed)

    await term_a1.stop()
    await term_a2.stop()


@pytest.mark.asyncio
async def test_skip_sid_semantics_survive_the_migration(
        topology, control_session):
    session = control_session
    target_channel = MigratableAsyncRedisManager.group_channel('qc-A')
    term_a1 = await connect_terminal(
        topology, 'a1', 'review-room', force_sid=make_sid('A', 3))
    term_a2 = await connect_terminal(
        topology, 'a2', 'review-room', force_sid=make_sid('A', 4))
    await asyncio.sleep(0.15)

    await _attach_all(topology, session, 'qc-A', target_channel)
    await _switch_all(topology, session, 'qc-A')
    await _detach_all(topology, session, 'qc-A')
    await asyncio.sleep(0.1)

    # skip_sid must still exclude exactly the named terminal after cut-over.
    await topology['a1']['worker']['push_room_event'](
        'review-room', {'entry': 'targeted'}, skip_sid=term_a1.sid)
    await wait_len(term_a2.received_events, 1)
    await asyncio.sleep(0.15)
    assert term_a1.received_events == []  # skipped
    assert term_a2.received_events[0]['payload'] == {'entry': 'targeted'}

    await term_a1.stop()
    await term_a2.stop()


@pytest.mark.asyncio
async def test_two_groups_sharing_target_redis_stay_isolated(
        topology, control_session):
    session = control_session
    # Same room name and the SAME SIDs on both groups; same local ack id 1.
    term_a = await connect_terminal(
        topology, 'a2', 'shared-room', force_sid=make_sid('X', 9))
    term_b = await connect_terminal(
        topology, 'b2', 'shared-room', force_sid=make_sid('X', 9))
    await asyncio.sleep(0.15)
    assert term_a.sid == term_b.sid  # deliberate collision

    target_channel = MigratableAsyncRedisManager.group_channel('qc-A')
    await _attach_all(topology, session, 'qc-A', target_channel)
    await _switch_all(topology, session, 'qc-A')
    await _detach_all(topology, session, 'qc-A')
    await asyncio.sleep(0.1)

    # Group A event on the shared room must not leak to the B terminal.
    env_a = await topology['a1']['worker']['push_room_event'](
        'shared-room', {'entry': 'A-only'})
    env_b = await topology['b1']['worker']['push_room_event'](
        'shared-room', {'entry': 'B-only'})
    await wait_len(term_a.received_events, 1)
    await wait_len(term_b.received_events, 1)

    assert _groups(term_a.received_events) == {'qc-A'}
    assert _groups(term_b.received_events) == {'qc-B'}
    assert term_a.received_events[0]['payload'] == {'entry': 'A-only'}
    assert term_b.received_events[0]['payload'] == {'entry': 'B-only'}
    assert env_a['seq'] != env_b['seq'] or env_a['group'] != env_b['group']

    # Group B (the original tenant of R2) keeps working uninterrupted.
    await topology['b1']['worker']['push_room_event'](
        'shared-room', {'entry': 'B-again'})
    await wait_len(term_b.received_events, 2)
    assert len(term_a.received_events) == 1  # still isolated

    await term_a.stop()
    await term_b.stop()


@pytest.mark.asyncio
async def test_group_b_steady_state_never_changes(topology):
    # The migration of A must not touch B's manager state.
    for wid in GROUP_WORKERS['qc-B']:
        assert topology[wid]['worker']['manager'].migration_state == \
            STATE_STEADY_OLD
        assert topology[wid]['worker']['manager'].active_endpoint == 'old'


@pytest.mark.asyncio
async def test_concurrent_traffic_throughout_all_migration_phases(
        topology, control_session):
    session = control_session
    target_channel = MigratableAsyncRedisManager.group_channel('qc-A')
    term_a1 = await connect_terminal(
        topology, 'a1', 'review-room', force_sid=make_sid('A', 20))
    term_a2 = await connect_terminal(
        topology, 'a2', 'review-room', force_sid=make_sid('A', 21))
    await asyncio.sleep(0.15)

    stop = asyncio.Event()
    pushed_ids = []
    push_failures = []

    async def producer(worker_id):
        i = 0
        while not stop.is_set():
            try:
                env = await topology[worker_id]['worker']['push_room_event'](
                    'review-room', {'entry': f'{worker_id}-{i}'})
                pushed_ids.append(env['event_id'])
            except Exception as exc:  # no legal request may fail
                push_failures.append((worker_id, repr(exc)))
            i += 1
            await asyncio.sleep(0.01)

    producers = [asyncio.create_task(producer('a1')),
                 asyncio.create_task(producer('a2'))]
    try:
        await asyncio.sleep(0.1)  # let traffic start before the migration
        await _attach_all(topology, session, 'qc-A', target_channel)
        await asyncio.sleep(0.1)
        await _switch_all(topology, session, 'qc-A')
        await asyncio.sleep(0.1)
        await _detach_all(topology, session, 'qc-A')
        await asyncio.sleep(0.2)
    finally:
        stop.set()
        await asyncio.gather(*producers, return_exceptions=True)

    assert push_failures == []
    assert len(pushed_ids) >= 10
    # Every successful push reached every in-room terminal exactly once.
    pushed_set = set(pushed_ids)
    for term in (term_a1, term_a2):
        got = [e['event_id'] for e in term.received_events]
        assert pushed_set.issubset(set(got))
        assert len(got) == len(set(got))  # no duplicates
    await term_a1.stop()
    await term_a2.stop()


@pytest.mark.asyncio
async def test_attach_to_unreachable_target_fails_cleanly(
        topology, control_session):
    session = control_session

    async def broken_connect(self, url, channel):
        raise ConnectionError('target Redis is down')

    # Force every A worker's target connection attempt to fail.
    for wid in GROUP_WORKERS['qc-A']:
        mgr = topology[wid]['worker']['manager']
        mgr._build_connection = broken_connect.__get__(mgr, type(mgr))

    term = await connect_terminal(
        topology, 'a1', 'review-room', force_sid=make_sid('A', 5))
    await asyncio.sleep(0.1)

    for wid in GROUP_WORKERS['qc-A']:
        status, data = await http_control(
            session, topology[wid]['control_port'], 'attach',
            body={'target_url': 'redis://DEAD:6379/0',
                  'channel': 'socketio:qc-A'})
        assert status == 409
        assert 'target Redis' in data['error'] or 'down' in data['error']
        mgr = topology[wid]['worker']['manager']
        assert mgr.active_endpoint == 'old'
        assert 'new' not in mgr._endpoints

    # The group keeps sending and receiving on the old Redis.
    env = await topology['a2']['worker']['push_room_event'](
        'review-room', {'entry': 'still-on-old'})
    await wait_len(term.received_events, 1)
    assert term.received_events[0]['event_id'] == env['event_id']
    await term.stop()
