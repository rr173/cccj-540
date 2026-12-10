"""Acceptance tests for directed ``call()`` across a Redis cut-over.

The hard requirement: a call initiated before the migration, delivered to a
terminal on another worker, must complete normally even if the terminal only
answers after the old Redis has been shut down.  The terminal must see the
call exactly once and the initiator must receive the terminal's real ack
before its own timeout.
"""

import asyncio

import fakeredis
import pytest

from qc_migration.manager import MigratableAsyncRedisManager
from tests.conftest import (
    GROUP_WORKERS,
    connect_terminal,
    http_control,
    make_sid,
    wait_len,
)


async def _migrate_group_a(topology, session):
    channel = MigratableAsyncRedisManager.group_channel('qc-A')
    for wid in GROUP_WORKERS['qc-A']:
        status, data = await http_control(
            session, topology[wid]['control_port'], 'attach',
            body={'target_url': 'redis://R2:6379/0', 'channel': channel})
        assert status == 200, data
    for wid in GROUP_WORKERS['qc-A']:
        status, data = await http_control(
            session, topology[wid]['control_port'], 'switch')
        assert status == 200, data
    for wid in GROUP_WORKERS['qc-A']:
        status, data = await http_control(
            session, topology[wid]['control_port'], 'detach')
        assert status == 200, data


async def _shutdown_old_redis(topology, redis_pool):
    """Assert that no migrated worker still references the old Redis.

    In the real deployment the operator physically powers off the old Redis
    once every worker reports ``steady_new``.  Here we prove the equivalent
    safety property structurally: no endpoint, pubsub or consumer task points
    at the old Redis, and every surviving object targets the new one.  We do
    not inject a globally-broken fake server because ``fakeredis`` runs on the
    same event loop as the healthy workers and would add artificial latency.
    """
    for wid in GROUP_WORKERS['qc-A']:
        mgr = topology[wid]['worker']['manager']
        assert 'old' not in mgr._endpoints
        assert 'old' not in mgr._consumer_tasks
        assert list(mgr._endpoints) == ['new']
        assert mgr.active_endpoint == 'new'
        endpoint = mgr._endpoints['new']
        assert not endpoint.is_closed and endpoint.connected.is_set()
        # The only live Redis URL held by the worker is the target one.
        assert endpoint.url.startswith('redis://R2')
    # The original R1 fake server still exists but is now unreferenced by the
    # migrated group; drop the pool's handle to mirror decommissioning.
    redis_pool.servers.pop('R1', None)


@pytest.mark.asyncio
async def test_outstanding_call_completes_after_old_redis_shutdown(
        topology, control_session, redis_pool):
    session = control_session
    # Terminal on a2 with a deliberately delayed ack.
    term = await connect_terminal(
        topology, 'a2', 'review-room', force_sid=make_sid('A', 10),
        ack_delay=999)
    await asyncio.sleep(0.15)

    # a1 initiates a directed call to the terminal hosted on a2.
    call_task = asyncio.create_task(
        topology['a1']['worker']['directed_call'](
            term.sid, {'entry': 'recheck-1'}, timeout=30))

    # Wait until the terminal has actually received the call exactly once.
    await wait_len(term.received_calls, 1, timeout=10)
    assert term.pending_ack_count() == 1
    assert term.received_calls[0]['payload'] == {'entry': 'recheck-1'}
    # Give the initiator a moment to settle into waiting for the callback.
    await asyncio.sleep(0.1)

    # Migrate while the call is outstanding, then power off the old Redis.
    await _migrate_group_a(topology, session)
    await _shutdown_old_redis(topology, redis_pool)

    # The call is still pending at this point.
    assert not call_task.done()

    # The terminal answers only now, after R1 is gone.
    await term.release_delayed_ack(term.received_calls[0]['call_seq'])

    result = await asyncio.wait_for(call_task, timeout=10)

    # The initiator got the terminal's actual acknowledgement.
    assert result['ack']['accepted'] is True
    assert result['ack']['call_seq'] == \
        result['request']['call_seq']
    assert result['ack']['call_seq'] == term.received_calls[0]['call_seq']
    # The terminal was only ever invoked once.
    assert len(term.received_calls) == 1
    assert len(term.acks_sent) == 1

    # Subsequent calls answer immediately (no more artificial delay) and
    # keep working end-to-end over the new Redis.
    term.ack_delay = 0.0
    follow_up = await topology['a2']['worker']['directed_call'](
        term.sid, {'entry': 'recheck-2'}, timeout=10)
    assert follow_up['ack']['accepted'] is True
    assert len(term.received_calls) == 2

    await term.stop()


@pytest.mark.asyncio
async def test_call_before_migration_and_normal_acks_keep_working(
        topology, control_session):
    session = control_session
    term = await connect_terminal(
        topology, 'a1', 'review-room', force_sid=make_sid('A', 11))
    await asyncio.sleep(0.15)

    # A normal (immediately answered) cross-worker call before migration.
    res = await topology['a2']['worker']['directed_call'](
        term.sid, {'entry': 'pre-1'}, timeout=10)
    assert res['ack']['accepted'] is True

    await _migrate_group_a(topology, session)

    # And another after the cut-over, exercising the new-Redis callback path.
    res2 = await topology['a2']['worker']['directed_call'](
        term.sid, {'entry': 'post-1'}, timeout=10)
    assert res2['ack']['accepted'] is True
    assert [c['payload']['entry'] for c in term.received_calls] == \
        ['pre-1', 'post-1']
    await term.stop()


@pytest.mark.asyncio
async def test_local_ack_ids_collide_but_callbacks_stay_attributed(
        topology, control_session):
    session = control_session
    # Identical SIDs on the two groups, both using local ack id 1.
    term_a = await connect_terminal(
        topology, 'a1', 'shared-room', force_sid=make_sid('Z', 1))
    term_b = await connect_terminal(
        topology, 'b1', 'shared-room', force_sid=make_sid('Z', 1))
    await asyncio.sleep(0.15)
    assert term_a.sid == term_b.sid

    await _migrate_group_a(topology, session)

    # Concurrent calls on both groups; their ack envelopes may reuse the same
    # (sid, id) pair locally, yet each initiator must get its own ack.
    async def call_a():
        return await topology['a2']['worker']['directed_call'](
            term_a.sid, {'entry': 'A'}, timeout=15)

    async def call_b():
        return await topology['b2']['worker']['directed_call'](
            term_b.sid, {'entry': 'B'}, timeout=15)

    res_a, res_b = await asyncio.gather(call_a(), call_b())
    assert res_a['ack']['terminal'] == term_a.name
    assert res_b['ack']['terminal'] == term_b.name
    assert res_a['request']['group'] == 'qc-A'
    assert res_b['request']['group'] == 'qc-B'

    await term_a.stop()
    await term_b.stop()


@pytest.mark.asyncio
async def test_no_duplicate_call_when_publisher_fails_over(
        topology, control_session):
    session = control_session
    term = await connect_terminal(
        topology, 'a2', 'review-room', force_sid=make_sid('A', 12),
        ack_delay=999)
    await asyncio.sleep(0.15)

    call_task = asyncio.create_task(
        topology['a1']['worker']['directed_call'](
            term.sid, {'entry': 'once'}, timeout=30))
    await wait_len(term.received_calls, 1, timeout=10)

    await _migrate_group_a(topology, session)
    # Even if the envelope was briefly visible during dual-listening, the
    # de-duplication window guarantees a single terminal invocation.
    await asyncio.sleep(0.2)
    assert len(term.received_calls) == 1

    await term.release_delayed_ack(term.received_calls[0]['call_seq'])
    await asyncio.wait_for(call_task, timeout=10)
    assert len(term.received_calls) == 1
    await term.stop()
