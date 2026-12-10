"""Smoke tests: cross-worker room delivery and directed call over Redis."""

import asyncio

import pytest

from qc_migration.terminal import Terminal
from tests.conftest import make_sid, force_sid_factory  # noqa: F401


@pytest.mark.asyncio
async def test_room_event_crosses_workers(topology, force_sid_factory):
    # A terminal connected to worker-a2 must receive an event emitted by
    # worker-a1 through the shared R1 pub/sub channel.
    sio_a2 = topology['a2']['worker']['sio']
    force_sid_factory(sio_a2, make_sid('A', 1))
    term = Terminal('t-a2', f"http://127.0.0.1:{topology['a2']['sio_port']}",
                    room='review-room', ack_delay=0)
    await term.start()
    try:
        assert term.sid == make_sid('A', 1)
        await asyncio.sleep(0.1)  # let room membership settle

        envelope = await topology['a1']['worker']['push_room_event'](
            'review-room', {'entry': 'QC-1001'})
        # Wait for delivery.
        for _ in range(50):
            if term.received_events:
                break
            await asyncio.sleep(0.05)
        assert len(term.received_events) == 1
        assert term.received_events[0]['event_id'] == envelope['event_id']
        assert term.received_events[0]['payload'] == {'entry': 'QC-1001'}
    finally:
        await term.stop()


@pytest.mark.asyncio
async def test_directed_call_crosses_workers(topology, force_sid_factory):
    sio_a2 = topology['a2']['worker']['sio']
    force_sid_factory(sio_a2, make_sid('A', 2))
    term = Terminal('t-call', f"http://127.0.0.1:{topology['a2']['sio_port']}",
                    room='review-room')
    await term.start()
    try:
        await asyncio.sleep(0.1)
        result = await topology['a1']['worker']['directed_call'](
            term.sid, {'entry': 'QC-2002'}, timeout=10)
        assert result['ack']['accepted'] is True
        assert result['ack']['call_seq'] == \
            result['request']['call_seq']
        assert len(term.received_calls) == 1
        assert len(term.acks_sent) == 1
    finally:
        await term.stop()


@pytest.mark.asyncio
async def test_two_redis_servers_are_isolated(topology, redis_pool):
    # A message published on R1 must never appear on R2, proving the fake
    # topology really models two independent Redis containers.
    r1 = fakeredis_async(redis_pool, 'R1')
    r2 = fakeredis_async(redis_pool, 'R2')
    ps = r2.pubsub(ignore_subscribe_messages=True)
    await ps.subscribe('socketio-qc-A')
    await asyncio.sleep(0.05)
    await r1.publish('socketio-qc-A', 'do-not-leak')
    await asyncio.sleep(0.1)
    assert await ps.get_message(ignore_subscribe_messages=True) is None
    await ps.aclose()
    await r1.aclose()
    await r2.aclose()


def fakeredis_async(pool, name):
    import fakeredis.aioredis
    return fakeredis.aioredis.FakeRedis(server=pool.server(name))
