"""Unit tests for the manager migration state machine and de-duplication."""

import asyncio

import fakeredis
import pytest

from qc_migration.manager import (
    MigratableAsyncRedisManager,
    MigrationError,
    STATE_DUAL_LISTENING,
    STATE_DUAL_PUBLISHING_NEW,
    STATE_FAILED,
    STATE_STEADY_NEW,
    STATE_STEADY_OLD,
)


class Pool:
    def __init__(self):
        self.servers = {}

    def server(self, name):
        if name not in self.servers:
            self.servers[name] = fakeredis.FakeServer()
        return self.servers[name]

    def factory(self, name):
        async def make(_url):
            return fakeredis.aioredis.FakeRedis(server=self.server(name))
        return make


def make_manager(pool, old='R1', group='qc-a', channel='socketio-qc-a'):
    return MigratableAsyncRedisManager(
        url=f'redis://{old}', channel=channel, group=group,
        redis_factory=pool.factory(old))


@pytest.mark.asyncio
async def test_full_state_machine_transitions():
    pool = Pool()
    mgr = make_manager(pool)
    mgr.initialize()
    await asyncio.sleep(0.05)
    assert mgr.migration_state == STATE_STEADY_OLD
    assert mgr.active_endpoint == 'old'

    status = await mgr.attach_target('redis://R2', timeout=5)
    assert mgr.migration_state == STATE_DUAL_LISTENING
    assert set(mgr._endpoints) == {'old', 'new'}
    assert status['new_connected'] is True
    assert mgr.active_endpoint == 'old'  # publishing still on old

    await mgr.switch_publisher()
    assert mgr.migration_state == STATE_DUAL_PUBLISHING_NEW
    assert mgr.active_endpoint == 'new'

    await mgr.detach_old()
    assert mgr.migration_state == STATE_STEADY_NEW
    assert 'old' not in mgr._endpoints
    assert mgr._endpoints['new'].is_closed is False

    await mgr.shutdown()


@pytest.mark.asyncio
async def test_phase_order_is_enforced():
    pool = Pool()
    mgr = make_manager(pool)
    mgr.initialize()
    with pytest.raises(MigrationError):
        await mgr.switch_publisher()
    with pytest.raises(MigrationError):
        await mgr.detach_old()
    await mgr.attach_target('redis://R2', timeout=5)
    with pytest.raises(MigrationError):
        await mgr.detach_old()
    await mgr.shutdown()


@pytest.mark.asyncio
async def test_attach_failure_leaves_old_redis_fully_in_charge():
    pool = Pool()
    mgr = make_manager(pool)
    mgr.initialize()
    await asyncio.sleep(0.05)

    async def broken_factory(_url):
        raise ConnectionError('simulated target outage')

    mgr._redis_factory = broken_factory
    with pytest.raises(MigrationError) as exc:
        await mgr.attach_target('redis://DEAD', timeout=5)
    assert 'simulated target outage' in str(exc.value)
    assert mgr.migration_state == STATE_FAILED
    # Old endpoint untouched and still the publisher.
    assert mgr.active_endpoint == 'old'
    assert 'new' not in mgr._endpoints
    assert mgr._endpoints['old'].is_closed is False
    # The manager can still publish on the old Redis.
    n = await mgr._publish({'method': 'emit', 'event': 'ping', 'data': []})
    assert n is not None
    # A later, healthy attach is allowed.
    mgr._redis_factory = pool.factory('R1')
    await mgr.attach_target('redis://R2', timeout=5)
    await mgr.shutdown()


@pytest.mark.asyncio
async def test_abort_rolls_back_to_old_redis():
    pool = Pool()
    mgr = make_manager(pool)
    mgr.initialize()
    await mgr.attach_target('redis://R2', timeout=5)
    await mgr.switch_publisher()
    status = await mgr.abort_migration()
    assert status['state'] == STATE_STEADY_OLD
    assert mgr.active_endpoint == 'old'
    assert 'new' not in mgr._endpoints
    await mgr.shutdown()


@pytest.mark.asyncio
async def test_group_channels_are_distinct():
    assert MigratableAsyncRedisManager.group_channel('qc-a') == \
        'socketio:qc-a'
    assert MigratableAsyncRedisManager.group_channel('qc-b') != \
        MigratableAsyncRedisManager.group_channel('qc-a')


@pytest.mark.asyncio
async def test_dedup_drops_repeated_mid_but_keeps_distinct_messages():
    pool = Pool()
    mgr = make_manager(pool)

    async def collect():
        items = []
        gen = mgr._listen()
        for _ in range(2):
            items.append(await gen.__anext__())
        return items

    consumer = asyncio.create_task(collect())
    await asyncio.sleep(0.05)  # let the listening generator start
    await mgr._merged_queue.put(
        ('old', b'{"method": "emit", "_mid": "x1"}'))
    await mgr._merged_queue.put(
        ('new', b'{"method": "emit", "_mid": "x1"}'))  # duplicate
    await mgr._merged_queue.put(
        ('old', b'{"method": "emit", "_mid": "x2"}'))
    items = await asyncio.wait_for(consumer, timeout=5)
    mids = [i['_mid'] for i in items]
    assert mids == ['x1', 'x2']
    consumer.cancel()


@pytest.mark.asyncio
async def test_messages_without_mid_pass_through():
    pool = Pool()
    mgr = make_manager(pool)

    async def collect():
        gen = mgr._listen()
        return await gen.__anext__()

    consumer = asyncio.create_task(collect())
    await asyncio.sleep(0)
    await mgr._merged_queue.put(('old', b'{"method": "emit"}'))
    item = await asyncio.wait_for(consumer, timeout=5)
    assert item['method'] == 'emit'
    consumer.cancel()


@pytest.mark.asyncio
async def test_write_only_instance_publishes_without_consumer():
    pool = Pool()
    mgr = MigratableAsyncRedisManager(
        url='redis://R1', channel='ch', group='qc-a', write_only=True,
        redis_factory=pool.factory('R1'))
    mgr.initialize()
    assert mgr._endpoints == {}  # nothing eagerly subscribed
    result = await mgr._publish({'method': 'emit', 'event': 'e', 'data': []})
    assert result is not None
    assert mgr.active_endpoint == 'old'
    assert mgr._consumer_tasks == {}  # still no consumer task
    await mgr.shutdown()


@pytest.mark.asyncio
async def test_publish_stamps_stable_mid_and_uses_active_endpoint():
    pool = Pool()
    mgr = make_manager(pool)
    mgr.initialize()
    await asyncio.sleep(0.05)
    message = {'method': 'emit', 'event': 'e', 'data': []}
    await mgr._publish(message)
    first_mid = message['_mid']
    assert first_mid  # stamped
    await mgr._publish(message)
    assert message['_mid'] == first_mid  # not re-stamped on retry/re-publish

    await mgr.attach_target('redis://R2', timeout=5)
    await mgr.switch_publisher()
    other = {'method': 'emit', 'event': 'e2', 'data': []}
    await mgr._publish(other)
    assert other['_mid'] and other['_mid'] != first_mid
    await mgr.detach_old()
    await mgr.shutdown()
