"""Tests for the operator-facing orchestration layer.

These exercise the orchestrator against the in-process workers through their
real HTTP control planes, including the fail-fast path when the target Redis
is unreachable and the ``old_redis_safe_to_shutdown`` determination.
"""

import pytest

from qc_migration.manager import MigratableAsyncRedisManager
from qc_migration.orchestrator import (
    MigrationResultError,
    migrate_group,
    verify_target_redis,
)
from tests.conftest import GROUP_WORKERS


def _control_urls(topology, group):
    return [
        f"http://127.0.0.1:{topology[w]['control_port']}"
        for w in GROUP_WORKERS[group]
    ]


@pytest.mark.asyncio
async def test_migrate_group_happy_path(topology, redis_pool, monkeypatch):
    import fakeredis.aioredis as fake_aioredis

    def fake_from_url(url, **kwargs):
        # The orchestrator's throwaway client lands on the same in-memory
        # R2 server the migrated workers use.
        return fake_aioredis.FakeRedis(server=redis_pool.server('R2'))

    monkeypatch.setattr(
        'redis.asyncio.Redis.from_url', staticmethod(fake_from_url))

    report = await migrate_group(
        group='qc-A',
        worker_control_urls=_control_urls(topology, 'qc-A'),
        target_redis_url='redis://R2:6379/0',
        old_redis_url='redis://R1:6379/0',
        old_channel='socketio-qc-A')

    assert report['workers_total'] == 2
    assert report['phases'] == {'attach': 2, 'switch': 2, 'detach': 2}
    assert report['old_redis_safe_to_shutdown'] is True
    for state in report['worker_states']:
        assert state['state'] == 'steady_new'
    for wid in GROUP_WORKERS['qc-A']:
        assert topology[wid]['worker']['manager'].migration_state == \
            'steady_new'


@pytest.mark.asyncio
async def test_unreachable_target_fails_fast_and_keeps_old_redis(
        topology, monkeypatch):
    class _DeadRedis:
        @classmethod
        def from_url(cls, url, **kwargs):
            return cls()

        async def ping(self):
            raise ConnectionError('connection refused')

        async def aclose(self):
            pass

    monkeypatch.setattr('redis.asyncio.Redis', _DeadRedis)

    with pytest.raises(MigrationResultError) as exc:
        await migrate_group(
            group='qc-A',
            worker_control_urls=_control_urls(topology, 'qc-A'),
            target_redis_url='redis://DEAD:6379/0')
    assert 'unreachable' in str(exc.value)

    # No worker changed state; the group is fully on its old Redis.
    for wid in GROUP_WORKERS['qc-A']:
        mgr = topology[wid]['worker']['manager']
        assert mgr.migration_state == 'steady_old'
        assert mgr.active_endpoint == 'old'
        assert 'new' not in mgr._endpoints


@pytest.mark.asyncio
async def test_verify_target_redis_uses_ping(redis_pool, monkeypatch):
    import fakeredis.aioredis as fake_aioredis

    monkeypatch.setattr(
        'redis.asyncio.Redis.from_url',
        staticmethod(lambda url, **k:
                     fake_aioredis.FakeRedis(server=redis_pool.server('R2'))))
    # A reachable target returns without raising.
    await verify_target_redis('redis://R2:6379/0', timeout=2)


@pytest.mark.asyncio
async def test_target_channel_derivation_is_group_scoped():
    assert MigratableAsyncRedisManager.group_channel('qc-A') == \
        'socketio:qc-A'
    assert MigratableAsyncRedisManager.group_channel('qc-B') == \
        'socketio:qc-B'
    assert MigratableAsyncRedisManager.group_channel('qc-A') != \
        MigratableAsyncRedisManager.group_channel('qc-B')


@pytest.mark.asyncio
async def test_mid_migration_failure_rolls_entire_group_back_to_old(
        topology, redis_pool, monkeypatch):
    import fakeredis.aioredis as fake_aioredis

    monkeypatch.setattr(
        'redis.asyncio.Redis.from_url',
        staticmethod(lambda url, **k:
                     fake_aioredis.FakeRedis(server=redis_pool.server('R2'))))

    # Attach succeeds on every worker...
    channel = MigratableAsyncRedisManager.group_channel('qc-A')
    for wid in GROUP_WORKERS['qc-A']:
        status, _ = await _post(topology, wid, 'attach',
                                {'target_url': 'redis://R2:6379/0',
                                 'channel': channel})
        assert status == 200

    # ...but make worker a2 fail the switch phase, simulating a mid-migration
    # failure on one member of the group.
    from qc_migration.manager import MigrationError
    a2_mgr = topology['a2']['worker']['manager']

    async def _broken_switch():
        raise MigrationError('simulated switch failure on a2')

    a2_mgr.switch_publisher = _broken_switch

    with pytest.raises(MigrationResultError):
        await migrate_group(
            group='qc-A',
            worker_control_urls=_control_urls(topology, 'qc-A'),
            target_redis_url='redis://R2:6379/0')

    # The orchestrator's rollback returns every worker to the old Redis.
    for wid in GROUP_WORKERS['qc-A']:
        mgr = topology[wid]['worker']['manager']
        assert mgr.migration_state == 'steady_old'
        assert mgr.active_endpoint == 'old'
        assert 'new' not in mgr._endpoints


async def _post(topology, wid, path, body):
    from tests.conftest import http_control
    async with _Session() as session:
        return await http_control(
            session, topology[wid]['control_port'], path, body=body)


class _Session:
    async def __aenter__(self):
        import aiohttp
        self._s = aiohttp.ClientSession()
        return self._s

    async def __aexit__(self, *a):
        await self._s.close()
