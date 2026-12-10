"""Shared fixtures for the migration acceptance tests.

Topology (all inside one pytest process, driven by asyncio)::

    group A: worker-a1 (old Redis R1) + worker-a2 (old Redis R1)
    group B: worker-b1 (Redis R2)     + worker-b2 (Redis R2)

The migration moves group A from R1 to R2 where group B already lives.
Two independent ``fakeredis`` servers stand in for the two containerized
Redis instances; they have no shared state, exactly like two real servers.
"""

import asyncio
import itertools
import logging

import fakeredis
import pytest
import pytest_asyncio

from qc_migration.manager import MigratableAsyncRedisManager
from qc_migration.worker import create_worker

logging.getLogger('socketio').setLevel(logging.WARNING)


class FakeRedisPool:
    """Holds independent fake Redis "servers" and produces async clients."""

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


@pytest.fixture
def redis_pool():
    return FakeRedisPool()


def _force_sid(sio, sid_value):
    """Make Socket.IO hand out ``sid_value`` as the next client SID.

    A connection calls ``eio.generate_id()`` twice: once for the Engine.IO
    sid and once for the Socket.IO sid (in ``pre_connect``).  We therefore
    keep the original random value for the first call and inject the desired
    value on the second one.
    """
    real_generate_id = sio.eio.generate_id
    state = {'calls': 0}

    def patched_generate_id():
        state['calls'] += 1
        if state['calls'] >= 2:
            sio.eio.generate_id = real_generate_id
            return sid_value
        return real_generate_id()

    sio.eio.generate_id = patched_generate_id


@pytest_asyncio.fixture
async def topology(redis_pool, tmp_path):
    """Build two groups, two workers each, on separate fake Redis servers."""
    workers = {}
    configs = [
        # group, worker, redis-name, base url port offsets
        ('A', 'a1', 'R1', 8101, 9101),
        ('A', 'a2', 'R1', 8102, 9102),
        ('B', 'b1', 'R2', 8103, 9103),
        ('B', 'b2', 'R2', 8104, 9104),
    ]
    for group, wid, redis_name, sio_port, ctrl_port in configs:
        ledger_dir = str(tmp_path / 'ledger' / wid)
        worker = create_worker(
            group=f'qc-{group}', worker_id=wid,
            redis_url=f'redis://{redis_name}:6379/0',
            channel=f'socketio-qc-{group}',
            sio_port=sio_port, control_port=ctrl_port,
            redis_factory=redis_pool.factory(redis_name),
            log_level=logging.ERROR, ledger_dir=ledger_dir)
        runners = await worker['start']()
        workers[wid] = {
            'worker': worker, 'runners': runners,
            'sio_port': sio_port, 'control_port': ctrl_port,
            'group': f'qc-{group}', 'redis': redis_name,
        }
    yield workers
    for item in workers.values():
        for runner in item['runners']:
            await runner.cleanup()
        item['worker']['review_ledger'].close()
        await item['worker']['manager'].shutdown()


@pytest_asyncio.fixture
async def control_session():
    from aiohttp import ClientSession
    async with ClientSession() as session:
        yield session


async def http_control(session, port, path, method='POST', body=None):
    url = f'http://127.0.0.1:{port}/migration/{path}'
    async with session.request(method, url, json=body) as resp:
        return resp.status, await resp.json(content_type=None)


@pytest.fixture
def sid_counter():
    """Deterministic, per-group SID sequences so collisions can be tested."""
    return itertools.count(1)


def make_sid(group, n):
    # Both groups will deliberately produce identical SIDs.
    return f'shared-sid-{n:04d}'


@pytest.fixture
def force_sid_factory():
    return _force_sid


GROUP_WORKERS = {'qc-A': ['a1', 'a2'], 'qc-B': ['b1', 'b2']}


async def migrate_via_control(topology, session, group, target_redis='R2',
                              target_channel=None):
    """Drive the full attach/switch/detach sequence over the control plane."""
    from qc_migration.manager import MigratableAsyncRedisManager
    target_channel = target_channel or \
        MigratableAsyncRedisManager.group_channel(group)
    control_ports = [
        topology[w]['control_port'] for w in GROUP_WORKERS[group]
    ]

    async def call_all(path, body=None):
        results = []
        for port in control_ports:
            status, data = await http_control(session, port, path, body=body)
            results.append((port, status, data))
        return results

    attached = await call_all(
        'attach',
        {'target_url': f'redis://{target_redis}:6379/0',
         'channel': target_channel})
    return attached, target_channel


async def connect_terminal(topology, worker_id, room, force_sid=None,
                           ack_delay=0.0, namespace='/'):
    """Connect a Terminal to a worker, optionally pinning its SID."""
    from qc_migration.terminal import Terminal
    if force_sid is not None:
        _force_sid(topology[worker_id]['worker']['sio'], force_sid)
    term = Terminal(
        f't-{worker_id}',
        f"http://127.0.0.1:{topology[worker_id]['sio_port']}",
        room=room, namespace=namespace, ack_delay=ack_delay)
    await term.start()
    if force_sid is not None:
        assert term.sid == force_sid
    return term


async def wait_len(collection, expected, timeout=5.0):
    """Poll until a collection reaches ``expected`` items or time out."""
    deadline = asyncio.get_running_loop().time() + timeout
    while len(collection) < expected:
        if asyncio.get_running_loop().time() >= deadline:
            raise AssertionError(
                f'expected {expected} items, got {len(collection)}')
        await asyncio.sleep(0.02)


async def push_and_collect(topology, worker_id, room, payloads,
                           namespace='/', skip_sid=None):
    """Push room events from one worker, return the emitted envelopes."""
    envelopes = []
    for payload in payloads:
        env = await topology[worker_id]['worker']['push_room_event'](
            room, payload, namespace=namespace, skip_sid=skip_sid)
        envelopes.append(env)
    return envelopes
