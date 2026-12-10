"""Migratable Redis client manager for asyncio Socket.IO servers.

Design overview
===============

The stock :class:`socketio.AsyncRedisManager` binds one process to exactly one
Redis instance and one pub/sub channel for its whole lifetime.  This subclass
keeps every property the upstream manager relies on -- a stable
``host_id``, the in-process ``rooms``/``callbacks`` registries and a single
background consumer task -- but allows the set of Redis endpoints behind those
to be reconfigured at runtime.

A cut-over is driven in three coordinated phases by
:mod:`qc_migration.orchestrator` against every worker of a group:

1. ``attach``   -- open (and verify) a connection to the target Redis and
   subscribe to the *group* channel there.  Both Redis instances are consumed
   from now on, while new messages keep being published to the old one.
2. ``switch``   -- flip publishing to the target Redis.  Consumption of both
   instances continues, so messages produced by workers that have not switched
   yet are still delivered.
3. ``detach``   -- stop consuming the old Redis and close its connection.
   After this returns the worker no longer needs the old Redis.

Correctness during the overlap is ensured by:

* a unique ``_mid`` added to every published envelope, together with a
  de-duplication window, so a message visible on both Redis instances (a
  publisher in dual-publish mode, or transient duplicate deliveries) is
  handled exactly once;
* a stable per-process ``host_id``: acknowledgement callbacks published after
  the cut-over still carry the original sender's ``host_id`` and ack id, so a
  server-initiated ``call()`` that was outstanding while the old Redis was
  shut down completes normally when the terminal eventually replies;
* a group-specific channel name on the shared target Redis, so two groups that
  reuse the same room names, SIDs and local ack numbers stay isolated.

The class never mutates the upstream message envelope apart from adding the
private ``_mid`` field, which older managers simply ignore.
"""

import asyncio
import collections
import logging
import time
import uuid
from urllib.parse import urlparse

from socketio import AsyncRedisManager
from socketio.redis_manager import parse_redis_sentinel_url

logger = logging.getLogger('socketio')

try:  # pragma: no cover - import surface mirrors the upstream manager
    from redis import asyncio as aioredis
    from redis.exceptions import RedisError
except ImportError:  # pragma: no cover
    try:  # pragma: no cover
        import aioredis
        from aioredis.exceptions import RedisError
    except ImportError:  # pragma: no cover
        aioredis = None
        RedisError = Exception

#: Old Redis is the only endpoint.
STATE_STEADY_OLD = 'steady_old'
#: Both Redis instances are connected; old Redis is still the publisher.
STATE_DUAL_LISTENING = 'dual_listening'
#: Both Redis instances are connected; the target is the publisher.
STATE_DUAL_PUBLISHING_NEW = 'dual_publishing_new'
#: Only the target Redis remains.
STATE_STEADY_NEW = 'steady_new'
#: A migration attempt failed; the old Redis remained in use.
STATE_FAILED = 'failed'

_TERMINAL_STATES = {STATE_STEADY_OLD, STATE_STEADY_NEW}


class MigrationState:
    """Human readable names for the manager migration states."""

    STEADY_OLD = STATE_STEADY_OLD
    DUAL_LISTENING = STATE_DUAL_LISTENING
    DUAL_PUBLISHING_NEW = STATE_DUAL_PUBLISHING_NEW
    STEADY_NEW = STATE_STEADY_NEW
    FAILED = STATE_FAILED


class MigrationError(RuntimeError):
    """Raised when a migration step cannot be started or completed."""


class _Endpoint:
    """One Redis connection paired with its pub/sub subscription.

    A single ``_Endpoint`` is shared by the publisher path (``publish``) and
    the consumer path (:meth:`listen`).  ``listen`` runs its own reconnect
    loop, so a transient Redis outage never tears down the manager itself.
    """

    def __init__(self, label, url, channel, connect, redis_options=None,
                 backoff_max=5.0):
        self.label = label
        self.url = url
        self.channel = channel
        self._connect = connect
        self.redis_options = redis_options or {}
        self.backoff_max = backoff_max

        self.redis = None
        self.pubsub = None
        self.connected = asyncio.Event()
        self._closed = False
        # Serializes (re)connection attempts between the listener and health
        # probes so that two coroutines cannot build duplicate pubsub objects.
        self._connect_lock = asyncio.Lock()

    async def ensure_connected(self):
        """Open the connection and subscription, retrying transient errors.

        Raises the last connection error if the endpoint cannot be reached.
        Successful completion means both ``redis`` and ``pubsub`` exist and
        the channel subscription has been accepted.
        """
        async with self._connect_lock:
            if self._closed:
                raise MigrationError(
                    f'{self.label} endpoint is closed')
            if self.redis is not None and self.connected.is_set():
                return
            redis, pubsub = await self._connect(self.url, self.channel)
            # A close() may have landed while we were awaiting.
            if self._closed:
                try:
                    await pubsub.aclose()
                except Exception:
                    pass
                try:
                    await redis.aclose()
                except Exception:
                    pass
                raise MigrationError(f'{self.label} endpoint is closed')
            self.redis = redis
            self.pubsub = pubsub
            self.connected.set()

    async def publish(self, payload):
        await self.ensure_connected()
        return await self.redis.publish(
            self.channel.encode('utf-8'), payload)

    async def invalidate(self):
        """Discard the current socket so the next use reconnects cleanly."""
        async with self._connect_lock:
            self.connected.clear()
            pubsub, redis = self.pubsub, self.redis
            self.pubsub = self.redis = None
        if pubsub is not None:
            try:
                await pubsub.aclose()
            except Exception:
                pass
        if redis is not None:
            try:
                await redis.aclose()
            except Exception:
                pass

    async def listen(self):
        """Yield raw message bodies forever, reconnecting after failures."""
        backoff = 0.2
        while not self._closed:
            try:
                await self.ensure_connected()
                backoff = 0.2
                async for message in self.pubsub.listen():
                    if self._closed:
                        return
                    if message.get('type') == 'message' and \
                            'data' in message:
                        yield message['data']
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - logged and retried
                if self._closed:
                    return
                self.connected.clear()
                # Do not keep a half-dead connection around; the next loop
                # iteration rebuilds it through ensure_connected().
                old_pubsub, old_redis = self.pubsub, self.redis
                self.pubsub = self.redis = None
                if old_pubsub is not None:
                    try:
                        await old_pubsub.aclose()
                    except Exception:
                        pass
                if old_redis is not None:
                    try:
                        await old_redis.aclose()
                    except Exception:
                        pass
                logger.warning(
                    'Redis endpoint %r (%s) listen error, reconnecting in '
                    '%.1fs: %s', self.label, self.url, backoff, exc)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, self.backoff_max)

    async def close(self):
        """Stop the listener and release the Redis connection."""
        async with self._connect_lock:
            self._closed = True
            self.connected.clear()
            pubsub, redis = self.pubsub, self.redis
            self.pubsub = self.redis = None
        if pubsub is not None:
            try:
                await pubsub.aclose()
            except Exception:
                pass
        if redis is not None:
            try:
                await redis.aclose()
            except Exception:
                pass

    @property
    def is_closed(self):
        return self._closed


class MigratableAsyncRedisManager(AsyncRedisManager):
    """Async Redis manager supporting an online Redis cut-over.

    Construction is compatible with :class:`socketio.AsyncRedisManager`; the
    extra ``group`` and ``redis_factory`` arguments are optional.

    :param url: initial ("old") Redis connection URL.
    :param channel: pub/sub channel used on the initial Redis.
    :param group: identifier of the worker group this process belongs to.  It
                  is used to derive a group-specific channel on the target
                  Redis, which keeps co-located groups isolated.  When not
                  given, ``channel`` itself is used as the group name.
    :param write_only: see :class:`socketio.AsyncRedisManager`.
    :param logger: custom logger.
    :param json: custom JSON module (write-only instances only).
    :param redis_options: extra keyword arguments for ``Redis.from_url``.
    :param redis_factory: optional ``async factory(url) -> Redis`` used by the
                          tests to inject an in-process fake Redis.  Sentinel
                          URLs are not supported together with a factory.
    """

    name = 'migratable-aioredis'

    def __init__(self, url='redis://localhost:6379/0', channel='socketio',
                 write_only=False, logger=None, json=None,
                 redis_options=None, group=None, redis_factory=None):
        super().__init__(url=url, channel=channel, write_only=write_only,
                         logger=logger, json=json,
                         redis_options=redis_options)
        self.group = group or channel
        self._redis_factory = redis_factory
        self._migration_lock = asyncio.Lock()
        self._endpoints = {}          # label -> _Endpoint
        self._active_label = None     # label used by _publish()
        self._old_label = None
        self._new_label = None
        self._state = STATE_STEADY_OLD
        self._last_error = None
        # Bounded de-duplication window keyed by envelope _mid.
        self._seen_mids = collections.deque()
        self._seen_expiry = {}
        self._dedup_ttl = 300.0
        self._dedup_max = 100000
        self._merged_queue = None
        self._consumer_tasks = {}

    # ------------------------------------------------------------------
    # Connection construction
    # ------------------------------------------------------------------
    async def _build_connection(self, url, channel):
        """Create a connected Redis client and a subscribed pubsub object."""
        if self._redis_factory is not None:
            redis = await self._redis_factory(url)
        else:
            parsed = urlparse(url)
            if parsed.scheme in ('redis+sentinel', 'valkey+sentinel'):
                module = self._get_redis_module()
                sentinels, service_name, connection_kwargs = \
                    parse_redis_sentinel_url(url)
                kwargs = dict(self.redis_options)
                kwargs.update(connection_kwargs)
                sentinel = module.sentinel.Sentinel(sentinels, **kwargs)
                redis = sentinel.master_for(service_name or channel)
            else:
                module = self._get_redis_module()
                redis = module.Redis.from_url(url, **self.redis_options)
        pubsub = redis.pubsub(ignore_subscribe_messages=True)
        # A failed subscription must not leak the client.
        try:
            await pubsub.subscribe(channel)
        except Exception:
            try:
                await pubsub.aclose()
            except Exception:
                pass
            try:
                await redis.aclose()
            except Exception:
                pass
            raise
        return redis, pubsub

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------
    def initialize(self):
        # Skip AsyncRedisManager.initialize(): the parent does nothing beyond
        # AsyncPubSubManager.initialize(), which starts the single _thread.
        # When the manager is attached to a server, start the upstream
        # consumer thread; standalone (unit tests, write-only emitters) the
        # merged queue is still usable without it.
        if self.server is not None:
            from socketio.async_pubsub_manager import AsyncPubSubManager
            AsyncPubSubManager.initialize(self)
        # A write-only emitter has no consumer; its endpoint is created lazily
        # on the first publish.
        if self.write_only:
            return
        # The stock manager lazily opens its Redis connection on the first
        # publish or inside the listen loop.  A worker that only *consumes*
        # (all its terminals happen to be quiet) would otherwise never
        # subscribe to the group channel and silently miss cross-worker
        # messages, so eagerly build the initial endpoint and its consumer.
        # The actual socket connect remains lazy/retried inside the endpoint.
        endpoint = _Endpoint(
            'old', self.redis_url, self.channel, self._build_connection,
            self.redis_options)
        self._endpoints['old'] = endpoint
        self._active_label = 'old'
        self._old_label = 'old'
        # _start_consumer registers the long-lived pump task itself.
        asyncio.ensure_future(self._start_consumer(endpoint))

    async def _ensure_bootstrap(self):
        """Create the initial endpoint lazily, mirroring upstream behavior."""
        if self._endpoints:
            return
        endpoint = _Endpoint(
            'old', self.redis_url, self.channel, self._build_connection,
            self.redis_options)
        self._endpoints['old'] = endpoint
        self._active_label = 'old'
        self._old_label = 'old'
        if not self.write_only:
            await self._start_consumer(endpoint)

    async def _start_consumer(self, endpoint):
        if self.write_only or endpoint.label in self._consumer_tasks:
            return
        if self._merged_queue is None:
            self._merged_queue = asyncio.Queue(maxsize=10000)

        async def pump():
            try:
                async for raw in endpoint.listen():
                    await self._merged_queue.put((endpoint.label, raw))
            except asyncio.CancelledError:  # pragma: no cover - shutdown only
                return

        task = self.server.start_background_task(pump) \
            if self.server is not None else asyncio.ensure_future(pump())
        self._consumer_tasks[endpoint.label] = task

    def _stop_consumer_task(self, label):
        task = self._consumer_tasks.pop(label, None)
        if task is not None:
            task.cancel()

    # ------------------------------------------------------------------
    # Single merged, de-duplicated message stream for the parent _thread
    # ------------------------------------------------------------------
    def _is_duplicate(self, mid, now):
        if not mid:
            # Envelopes without an id (e.g. external producers) pass through
            # unchanged and rely on the upstream host_id filtering.
            return False
        if mid in self._seen_expiry:
            return True
        self._seen_expiry[mid] = now + self._dedup_ttl
        self._seen_mids.append((now, mid))
        self._expire_seen(now)
        while len(self._seen_mids) > self._dedup_max:
            _, dropped = self._seen_mids.popleft()
            self._seen_expiry.pop(dropped, None)
        return False

    def _expire_seen(self, now):
        while self._seen_mids and \
                self._seen_mids[0][0] < now - self._dedup_ttl:
            _, dropped = self._seen_mids.popleft()
            if self._seen_expiry.get(dropped, 0) <= now:
                self._seen_expiry.pop(dropped, None)

    async def _listen(self):
        if self._merged_queue is None:
            self._merged_queue = asyncio.Queue(maxsize=10000)
        while True:
            label, raw = await self._merged_queue.get()
            try:
                envelope = self.json.loads(raw)
            except Exception:
                # Unparseable payloads are forwarded as raw bytes just like
                # the upstream implementation, which then ignores them.
                yield raw
                continue
            if isinstance(envelope, dict):
                now = time.monotonic()
                self._expire_seen(now)
                if self._is_duplicate(envelope.get('_mid'), now):
                    self._get_logger().debug(
                        'dropping duplicate envelope %s from %s',
                        envelope.get('_mid'), label)
                    continue
            yield envelope

    # ------------------------------------------------------------------
    # Publishing
    # ------------------------------------------------------------------
    async def _publish(self, data):
        await self._ensure_bootstrap()
        # Stamp every emitted envelope once; retries reuse the same id.
        if '_mid' not in data:
            data['_mid'] = uuid.uuid4().hex
        payload = self.json.dumps(data)
        endpoint = self._endpoints[self._active_label]
        last_exc = None
        for attempt in (1, 2):
            try:
                return await endpoint.publish(payload)
            except Exception as exc:  # noqa: BLE001 - same policy as upstream
                last_exc = exc
                self._get_logger().error(
                    'Cannot publish to redis (%s), attempt %d: %s',
                    endpoint.label, attempt, exc)
                if endpoint.is_closed:
                    break
                # Drop the broken socket so the retry really reconnects.
                try:
                    await endpoint.invalidate()
                except Exception:  # pragma: no cover - best effort cleanup
                    pass
        if last_exc is not None:
            self._get_logger().error(
                'Cannot publish to redis... giving up: %s', last_exc)

    # ------------------------------------------------------------------
    # Migration state machine
    # ------------------------------------------------------------------
    @property
    def migration_state(self):
        return self._state

    @property
    def active_endpoint(self):
        return self._active_label

    def migration_status(self):
        """Snapshot suitable for control-plane/health responses."""
        return {
            'group': self.group,
            'state': self._state,
            'active_endpoint': self._active_label,
            'old_url': self.redis_url,
            'old_connected': self._endpoint_connected(self._old_label),
            'new_url': getattr(self, '_new_url', None),
            'new_channel': getattr(self, '_new_channel', None),
            'new_connected': self._endpoint_connected(self._new_label),
            'last_error': self._last_error,
            'host_id': self.host_id,
            'endpoints': sorted(self._endpoints.keys()),
        }

    def _endpoint_connected(self, label):
        endpoint = self._endpoints.get(label) if label else None
        return bool(endpoint and endpoint.connected.is_set()
                    and not endpoint.is_closed)

    @staticmethod
    def group_channel(group, base_channel=None):
        """Return the channel name used by ``group`` on a shared Redis."""
        return f'socketio:{group}' if not base_channel \
            else f'{base_channel}:{group}'

    async def attach_target(self, target_url, target_channel=None,
                            timeout=10.0):
        """Phase 1: connect to the target Redis and subscribe to its channel.

        The old Redis keeps handling all traffic.  A connection failure raises
        :class:`MigrationError` and leaves this manager fully on the old Redis.
        """
        async with self._migration_lock:
            await self._ensure_bootstrap()
            if self._state not in (STATE_STEADY_OLD, STATE_FAILED,
                                   STATE_DUAL_LISTENING):
                raise MigrationError(
                    f'attach_target not allowed in state {self._state}')
            if self._new_label and self._new_label in self._endpoints:
                # Idempotent re-attach (e.g. orchestrator retry).
                endpoint = self._endpoints[self._new_label]
                try:
                    await asyncio.wait_for(endpoint.ensure_connected(),
                                           timeout)
                except Exception as exc:
                    self._last_error = str(exc)
                    raise MigrationError(
                        f'cannot connect to target Redis {target_url}: '
                        f'{exc}') from exc
                self._state = STATE_DUAL_LISTENING
                return self.migration_status()

            channel = target_channel or self.group_channel(self.group)
            endpoint = _Endpoint(
                'new', target_url, channel, self._build_connection,
                self.redis_options)
            try:
                await asyncio.wait_for(endpoint.ensure_connected(), timeout)
            except Exception as exc:
                self._state = STATE_FAILED
                self._last_error = str(exc)
                await endpoint.close()
                raise MigrationError(
                    f'cannot connect to target Redis {target_url}: '
                    f'{exc}') from exc
            self._endpoints['new'] = endpoint
            self._new_label = 'new'
            self._new_url = target_url
            self._new_channel = channel
            if not self.write_only:
                await self._start_consumer(endpoint)
            # Give the new consumer a moment to be scheduled so that messages
            # published immediately afterwards cannot be missed.
            await asyncio.sleep(0)
            self._state = STATE_DUAL_LISTENING
            self._last_error = None
            return self.migration_status()

    async def switch_publisher(self):
        """Phase 2: publish new envelopes to the target Redis."""
        async with self._migration_lock:
            if self._state == STATE_DUAL_PUBLISHING_NEW:
                return self.migration_status()  # idempotent
            if self._state != STATE_DUAL_LISTENING:
                raise MigrationError(
                    f'switch_publisher requires attach_target first '
                    f'(current state: {self._state})')
            new_endpoint = self._endpoints.get('new')
            if new_endpoint is None or not new_endpoint.connected.is_set():
                raise MigrationError(
                    'target Redis is not connected; cannot switch publisher')
            self._active_label = 'new'
            self._state = STATE_DUAL_PUBLISHING_NEW
            return self.migration_status()

    async def detach_old(self):
        """Phase 3: stop consuming the old Redis and close its connection.

        After this coroutine returns no socket held by this manager points at
        the old Redis, so it is safe for operations to shut that instance
        down once every worker in the group has detached.
        """
        async with self._migration_lock:
            if self._state == STATE_STEADY_NEW:
                return self.migration_status()  # idempotent
            if self._state != STATE_DUAL_PUBLISHING_NEW:
                raise MigrationError(
                    f'detach_old requires switch_publisher first '
                    f'(current state: {self._state})')
            old = self._endpoints.pop(self._old_label, None)
            self._stop_consumer_task(self._old_label)
            if old is not None:
                await old.close()
            # The "new" endpoint becomes the only endpoint.
            self._state = STATE_STEADY_NEW
            return self.migration_status()

    async def abort_migration(self):
        """Roll a partial migration back to the old Redis."""
        async with self._migration_lock:
            new = self._endpoints.pop(self._new_label, None) \
                if self._new_label else None
            if new is not None:
                self._stop_consumer_task(new.label)
                await new.close()
            if self._old_label in self._endpoints:
                self._active_label = self._old_label
                self._state = STATE_STEADY_OLD
            return self.migration_status()

    async def shutdown(self):
        """Close every Redis endpoint (used by tests and graceful restarts)."""
        async with self._migration_lock:
            for label in list(self._endpoints):
                self._stop_consumer_task(label)
            for endpoint in list(self._endpoints.values()):
                await endpoint.close()
            self._endpoints.clear()

    # ------------------------------------------------------------------
    # Introspection helpers used by the acceptance tests
    # ------------------------------------------------------------------
    async def wait_until_connected(self, label, timeout=5.0):
        endpoint = self._endpoints.get(label)
        if endpoint is None:
            raise MigrationError(f'unknown endpoint {label!r}')
        await asyncio.wait_for(endpoint.connected.wait(), timeout)

    def is_terminal(self):
        return self._state in _TERMINAL_STATES


def build_manager(group, redis_url, channel='socketio', **kwargs):
    """Construct a :class:`MigratableAsyncRedisManager` for ``group``."""
    return MigratableAsyncRedisManager(
        url=redis_url, channel=channel, group=group, **kwargs)
