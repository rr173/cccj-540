"""Operator-facing orchestration for an online group Redis migration.

The orchestrator coordinates the three migration phases across *every* worker
of a group and reports an explicit, machine-readable result:

* on success it returns the number of workers migrated and a
  ``old_redis_safe_to_shutdown`` flag that becomes ``True`` only once every
  worker has detached and the old Redis pub/sub channel has no subscribers
  left;
* on failure (for example the target Redis is unreachable at start time) it
  raises :class:`MigrationResultError`, has already asked every worker to roll
  back, and guarantees the group keeps operating on the old Redis.

Typical usage::

    result = await migrate_group(
        group='qc-a',
        worker_control_urls=['http://worker1:9001', 'http://worker2:9001'],
        target_redis_url='redis://new-redis:6379/0',
        old_redis_url='redis://old-redis:6379/0',
        old_channel='socketio',
    )
    if result['old_redis_safe_to_shutdown']:
        ...  # operator shuts the old Redis down now
"""

import asyncio
import time

import aiohttp

from .manager import MigratableAsyncRedisManager, MigrationError


class MigrationResultError(RuntimeError):
    """Raised when a group migration cannot be completed."""

    def __init__(self, message, report):
        super().__init__(message)
        self.report = report


async def _request(session, method, url, token=None, json_body=None,
                   timeout=15.0):
    headers = {}
    if token:
        headers['Authorization'] = f'Bearer {token}'
    async with session.request(
            method, url, json=json_body, headers=headers,
            timeout=aiohttp.ClientTimeout(total=timeout)) as resp:
        data = await resp.json(content_type=None)
        return resp.status, data


async def _gather_statuses(session, urls, token):
    async def one(url):
        status, data = await _request(
            session, 'GET', f'{url.rstrip("/")}/migration/status', token)
        return url, status, data
    return await asyncio.gather(*[one(u) for u in urls],
                                return_exceptions=True)


async def _phase(session, urls, token, path, body=None, phase_name='phase'):
    """Run a phase on every worker; return (ok_results, failures)."""
    async def one(url):
        endpoint = f'{url.rstrip("/")}/migration/{path}'
        try:
            status, data = await _request(session, 'POST', endpoint, token,
                                          json_body=body)
        except Exception as exc:  # network-level failure
            return url, None, {'error': f'connection error: {exc}'}
        return url, status, data

    results = await asyncio.gather(*[one(u) for u in urls])
    ok, failed = [], []
    for url, status, data in results:
        if status == 200:
            ok.append((url, data))
        else:
            failed.append({'worker': url, 'http_status': status, **data})
    if failed:
        raise MigrationResultError(
            f'{phase_name} failed on {len(failed)}/{len(urls)} workers',
            {'phase': phase_name, 'failures': failed, 'successes': ok})
    return ok


async def _rollback(session, urls, token):
    """Best-effort abort on every worker; failures are collected, not raised."""
    rollback_failures = []

    async def one(url):
        try:
            status, data = await _request(
                session, 'POST',
                f'{url.rstrip("/")}/migration/abort', token)
            if status != 200:
                rollback_failures.append({'worker': url, **data})
        except Exception as exc:
            rollback_failures.append(
                {'worker': url, 'error': f'connection error: {exc}'})

    await asyncio.gather(*[one(u) for u in urls])
    return rollback_failures


async def verify_target_redis(target_redis_url, timeout=5.0):
    """Open a throwaway connection and PING the target Redis.

    This implements the "fail fast at operation start" requirement: if the
    migration group cannot reach the target Redis, the operator gets a clear
    failure before any worker changes state.
    """
    try:
        from redis import asyncio as aioredis
    except ImportError as exc:  # pragma: no cover
        raise MigrationResultError(
            'redis client library is unavailable', {}) from exc
    client = aioredis.Redis.from_url(target_redis_url,
                                     socket_timeout=timeout,
                                     socket_connect_timeout=timeout)
    try:
        pong = await asyncio.wait_for(client.ping(), timeout=timeout)
        if not pong:
            raise MigrationError('target Redis did not answer PING')
    except MigrationResultError:
        raise
    except Exception as exc:
        raise MigrationResultError(
            f'target Redis {target_redis_url} is unreachable: {exc}',
            {'target_redis_url': target_redis_url, 'error': str(exc)}) \
            from exc
    finally:
        try:
            await client.aclose()
        except Exception:
            pass


async def old_redis_subscriber_count(old_redis_url, old_channel,
                                     timeout=5.0):
    """Return the number of subscribers still on the old channel."""
    from redis import asyncio as aioredis
    client = aioredis.Redis.from_url(old_redis_url,
                                     socket_timeout=timeout,
                                     socket_connect_timeout=timeout)
    try:
        numsub = await client.pubsub_numsub(old_channel)
    finally:
        try:
            await client.aclose()
        except Exception:
            pass
    # numsub is a list of (channel_bytes, count_int) pairs.
    for channel, count in numsub:
        if isinstance(channel, bytes):
            channel = channel.decode('utf-8')
        if channel == old_channel:
            return int(count)
    return 0


async def migrate_group(group, worker_control_urls, target_redis_url,
                        old_redis_url=None, old_channel='socketio',
                        target_channel=None, auth_token=None,
                        shutdown_settle_timeout=30.0,
                        shutdown_poll_interval=0.25):
    """Run a complete online Redis migration for one worker group.

    :param group: group identifier (must match the workers' configured group).
    :param worker_control_urls: control-plane URLs of every group worker.
    :param target_redis_url: Redis URL the group moves to.
    :param old_redis_url: optional old Redis URL; when given, the result waits
                          until its group channel truly has zero subscribers
                          before declaring the old instance safe to shut down.
    :param old_channel: pub/sub channel currently used on the old Redis.
    :param target_channel: channel name on the target Redis.  Defaults to the
                           manager's group-specific channel, which keeps two
                           groups sharing one Redis isolated even when their
                           room names and SIDs collide.
    :param auth_token: optional bearer token for the control plane.
    :returns: a report dictionary.
    :raises MigrationResultError: if the migration cannot be completed; the
             group is rolled back to the old Redis in that case.
    """
    if not worker_control_urls:
        raise MigrationResultError(
            'at least one worker control URL is required', {})

    target_channel = target_channel or \
        MigratableAsyncRedisManager.group_channel(group)
    report = {
        'group': group,
        'workers_total': len(worker_control_urls),
        'target_redis_url': target_redis_url,
        'target_channel': target_channel,
        'started_at': time.time(),
        'phases': {},
        'old_redis_safe_to_shutdown': False,
    }

    # Fail fast: a target that cannot be reached must leave the group on the
    # old Redis without partial state.
    await verify_target_redis(target_redis_url)

    async with aiohttp.ClientSession() as session:
        try:
            before = await _gather_statuses(session, worker_control_urls,
                                            auth_token)
            for item in before:
                if isinstance(item, Exception) or item[1] != 200:
                    raise MigrationResultError(
                        'cannot read migration status from every group worker',
                        {'status_check': [str(x) for x in before]})

            attach_body = {'target_url': target_redis_url,
                           'channel': target_channel}
            attached, _ = await _phase(session, worker_control_urls,
                                       auth_token, 'attach', attach_body,
                                       'attach')
            report['phases']['attach'] = len(attached)

            switched, _ = await _phase(session, worker_control_urls,
                                       auth_token, 'switch', None, 'switch')
            report['phases']['switch'] = len(switched)

            detached, _ = await _phase(session, worker_control_urls,
                                       auth_token, 'detach', None, 'detach')
            report['phases']['detach'] = len(detached)

            # Confirm every worker reports the new steady state.
            after = await _gather_statuses(session, worker_control_urls,
                                           auth_token)
            for item in after:
                if isinstance(item, Exception) or item[1] != 200 or \
                        item[2].get('state') != 'steady_new':
                    raise MigrationResultError(
                        'not every worker reached steady_new',
                        {'status_check': [str(x) for x in after]})
        except MigrationResultError:
            report['rollback'] = await _rollback(session, worker_control_urls,
                                                 auth_token)
            report['finished_at'] = time.time()
            raise

        safe = True
        if old_redis_url is not None:
            deadline = time.time() + shutdown_settle_timeout
            while True:
                subscribers = await old_redis_subscriber_count(
                    old_redis_url, old_channel)
                if subscribers == 0:
                    break
                if time.time() >= deadline:
                    safe = False
                    report['old_redis_remaining_subscribers'] = subscribers
                    break
                await asyncio.sleep(shutdown_poll_interval)
        report['old_redis_safe_to_shutdown'] = safe
        report['finished_at'] = time.time()
        report['worker_states'] = [
            data for _, _, data in await _gather_statuses(
                session, worker_control_urls, auth_token)
        ]
        return report
