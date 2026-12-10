"""HTTP control plane exposed by every Socket.IO worker.

The endpoints give the operations orchestrator (see
:mod:`qc_migration.orchestrator`) a per-worker handle for the three migration
phases.  All endpoints return JSON; migration failures use HTTP 409 with an
explicit ``error`` field so an operator immediately sees which worker and
phase failed.

Endpoints
---------

``GET  /migration/status``   current migration state of this worker.
``POST /migration/attach``   body: ``{"target_url": ..., "channel": ...}``.
``POST /migration/switch``   flip publishing to the target Redis.
``POST /migration/detach``   close the old Redis connection.
``POST /migration/abort``    roll a partial migration back.
``GET  /healthz``            liveness probe.
"""

import json

from aiohttp import web

from .manager import MigrationError


def create_control_app(manager, auth_token=None):
    """Build an aiohttp application that drives ``manager``.

    :param manager: a :class:`MigratableAsyncRedisManager`.
    :param auth_token: optional bearer token required on mutating endpoints.
    """
    app = web.Application()
    app['manager'] = manager
    app['auth_token'] = auth_token
    app.router.add_get('/healthz', healthz)
    app.router.add_get('/migration/status', status)
    app.router.add_post('/migration/attach', attach)
    app.router.add_post('/migration/switch', switch)
    app.router.add_post('/migration/detach', detach)
    app.router.add_post('/migration/abort', abort)
    return app


def _check_auth(request):
    token = request.app['auth_token']
    if token is None:
        return
    header = request.headers.get('Authorization', '')
    if not header.startswith('Bearer ') or header[7:] != token:
        raise web.HTTPUnauthorized(
            text=json.dumps({'error': 'invalid or missing bearer token'}),
            content_type='application/json')


async def _read_json(request):
    try:
        body = await request.json()
    except Exception as exc:
        raise web.HTTPBadRequest(
            text=json.dumps({'error': f'invalid JSON body: {exc}'}),
            content_type='application/json')
    return body if isinstance(body, dict) else {}


async def healthz(request):
    manager = request.app['manager']
    return web.json_response({'ok': True, 'state': manager.migration_state})


async def status(request):
    return web.json_response(request.app['manager'].migration_status())


async def attach(request):
    _check_auth(request)
    body = await _read_json(request)
    target_url = body.get('target_url')
    if not target_url:
        raise web.HTTPBadRequest(
            text=json.dumps({'error': 'target_url is required'}),
            content_type='application/json')
    manager = request.app['manager']
    try:
        snapshot = await manager.attach_target(
            target_url, target_channel=body.get('channel'),
            timeout=float(body.get('timeout', 10.0)))
    except MigrationError as exc:
        raise web.HTTPConflict(
            text=json.dumps({'error': str(exc),
                             'state': manager.migration_state}),
            content_type='application/json')
    return web.json_response(snapshot)


async def switch(request):
    _check_auth(request)
    manager = request.app['manager']
    try:
        snapshot = await manager.switch_publisher()
    except MigrationError as exc:
        raise web.HTTPConflict(
            text=json.dumps({'error': str(exc),
                             'state': manager.migration_state}),
            content_type='application/json')
    return web.json_response(snapshot)


async def detach(request):
    _check_auth(request)
    manager = request.app['manager']
    try:
        snapshot = await manager.detach_old()
    except MigrationError as exc:
        raise web.HTTPConflict(
            text=json.dumps({'error': str(exc),
                             'state': manager.migration_state}),
            content_type='application/json')
    return web.json_response(snapshot)


async def abort(request):
    _check_auth(request)
    manager = request.app['manager']
    return web.json_response(await manager.abort_migration())
