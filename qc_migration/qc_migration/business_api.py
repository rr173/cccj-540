"""Business HTTP routes used by the external business-client process.

These routes are deliberately separate from the migration control plane
(:mod:`qc_migration.control`).  They let an out-of-process business client
drive the two real workloads in the ticket:

* ``POST /business/room-event``  -- push an ordinary JSON room event;
* ``POST /business/directed-call`` -- issue a server-initiated ``call()`` to
  one specific terminal and return its acknowledgement.
"""

import json

from aiohttp import web


async def _json_body(request):
    try:
        body = await request.json()
    except Exception as exc:
        raise web.HTTPBadRequest(
            text=json.dumps({'error': f'invalid JSON body: {exc}'}),
            content_type='application/json')
    return body if isinstance(body, dict) else {}


async def room_event(request):
    body = await _json_body(request)
    room = body.get('room')
    if not room:
        raise web.HTTPBadRequest(
            text=json.dumps({'error': 'room is required'}),
            content_type='application/json')
    envelope = await request.app['push_room_event'](
        room, body.get('payload', {}),
        namespace=body.get('namespace', '/'),
        skip_sid=body.get('skip_sid'))
    return web.json_response({'ok': True, 'envelope': envelope})


async def directed_call(request):
    body = await _json_body(request)
    target_sid = body.get('sid')
    if not target_sid:
        raise web.HTTPBadRequest(
            text=json.dumps({'error': 'sid is required'}),
            content_type='application/json')
    try:
        result = await request.app['directed_call'](
            target_sid, body.get('payload', {}),
            namespace=body.get('namespace', '/'),
            timeout=float(body.get('timeout', 60)))
    except Exception as exc:  # surface call timeout as a clean 504
        raise web.HTTPGatewayTimeout(
            text=json.dumps({'error': str(exc)}),
            content_type='application/json')
    return web.json_response({'ok': True, 'result': result})


def add_business_routes(app):
    app.router.add_post('/business/room-event', room_event)
    app.router.add_post('/business/directed-call', directed_call)
    app.router.add_get('/business/ping',
                       lambda request: web.json_response({'ok': True}))
    return app
