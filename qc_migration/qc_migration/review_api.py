"""HTTP routes for the supervisor-facing review ledger.

These routes live on the worker's main aiohttp application (the same process
that serves Socket.IO terminals) and give the quality supervisor a durable
handle over the opinions terminals submit with ``submit_review``:

``POST /reviews/exports``
    open an export pinned to the current complete commit point.  Returns an
    ``export_id`` plus a secret ``token`` that must be presented on every
    subsequent page/close call.

``GET  /reviews/exports/{id}/pages?cursor=&limit=``
    read one page in sequence-number order.  The response carries the
    records, the ``next_cursor`` to pass back and a ``done`` flag.  Omitting
    ``cursor`` resumes at the position persisted server-side, so paging
    continues across worker restarts.

``POST /reviews/exports/{id}/close``
    close an export and release the history only it was pinning.

``POST /reviews/compact``   body: ``{"cutoff": N}``
    organize away every entry with ``seq <= N``; later exports only see
    records above the cutoff while open exports keep their own snapshot.

``GET  /reviews/status``
    inspect the ledger (watermarks, segments, open exports and disk usage),
    the review queue and the subscription store.

The supervisor review-queue routes (enqueue / pending list / idempotent
batch adjudication / receipts) are attached by ``add_queue_routes`` and the
audit-program subscription routes (open / list / read events / acknowledge)
by ``add_subscription_routes``; both are pulled in here so a worker only
calls ``add_review_routes``.

All responses are JSON.  Unknown/invalid export credentials return 404, the
two-export limit returns 409 and bad request parameters return 400.
"""

import asyncio
import json

from aiohttp import web

from .queue_api import add_queue_routes
from .review_ledger import (
    CompactionError,
    ExportLimitError,
    ExportNotFound,
    LedgerError,
    MAX_PAGE_SIZE,
)
from .subscription_api import add_subscription_routes


def _json_error(exc, status):
    return web.Response(
        status=status,
        text=json.dumps({'error': str(exc)}),
        content_type='application/json')


async def _json_body(request):
    try:
        body = await request.json()
    except Exception as exc:
        raise web.HTTPBadRequest(
            text=json.dumps({'error': f'invalid JSON body: {exc}'}),
            content_type='application/json')
    return body if isinstance(body, dict) else {}


async def open_export(request):
    ledger = request.app['review_ledger']
    try:
        credential = await asyncio.to_thread(ledger.open_export)
    except ExportLimitError as exc:
        return _json_error(exc, web.HTTPConflict.status_code)
    return web.json_response({'ok': True, 'export': credential})


async def read_export_page(request):
    ledger = request.app['review_ledger']
    export_id = request.match_info['export_id']
    body = {}
    if request.can_read_body:
        try:
            body = await request.json()
            if not isinstance(body, dict):
                body = {}
        except Exception:
            body = {}
    token = body.get('token') or request.query.get('token')
    if not token:
        raise web.HTTPBadRequest(
            text=json.dumps({'error': 'token is required'}),
            content_type='application/json')

    try:
        limit = int(request.query.get(
            'limit', body.get('limit', 100)))
    except (TypeError, ValueError):
        raise web.HTTPBadRequest(
            text=json.dumps(
                {'error': f'limit must be an integer <= {MAX_PAGE_SIZE}'}),
            content_type='application/json')

    cursor = body.get('cursor')
    if cursor is None and request.query.get('cursor') is not None:
        try:
            cursor = int(request.query['cursor'])
        except (TypeError, ValueError):
            raise web.HTTPBadRequest(
                text=json.dumps({'error': 'cursor must be an integer'}),
                content_type='application/json')

    try:
        page = await asyncio.to_thread(
            ledger.read_page, export_id, token, limit, cursor)
    except ExportNotFound as exc:
        return _json_error(exc, web.HTTPNotFound.status_code)
    except LedgerError as exc:
        return _json_error(exc, web.HTTPInternalServerError.status_code)
    return web.json_response({'ok': True, 'page': page})


async def close_export(request):
    ledger = request.app['review_ledger']
    export_id = request.match_info['export_id']
    body = await _json_body(request)
    token = body.get('token') or request.query.get('token')
    if not token:
        raise web.HTTPBadRequest(
            text=json.dumps({'error': 'token is required'}),
            content_type='application/json')
    try:
        result = await asyncio.to_thread(
            ledger.close_export, export_id, token)
    except ExportNotFound as exc:
        return _json_error(exc, web.HTTPNotFound.status_code)
    return web.json_response({'ok': True, 'closed': result})


async def compact(request):
    ledger = request.app['review_ledger']
    body = await _json_body(request)
    if 'cutoff' not in body:
        raise web.HTTPBadRequest(
            text=json.dumps({'error': 'cutoff is required'}),
            content_type='application/json')
    try:
        cutoff = int(body['cutoff'])
    except (TypeError, ValueError):
        raise web.HTTPBadRequest(
            text=json.dumps({'error': 'cutoff must be an integer'}),
            content_type='application/json')
    try:
        result = await asyncio.to_thread(ledger.compact, cutoff)
    except CompactionError as exc:
        return _json_error(exc, web.HTTPConflict.status_code)
    return web.json_response({'ok': True, 'compaction': result})


async def status(request):
    ledger_state = await asyncio.to_thread(
        request.app['review_ledger'].status)
    payload = {'ok': True, 'ledger': ledger_state}
    queue = request.app.get('review_queue')
    if queue is not None:
        payload['queue'] = await asyncio.to_thread(queue.status)
    events = request.app.get('review_events')
    if events is not None:
        payload['subscriptions'] = await asyncio.to_thread(events.status)
    return web.json_response(payload)


def add_review_routes(app):
    """Attach the supervisor review-ledger routes to a worker app."""
    app.router.add_post('/reviews/exports', open_export)
    app.router.add_get('/reviews/exports/{export_id}/pages',
                       read_export_page)
    app.router.add_post('/reviews/exports/{export_id}/close', close_export)
    app.router.add_post('/reviews/compact', compact)
    app.router.add_get('/reviews/status', status)
    # Supervisor review queue (enqueue / pending list / idempotent batch
    # adjudication / receipts), including its path and field-name aliases.
    add_queue_routes(app)
    # Resumable business-change subscriptions for external audit programs.
    add_subscription_routes(app)
    return app


__all__ = ['add_review_routes', 'add_queue_routes', 'add_subscription_routes',
           'LedgerError']
