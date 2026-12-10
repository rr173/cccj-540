"""HTTP routes for resumable business-change subscriptions.

Mounted on the worker's main aiohttp application alongside the review
ledger and queue routes.  The canonical contract is::

    POST /reviews/subscriptions
        {"name": "audit-1"}
        -> {"ok": true, "created": true, "subscription": {...}}
        Opening is idempotent: re-posting an existing name returns its
        persisted progress (``created: false``) instead of resetting it.

    GET  /reviews/subscriptions
        -> {"ok": true, "subscriptions": [...]}   every program's progress

    GET  /reviews/subscriptions/{name}
        -> {"ok": true, "subscription": {...}}    one program's progress

    GET  /reviews/subscriptions/{name}/events?after=&limit=
        -> {"ok": true, "events": [...], "next": N, "high_watermark": H,
            "done": bool}
        Reads in station order.  Without ``after`` the page starts right
        after the subscription's confirmed watermark, so an offline program
        catches up exactly where it stopped -- including opinions that
        compaction has already removed from new exports.  Opinion events
        carry the opinion number and the original JSON; each adjudication
        batch is one event with the complete receipt.

    POST /reviews/subscriptions/{name}/ack
        {"upto": N}
        -> {"ok": true, "ack": N, "previous_ack": M}
        Confirms the contiguous processed prefix.  The watermark is
        committed atomically; acknowledging an already-covered id is a
        no-op.  Aliases for the target field: ``event_id``, ``ack``,
        ``confirm_upto``, ``last_event_id``.

    GET  /reviews/subscriptions/{name}/status
        Same as ``GET /reviews/subscriptions/{name}``.

Error mapping mirrors ``review_api.py``/``queue_api.py``: 400 for malformed
requests, 404 for an unknown subscription name.
"""

import asyncio
import json

from aiohttp import web

from .review_events import (
    MAX_EVENTS_PAGE,
    ReviewEventStore,
    SubscriptionNotFound,
    SubscriptionValidationError,
)


def _json_error(exc, status):
    return web.Response(
        status=status,
        text=json.dumps({'error': str(exc)}),
        content_type='application/json')


async def _lenient_body(request):
    """Best-effort JSON object body ({} when absent/unparseable)."""
    body = {}
    if request.can_read_body:
        try:
            body = await request.json()
            if not isinstance(body, dict):
                body = {}
        except Exception:
            body = {}
    return body


def _store_from_app(request):
    store = request.app.get('review_events')
    if store is None:
        # Defensive fallback for apps that wired only the ledger/queue.
        ledger = request.app.get('review_ledger')
        if ledger is None:
            raise web.HTTPServiceUnavailable(
                text=json.dumps(
                    {'error': 'subscription store is not wired'}),
                content_type='application/json')
        store = ReviewEventStore(ledger, request.app.get('review_queue'))
        request.app['review_events'] = store
    return store


def _extract_name(body, query):
    for key in ('name', 'subscription', 'subscription_id', 'id', 'program',
                'consumer', 'client', 'audit_program'):
        value = body.get(key)
        if value is not None and str(value).strip():
            return value
    for key in ('name', 'subscription', 'subscription_id'):
        value = query.get(key)
        if value and value.strip():
            return value.strip()
    return None


async def open_subscription(request):
    store = _store_from_app(request)
    body = await _lenient_body(request)
    name = _extract_name(body, request.query)
    if name is None:
        return _json_error(SubscriptionValidationError(
            'subscription name is required (e.g. {"name": "audit-1"})'),
            web.HTTPBadRequest.status_code)
    try:
        result = await asyncio.to_thread(store.open_subscription, name)
    except SubscriptionValidationError as exc:
        return _json_error(exc, web.HTTPBadRequest.status_code)
    return web.json_response({'ok': True, **result})


async def list_subscriptions(request):
    store = _store_from_app(request)
    subscriptions = await asyncio.to_thread(store.list_subscriptions)
    return web.json_response({
        'ok': True,
        'subscriptions': subscriptions,
        'count': len(subscriptions),
    })


async def describe_subscription(request):
    store = _store_from_app(request)
    try:
        subscription = await asyncio.to_thread(
            store.get_subscription, request.match_info['name'])
    except SubscriptionNotFound as exc:
        return _json_error(exc, web.HTTPNotFound.status_code)
    except SubscriptionValidationError as exc:
        return _json_error(exc, web.HTTPBadRequest.status_code)
    return web.json_response({'ok': True, 'subscription': subscription})


async def read_events(request):
    store = _store_from_app(request)
    body = await _lenient_body(request) if request.method == 'POST' else {}
    after = request.query.get('after') or request.query.get('cursor')
    if after is None:
        after = body.get('after', body.get('cursor'))
    raw_limit = request.query.get('limit', body.get('limit', 0))
    try:
        limit = int(raw_limit) or None
    except (TypeError, ValueError):
        raise web.HTTPBadRequest(
            text=json.dumps(
                {'error': f'limit must be an integer <= {MAX_EVENTS_PAGE}'}),
            content_type='application/json')
    kwargs = {}
    if after is not None:
        kwargs['after'] = after
    if limit is not None:
        kwargs['limit'] = limit
    try:
        page = await asyncio.to_thread(
            store.read_events, request.match_info['name'], **kwargs)
    except SubscriptionNotFound as exc:
        return _json_error(exc, web.HTTPNotFound.status_code)
    except SubscriptionValidationError as exc:
        return _json_error(exc, web.HTTPBadRequest.status_code)
    return web.json_response({'ok': True, **page})


def _extract_upto(body, query):
    for key in ('upto', 'event_id', 'ack', 'confirm_upto', 'last_event_id',
                'through', 'cursor'):
        value = body.get(key)
        if value is not None:
            return value
    for key in ('upto', 'event_id', 'ack'):
        value = query.get(key)
        if value is not None and str(value).strip():
            return value
    raise SubscriptionValidationError(
        'the acknowledgement target is required (e.g. {"upto": 42})')


async def acknowledge(request):
    store = _store_from_app(request)
    # Tolerate an empty/unparseable body when the target comes as a query
    # parameter (the export paging routes are lenient the same way).
    body = await _lenient_body(request)
    try:
        upto = _extract_upto(body, request.query)
        result = await asyncio.to_thread(
            store.acknowledge, request.match_info['name'], upto)
    except SubscriptionNotFound as exc:
        return _json_error(exc, web.HTTPNotFound.status_code)
    except SubscriptionValidationError as exc:
        return _json_error(exc, web.HTTPBadRequest.status_code)
    return web.json_response({'ok': True, **result})


def add_subscription_routes(app):
    """Attach the subscription routes to a worker app."""
    app.router.add_post('/reviews/subscriptions', open_subscription)
    app.router.add_get('/reviews/subscriptions', list_subscriptions)
    app.router.add_get('/reviews/subscriptions/{name}', describe_subscription)
    app.router.add_get('/reviews/subscriptions/{name}/events', read_events)
    app.router.add_post('/reviews/subscriptions/{name}/events', read_events)
    app.router.add_post('/reviews/subscriptions/{name}/ack', acknowledge)
    app.router.add_post('/reviews/subscriptions/{name}/confirm', acknowledge)
    app.router.add_get('/reviews/subscriptions/{name}/status',
                       describe_subscription)
    return app


__all__ = ['add_subscription_routes']
