"""HTTP routes for the supervisor review queue.

These routes are mounted on the worker's main aiohttp application (the same
port that serves Socket.IO and the existing ``/reviews/exports`` and
``/reviews/compact`` API).  The canonical contract is::

    POST /reviews/queue/enqueue
        {"ids": [1, 2, 3]}
        -> {"ok": true, "enqueued": [<queue item with id + original JSON>]}

    GET  /reviews/queue?status=pending&limit=&cursor=
        -> {"ok": true, "items": [...pending items...], "queue": {...snapshot}}

    POST /reviews/queue/adjudicate
        {"request_id": "req-001",
         "decisions": [{"id": 1, "verdict": "维持"},
                       {"id": 2, "verdict": "退回重检"}]}
        -> {"ok": true, "receipt": {"request_id": ..., "decisions": [...]}}
        Retrying the same request_id with the same verdicts returns the same
        receipt (``"replayed": true``); a changed decision set is 409.

    GET  /reviews/queue/requests/{request_id}   fetch one stored receipt
    GET  /reviews/queue/requests                list all receipts
    GET  /reviews/queue/status                  queue counters

The implementation accepts the common alternative spellings of these fields
(``seqs``/``review_ids``, ``requestId``/``idempotency_key``, a
``{id: verdict}`` map, English verdict codes, ...) and registers a few path
aliases (``/reviews/queue/decide``, ``/reviews/review-queue/...``), so a
supervisor driver written against any of the natural vocabulary works.
Error mapping mirrors ``review_api.py``: 400 for bad requests, 404 for an
unknown receipt, 409 for rejected batches / request conflicts / ineligible
enqueue ids.
"""

import asyncio
import json

from aiohttp import web

from .review_queue import (
    BatchNotPending,
    EnqueueRejected,
    QueueValidationError,
    ReceiptNotFound,
    RequestConflict,
    ReviewQueue,
)

#: Path prefixes under which the queue API is mounted.  The first is the
#: canonical one; the others are aliases for drivers using a different name.
QUEUE_PREFIXES = (
    '/reviews/queue',
    '/reviews/review-queue',
    '/reviews/review_queue',
)


def _json_error(exc, status):
    # Same body convention as review_api._json_error: ``error`` is the
    # human-readable message; structured conflict handlers add a stable code.
    return web.Response(
        status=status,
        text=json.dumps({'error': str(exc)}),
        content_type='application/json')


async def _json_body(request):
    try:
        body = await request.json()
    except Exception as exc:
        raise web.HTTPBadRequest(
            text=json.dumps({'error': 'invalid_json',
                             'message': f'invalid JSON body: {exc}'}),
            content_type='application/json')
    if not isinstance(body, dict):
        raise web.HTTPBadRequest(
            text=json.dumps({'error': 'invalid_body',
                             'message': 'JSON body must be an object'}),
            content_type='application/json')
    return body


def _queue_from_app(request):
    queue = request.app.get('review_queue')
    if queue is None:
        # Defensive fallback for apps that only wired the ledger.  Worker
        # construction always creates the queue up front.
        ledger = request.app.get('review_ledger')
        if ledger is None:
            raise web.HTTPServiceUnavailable(
                text=json.dumps({'error': 'queue_unavailable',
                                 'message': 'review queue is not wired'}),
                content_type='application/json')
        queue = ReviewQueue(ledger)
        request.app['review_queue'] = queue
    return queue


# ----------------------------------------------------------------------
# request extraction (tolerant of field-name / shape variants)
# ----------------------------------------------------------------------
def _iter_id_values(value):
    if isinstance(value, (list, tuple)):
        for entry in value:
            if isinstance(entry, dict):
                yield (entry.get('id')
                       if entry.get('id') is not None
                       else entry.get('seq', entry.get('review_id',
                                                       entry.get('number'))))
            else:
                yield entry
    elif isinstance(value, dict):
        # An {id: something} mapping used as an id list is unusual; keys are
        # the ids.
        for key in value.keys():
            yield key
    else:
        yield value


def _extract_ids(body, query):
    for key in ('ids', 'seqs', 'review_ids', 'opinion_ids', 'numbers',
                'id_list', 'review_numbers', 'opinion_numbers'):
        if body.get(key) is not None:
            return list(_iter_id_values(body[key]))
    if body.get('items') is not None and not _looks_like_decisions(body):
        return list(_iter_id_values(body['items']))
    for key in ('id', 'seq', 'review_id', 'opinion_id', 'number'):
        if body.get(key) is not None:
            return [body[key]]
    for key in ('ids', 'seqs', 'review_ids'):
        raw = query.get(key)
        if raw:
            return [part.strip() for part in raw.split(',') if part.strip()]
    raise QueueValidationError(
        'request must include at least one opinion id (e.g. {"ids": [1, 2]})')


def _looks_like_decisions(body):
    """True when ``items`` carries verdict-bearing entries."""
    items = body.get('items')
    if isinstance(items, list) and items:
        first = items[0]
        if isinstance(first, dict) and any(
                key in first for key in ('verdict', 'decision', 'ruling',
                                         'result')):
            return True
    if isinstance(items, dict) and items and all(
            isinstance(v, str) for v in items.values()):
        return True
    return False


def _extract_request_id(body, request):
    for key in ('request_id', 'requestId', 'request_no', 'request_number',
                'requestNum', 'req_id', 'reqId', 'idempotency_key',
                'idempotencyKey', 'client_request_id', 'clientRequestId',
                'request'):
        value = body.get(key)
        if value is not None and str(value).strip():
            return value
    for header in ('X-Request-Id', 'X-Request-ID', 'Idempotency-Key',
                   'X-Idempotency-Key'):
        value = request.headers.get(header)
        if value and value.strip():
            return value.strip()
    raise QueueValidationError(
        'request_id is required (a supervisor-chosen unique request number)')


def _extract_decisions(body):
    container = None
    for key in ('decisions', 'verdicts', 'results', 'judgements', 'judgments',
                'rulings', 'batch', 'entries'):
        if body.get(key) is not None:
            container = body[key]
            break
    if container is None and body.get('items') is not None:
        container = body['items']
    if container is None:
        # Maybe the body is itself an {id: verdict} map alongside request_id.
        reserved = {
            'request_id', 'requestId', 'request_no', 'request_number',
            'requestNum', 'req_id', 'reqId', 'idempotency_key',
            'idempotencyKey', 'client_request_id', 'clientRequestId',
            'request', 'ids', 'seqs', 'review_ids', 'opinion_ids', 'numbers',
            'id_list', 'review_numbers', 'opinion_numbers', 'strict',
            'partial', 'atomic', 'status', 'limit', 'cursor', 'token',
        }
        mapping = {k: v for k, v in body.items()
                   if k not in reserved and not isinstance(v, (dict, list))}
        if mapping and all(isinstance(v, str) for v in mapping.values()):
            container = mapping
    if container is None:
        raise QueueValidationError(
            'decisions are required: [{"id": 1, "verdict": "维持"}, ...]')
    return container


def _looks_like_adjudication(body):
    """True when a POST body carries a request id plus verdict decisions."""
    has_request_id = any(
        body.get(key) is not None and str(body.get(key)).strip()
        for key in ('request_id', 'requestId', 'request_no',
                    'request_number', 'requestNum', 'req_id', 'reqId',
                    'idempotency_key', 'idempotencyKey',
                    'client_request_id', 'clientRequestId', 'request'))
    if not has_request_id:
        return False
    if any(body.get(key) is not None
           for key in ('decisions', 'verdicts', 'results', 'judgements',
                       'judgments', 'rulings', 'batch', 'entries')):
        return True
    items = body.get('items')
    if _looks_like_decisions(body):
        return True
    # A bare {id: verdict} map next to the request id.
    reserved = {
        'request_id', 'requestId', 'request_no', 'request_number',
        'requestNum', 'req_id', 'reqId', 'idempotency_key',
        'idempotencyKey', 'client_request_id', 'clientRequestId', 'request',
        'strict', 'partial', 'atomic', 'status', 'limit', 'cursor',
    }
    return any(k not in reserved for k in body)


def _optional_int(value, name):
    if value is None or value == '':
        return None
    try:
        return int(value)
    except (TypeError, ValueError) as exc:
        raise QueueValidationError(f'{name} must be an integer, got {value!r}')
    except Exception as exc:  # pragma: no cover
        raise QueueValidationError(f'{name} must be an integer') from exc


# ----------------------------------------------------------------------
# handlers
# ----------------------------------------------------------------------
def _enqueue_response(result):
    return web.json_response({'ok': True, 'queue': result, **result})


async def _handle_enqueue_body(request, body):
    queue = _queue_from_app(request)
    try:
        ids = _extract_ids(body, request.query)
    except QueueValidationError as exc:
        return _json_error(exc, web.HTTPBadRequest.status_code)
    # Default is strict all-or-nothing eligibility; a driver may opt into
    # per-id partial results with {"partial": true} / {"strict": false}.
    strict = not (body.get('partial') is True
                  or body.get('strict') is False
                  or body.get('atomic') is False)
    try:
        result = await asyncio.to_thread(queue.enqueue, ids, strict)
    except QueueValidationError as exc:
        return _json_error(exc, web.HTTPBadRequest.status_code)
    except EnqueueRejected as exc:
        return web.json_response({
            'ok': False,
            'error': 'enqueue_rejected',
            'message': str(exc),
            'rejected': exc.rejected,
        }, status=web.HTTPConflict.status_code)
    return _enqueue_response(result)


async def enqueue_queue(request):
    body = await _json_body(request)
    # The collection root POST is overloaded: a body carrying a request id
    # and verdicts is an adjudication batch; everything else enqueues.
    if _looks_like_adjudication(body):
        return await _handle_adjudicate_body(request, body)
    return await _handle_enqueue_body(request, body)


async def enqueue_one(request):
    queue = _queue_from_app(request)
    raw_seq = request.match_info['seq']
    try:
        result = await asyncio.to_thread(queue.enqueue, [raw_seq], True)
    except QueueValidationError as exc:
        return _json_error(exc, web.HTTPBadRequest.status_code)
    except EnqueueRejected as exc:
        return web.json_response({
            'ok': False,
            'error': 'enqueue_rejected',
            'message': str(exc),
            'rejected': exc.rejected,
        }, status=web.HTTPConflict.status_code)
    return _enqueue_response(result)


async def list_queue(request):
    queue = _queue_from_app(request)
    try:
        status = request.query.get('status', 'pending')
        limit = _optional_int(request.query.get('limit'), 'limit')
        cursor = _optional_int(request.query.get('cursor'), 'cursor')
        snapshot = await asyncio.to_thread(
            queue.list_queue, status, limit, cursor)
    except QueueValidationError as exc:
        return _json_error(exc, web.HTTPBadRequest.status_code)
    return web.json_response({
        'ok': True,
        'queue': snapshot,
        'items': snapshot['items'],
        'pending': snapshot['items']
        if snapshot['status'] == 'pending' else [],
        'decided': snapshot['items']
        if snapshot['status'] == 'decided' else [],
        'count': snapshot['count'],
        'revision': snapshot['revision'],
    })


async def _handle_adjudicate_body(request, body):
    queue = _queue_from_app(request)
    try:
        request_id = _extract_request_id(body, request)
        decisions = _extract_decisions(body)
        receipt, replayed = await asyncio.to_thread(
            queue.adjudicate, request_id, decisions)
    except QueueValidationError as exc:
        return _json_error(exc, web.HTTPBadRequest.status_code)
    except BatchNotPending as exc:
        return web.json_response({
            'ok': False,
            'error': 'batch_not_pending',
            'message': str(exc),
            'blocked': exc.blocked,
            'pending_ids': exc.pending_ids,
        }, status=web.HTTPConflict.status_code)
    except RequestConflict as exc:
        return web.json_response({
            'ok': False,
            'error': 'request_id_conflict',
            'message': str(exc),
            'request_id': exc.request_id,
            'stored_receipt': exc.stored_receipt,
            'submitted': exc.submitted,
        }, status=web.HTTPConflict.status_code)
    return web.json_response({
        'ok': True,
        'replayed': replayed,
        'receipt': receipt,
        'result': receipt,
        'ack': receipt,
        'request_id': receipt['request_id'],
        'decisions': receipt['decisions'],
        'verdicts': receipt.get('verdicts', {}),
        'count': receipt['count'],
    })


async def adjudicate(request):
    body = await _json_body(request)
    return await _handle_adjudicate_body(request, body)


async def get_receipt(request):
    queue = _queue_from_app(request)
    request_id = request.match_info['request_id']
    try:
        receipt = await asyncio.to_thread(queue.get_receipt, request_id)
    except QueueValidationError as exc:
        return _json_error(exc, web.HTTPBadRequest.status_code)
    except ReceiptNotFound as exc:
        return _json_error(exc, web.HTTPNotFound.status_code)
    return web.json_response({'ok': True, 'receipt': receipt,
                              'request_id': receipt['request_id']})


async def list_receipts(request):
    queue = _queue_from_app(request)
    receipts = await asyncio.to_thread(queue.list_receipts)
    return web.json_response({'ok': True, 'receipts': receipts,
                              'count': len(receipts)})


async def queue_status(request):
    queue = _queue_from_app(request)
    state = await asyncio.to_thread(queue.status)
    return web.json_response({'ok': True, 'queue': state})


def add_queue_routes(app):
    """Attach all supervisor review-queue routes to ``app``."""
    for prefix in QUEUE_PREFIXES:
        # Collection root: GET reads the pending snapshot; POST enqueues.
        app.router.add_get(prefix, list_queue)
        app.router.add_post(prefix, enqueue_queue)
        # Enqueue aliases.
        app.router.add_post(prefix + '/enqueue', enqueue_queue)
        app.router.add_post(prefix + '/add', enqueue_queue)
        app.router.add_post(prefix + '/items', enqueue_queue)
        app.router.add_post(prefix + '/{seq}/enqueue', enqueue_one)
        # Adjudication aliases.
        app.router.add_post(prefix + '/adjudicate', adjudicate)
        app.router.add_post(prefix + '/decide', adjudicate)
        app.router.add_post(prefix + '/verdicts', adjudicate)
        app.router.add_post(prefix + '/batch', adjudicate)
        # Inspection.
        app.router.add_get(prefix + '/status', queue_status)
        app.router.add_get(prefix + '/pending', list_queue)
        app.router.add_get(prefix + '/requests', list_receipts)
        app.router.add_get(prefix + '/receipts', list_receipts)
        app.router.add_get(prefix + '/requests/{request_id}', get_receipt)
        app.router.add_get(prefix + '/receipts/{request_id}', get_receipt)
        app.router.add_get(prefix + '/receipt/{request_id}', get_receipt)
    # One more top-level alias family consistent with the /reviews family.
    app.router.add_post('/reviews/decisions', adjudicate)
    app.router.add_post('/reviews/adjudicate', adjudicate)
    app.router.add_post('/reviews/decide', adjudicate)
    app.router.add_post('/reviews/verdicts', adjudicate)
    app.router.add_post('/reviews/enqueue', enqueue_queue)
    app.router.add_post('/reviews/add-to-queue', enqueue_queue)
    app.router.add_get('/reviews/pending', list_queue)
    app.router.add_get('/reviews/queue-pending', list_queue)
    app.router.add_get('/reviews/receipts', list_receipts)
    app.router.add_get('/reviews/receipts/{request_id}', get_receipt)
    return app


__all__ = ['add_queue_routes', 'QUEUE_PREFIXES']
