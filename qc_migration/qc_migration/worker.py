"""Quality-inspection Socket.IO worker process.

Each worker runs two services in one asyncio loop:

1. the Socket.IO server backed by
   :class:`qc_migration.MigratableAsyncRedisManager` -- terminals keep their
   long-lived Socket.IO connections here;
2. the migration control-plane aiohttp app.

Business events intentionally mirror the scenario in the ticket:

* terminals join a review room and emit ``submit_review`` for the entries the
  station pushes;
* a business client can ask the worker to push a JSON room event
  (``review_entry``) or issue a server-initiated directed ``call()``
  (``request_recheck``) to a specific terminal and report the acknowledgement.

Nothing in this module changes the client-facing Socket.IO protocol; the
migration machinery is entirely internal.
"""

import argparse
import asyncio
import json
import logging
import os
import uuid

import socketio
from aiohttp import web

from .business_api import add_business_routes
from .control import create_control_app
from .manager import MigratableAsyncRedisManager
from .review_api import add_review_routes
from .review_events import ReviewEventStore
from .review_ledger import ReviewLedger
from .review_queue import ReviewQueue


def create_worker(group, worker_id, redis_url, channel='socketio',
                  control_port=9001, sio_port=8080, auth_token=None,
                  redis_factory=None, log_level=logging.INFO,
                  namespaces=('/', '/qc-review'), ledger_dir=None):
    """Construct the worker's Socket.IO server, manager and aiohttp apps."""
    logging.basicConfig(
        level=log_level,
        format=f'%(asctime)s {group}/{worker_id} %(levelname)s %(message)s')
    logger = logging.getLogger(f'worker.{group}.{worker_id}')

    manager = MigratableAsyncRedisManager(
        url=redis_url, channel=channel, group=group,
        redis_factory=redis_factory)
    sio = socketio.AsyncServer(client_manager=manager,
                               async_handlers=True,
                               logger=log_level <= logging.DEBUG,
                               engineio_logger=False)
    app = web.Application()
    sio.attach(app)

    # One durable local ledger per worker.  Every successful submit_review
    # ack corresponds to one fsynced ledger entry; the directory survives
    # worker restarts so supervisors can page and re-export old opinions.
    if ledger_dir is None:
        ledger_dir = os.environ.get(
            'QC_LEDGER_DIR',
            os.path.join(os.getcwd(), 'qc-ledger', group, worker_id))
    ledger = ReviewLedger(ledger_dir)
    app['review_ledger'] = ledger

    # Durable supervisor review queue bound to this worker's ledger.  It
    # shares the ledger's serialization lock and keeps private copies of
    # enqueued opinions' original JSON, so compaction cannot remove a
    # queued opinion before adjudication.
    review_queue = ReviewQueue(ledger)
    app['review_queue'] = review_queue

    # Durable change-event journal with named, resumable subscriptions for
    # the external audit programs.  It journals one event per committed
    # opinion (payload referenced, not copied) and one per committed ruling
    # batch (full receipt), and pins the ledger segments an unacknowledged
    # event can still reference, so offline programs catch up in order even
    # after compaction.
    review_events = ReviewEventStore(ledger, review_queue)
    app['review_events'] = review_events

    state = {'review_seq': 0, 'call_seq': 0}

    async def _persist_review(sid, data):
        """Durably store an opinion before the terminal is acknowledged."""
        # The ledger does blocking fsync I/O; keep the event loop responsive.
        seq = await asyncio.to_thread(ledger.append, data, sid)
        logger.info('review persisted seq=%d sid=%s', seq, sid)
        return {'ok': True, 'received_by': worker_id, 'seq': seq,
                'echo': data}

    class _ReviewNamespace(socketio.AsyncNamespace):
        def __init__(self, namespace):
            super().__init__(namespace)

        async def on_connect(self, sid, environ):
            logger.info('terminal connected ns=%s sid=%s',
                        self.namespace, sid)

        async def on_join_room(self, sid, data):
            room = data['room']
            await self.enter_room(sid, room)
            logger.info('sid=%s joined room=%s ns=%s',
                        sid, room, self.namespace)
            return {'ok': True, 'sid': sid, 'room': room,
                    'namespace': self.namespace}

        async def on_leave_room(self, sid, data):
            await self.leave_room(sid, data['room'])
            return {'ok': True}

        async def on_submit_review(self, sid, data):
            return await _persist_review(sid, data)

    for ns in namespaces:
        if ns == '/':
            continue  # default namespace uses the @sio.event handlers below
        sio.register_namespace(_ReviewNamespace(ns))

    @sio.event
    async def connect(sid, environ):
        logger.info('terminal connected sid=%s', sid)

    @sio.event
    async def join_room(sid, data):
        room = data['room']
        namespace = data.get('namespace', '/')
        await sio.enter_room(sid, room, namespace=namespace)
        logger.info('sid=%s joined room=%s ns=%s', sid, room, namespace)
        return {'ok': True, 'sid': sid, 'room': room}

    @sio.event
    async def leave_room(sid, data):
        await sio.leave_room(sid, data['room'],
                             namespace=data.get('namespace', '/'))
        return {'ok': True}

    @sio.event
    async def submit_review(sid, data):
        # Terminal -> worker acknowledgement for ordinary pushed entries.
        # The opinion is fsynced to the local ledger before the ack is sent,
        # so every success echo maps to one durable, exportable record.
        logger.info('review submitted by sid=%s payload=%r', sid, data)
        return await _persist_review(sid, data)

    @sio.event
    async def delayed_ack_ready(sid, data):
        """Test hook: terminals announce they will answer a call late."""
        logger.info('delayed ack announced sid=%s %r', sid, data)
        return {'ok': True}

    async def push_room_event(room, payload, namespace='/', skip_sid=None):
        state['review_seq'] += 1
        # event_id is globally unique so terminals can reconcile every push
        # exactly once even though the human-facing seq is per-worker.
        envelope = {'event_id': uuid.uuid4().hex,
                    'seq': state['review_seq'], 'group': group,
                    'worker': worker_id, 'payload': payload}
        await sio.emit('review_entry', envelope, room=room,
                       namespace=namespace, skip_sid=skip_sid)
        return envelope

    async def directed_call(target_sid, payload, namespace='/', timeout=60):
        state['call_seq'] += 1
        envelope = {'call_id': uuid.uuid4().hex,
                    'call_seq': state['call_seq'], 'group': group,
                    'worker': worker_id, 'payload': payload}
        result = await sio.call('request_recheck', envelope, to=target_sid,
                                namespace=namespace, timeout=timeout)
        return {'request': envelope, 'ack': result, 'answered_to': worker_id}

    # Expose helpers to the test/demo driver through the app.
    app['push_room_event'] = push_room_event
    app['directed_call'] = directed_call
    app['sio'] = sio
    app['manager'] = manager
    app['group'] = group
    app['worker_id'] = worker_id
    app['ledger_dir'] = ledger_dir
    add_business_routes(app)
    add_review_routes(app)

    control_app = create_control_app(manager, auth_token=auth_token)

    async def _close_ledger(_app):
        # Flush the active segment; persisted state already lives on disk.
        await asyncio.to_thread(ledger.close)
        await asyncio.to_thread(review_queue.close)
        await asyncio.to_thread(review_events.close)

    app.on_cleanup.append(_close_ledger)

    async def start():
        # The upstream server only calls manager.initialize() when the first
        # terminal connects.  A worker with no local terminal yet must still
        # subscribe to the group Redis channel, otherwise room events and
        # directed calls routed through it would be silently dropped. Make
        # initialization eager and idempotent.
        if not getattr(sio, 'manager_initialized', False):
            sio.manager_initialized = True
            manager.initialize()
        # Let the eagerly-created endpoint consumer start before we accept
        # traffic.
        await asyncio.sleep(0)
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, '0.0.0.0', sio_port)
        await site.start()
        control_runner = web.AppRunner(control_app)
        await control_runner.setup()
        control_site = web.TCPSite(control_runner, '0.0.0.0', control_port)
        await control_site.start()
        logger.info('serving sio on :%d, control on :%d, redis=%s',
                    sio_port, control_port, redis_url)
        return runner, control_runner

    return {
        'sio': sio, 'app': app, 'control_app': control_app,
        'manager': manager, 'start': start, 'logger': logger,
        'push_room_event': push_room_event,
        'directed_call': directed_call,
        'review_ledger': ledger,
        'review_queue': review_queue,
        'review_events': review_events,
    }


def main(argv=None):  # pragma: no cover - thin CLI wrapper
    parser = argparse.ArgumentParser(description='QC Socket.IO worker')
    parser.add_argument('--group', default=os.environ.get('QC_GROUP', 'qc-a'))
    parser.add_argument('--worker-id',
                        default=os.environ.get('QC_WORKER_ID', 'worker-1'))
    parser.add_argument('--redis-url',
                        default=os.environ.get('QC_REDIS_URL',
                                               'redis://localhost:6379/0'))
    parser.add_argument('--channel',
                        default=os.environ.get('QC_CHANNEL', 'socketio'))
    parser.add_argument('--sio-port', type=int,
                        default=int(os.environ.get('QC_SIO_PORT', '8080')))
    parser.add_argument('--control-port', type=int,
                        default=int(os.environ.get('QC_CONTROL_PORT', '9001')))
    parser.add_argument('--auth-token',
                        default=os.environ.get('QC_CONTROL_TOKEN'))
    parser.add_argument('--ledger-dir',
                        default=os.environ.get('QC_LEDGER_DIR'),
                        help='directory for the durable review ledger')
    parser.add_argument('--debug', action='store_true')
    args = parser.parse_args(argv)

    worker = create_worker(
        args.group, args.worker_id, args.redis_url, channel=args.channel,
        control_port=args.control_port, sio_port=args.sio_port,
        auth_token=args.auth_token, ledger_dir=args.ledger_dir,
        log_level=logging.DEBUG if args.debug else logging.INFO)

    async def run():
        runners = await worker['start']()
        try:
            while True:
                await asyncio.sleep(3600)
        finally:
            for runner in runners:
                await runner.cleanup()
            await worker['manager'].shutdown()

    asyncio.run(run())


if __name__ == '__main__':  # pragma: no cover
    main()
