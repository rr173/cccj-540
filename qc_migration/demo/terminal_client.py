#!/usr/bin/env python3
"""Standalone terminal (QC station) process.

Connects to one worker over the standard Socket.IO client protocol, joins a
room, records every room event and directed call it receives, and writes a
JSON receipt on graceful shutdown.  An optional ack delay keeps a directed
call outstanding until an external release file appears, which the
acceptance harness uses to prove an in-flight call survives the Redis
cut-over and the old Redis being powered off.

The Socket.IO SID is server-allocated and cannot be forced by a real client;
preservation of SIDs across the migration is instead guaranteed by the fact
that this process never reconnects, and is additionally asserted with
deterministic SIDs in the in-process test suite.
"""

import argparse
import asyncio
import json
import os
import signal

import socketio


async def run(args):
    sio = socketio.AsyncClient(reconnection=False, logger=False,
                               engineio_logger=False)
    state = {'events': [], 'calls': [], 'acks': [], 'sid': None}
    stop = asyncio.Event()

    @sio.event
    async def connect():
        state['sid'] = sio.get_sid(namespace=args.namespace)
        print(f'{args.name}: connected sid={state["sid"]}', flush=True)

    @sio.event(namespace=args.namespace)
    async def review_entry(data):
        state['events'].append(data)

    @sio.event(namespace=args.namespace)
    async def request_recheck(data):
        state['calls'].append(data)
        call_seq = data.get('call_seq')
        if args.ack_delay > 0:
            # Hold the acknowledgement until the harness creates the release
            # file, polling frequently; ack_delay is only a safety upper bound.
            release_file = os.path.join(
                os.path.dirname(args.out) or '.',
                f'{args.name}.release')
            deadline = asyncio.get_running_loop().time() + args.ack_delay
            while not os.path.exists(release_file):
                if asyncio.get_running_loop().time() >= deadline:
                    break
                await asyncio.sleep(0.1)
        ack = {'terminal': args.name, 'sid': state['sid'],
               'call_seq': call_seq, 'accepted': True}
        state['acks'].append(ack)
        return ack

    def release_all(*_):
        # Also support an explicit signal-based release.
        release_file = os.path.join(os.path.dirname(args.out) or '.',
                                    f'{args.name}.release')
        open(release_file, 'w').write('go')

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    loop.add_signal_handler(signal.SIGUSR1, release_all)

    await sio.connect(args.url, namespaces=[args.namespace],
                      transports=['websocket'])
    await sio.call('join_room',
                   {'room': args.room, 'namespace': args.namespace},
                   namespace=args.namespace, timeout=10)
    sid_after_join = sio.get_sid(namespace=args.namespace)
    state['sid_after_join'] = sid_after_join

    async def periodic_flush():
        # Write the receipt continuously so external drivers can discover the
        # live SID and observe events while this process stays connected.
        while not stop.is_set():
            try:
                with open(args.out, 'w') as fh:
                    json.dump(state, fh, indent=2)
            except Exception:
                pass
            try:
                await asyncio.wait_for(stop.wait(), timeout=0.5)
            except asyncio.TimeoutError:
                pass

    flusher = asyncio.create_task(periodic_flush())
    await stop.wait()
    await flusher
    # Final flush after the stop signal.
    with open(args.out, 'w') as fh:
        json.dump(state, fh, indent=2)
    await sio.disconnect()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--name', required=True)
    parser.add_argument('--url', required=True)
    parser.add_argument('--room', required=True)
    parser.add_argument('--namespace', default='/')
    parser.add_argument('--force-sid', default=None,
                        help='accepted for interface symmetry; real SIDs are '
                             'server-allocated')
    parser.add_argument('--ack-delay', type=float, default=0.0)
    parser.add_argument('--out', required=True)
    args = parser.parse_args()
    asyncio.run(run(args))


if __name__ == '__main__':
    main()
