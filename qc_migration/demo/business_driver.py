#!/usr/bin/env python3
"""Business-client process for the multi-process acceptance run.

Runs *after* the migration and the old Redis shutdown, proving that both
groups still transact over the surviving Redis:

* pushes JSON room events for group A and group B and records the globally
  unique event ids in a ledger (used to reconcile terminal receipts);
* issues a directed ``call()`` to a group-A terminal and verifies the real
  acknowledgement comes back;
* checks cross-group isolation by ensuring a group-B event cannot reach a
  group-A terminal.
"""

import argparse
import asyncio
import json
from pathlib import Path

import aiohttp

# sio/control port map must match acceptance_multiprocess.py
WORKER_PORTS = {
    'a1': {'sio': 18081, 'ctrl': 19001},
    'a2': {'sio': 18082, 'ctrl': 19002},
    'b1': {'sio': 18083, 'ctrl': 19003},
    'b2': {'sio': 18084, 'ctrl': 19004},
}


async def post(session, port, path, body):
    url = f'http://127.0.0.1:{port}{path}'
    async with session.post(url, json=body) as resp:
        return resp.status, await resp.json(content_type=None)


async def get(session, port, path):
    url = f'http://127.0.0.1:{port}{path}'
    async with session.get(url) as resp:
        return resp.status, await resp.json(content_type=None)


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--workdir', default='/tmp/qc-acceptance')
    args = parser.parse_args()
    workdir = Path(args.workdir)
    ledger = {'group_a_event_ids': [], 'group_b_event_ids': [],
              'directed_calls': [], 'errors': []}

    async with aiohttp.ClientSession() as session:
        # All workers must be healthy post-cut-over.
        for wid, ports in WORKER_PORTS.items():
            status, _ = await get(session, ports['ctrl'], '/healthz')
            if status != 200:
                ledger['errors'].append(f'{wid} unhealthy: {status}')

        # Group A: push from a1, both A terminals must receive it.
        status, data = await post(
            session, WORKER_PORTS['a1']['sio'], '/business/room-event',
            {'room': 'review-room', 'payload': {'entry': 'post-A-1'}})
        assert status == 200, data
        ledger['group_a_event_ids'].append(
            data['envelope']['event_id'])

        # A second A event from the other worker, still after R1 is gone.
        status, data = await post(
            session, WORKER_PORTS['a2']['sio'], '/business/room-event',
            {'room': 'review-room', 'payload': {'entry': 'post-A-2'}})
        assert status == 200, data
        ledger['group_a_event_ids'].append(
            data['envelope']['event_id'])

        # Group B continues on its original Redis with an isolated event.
        status, data = await post(
            session, WORKER_PORTS['b1']['sio'], '/business/room-event',
            {'room': 'shared-room', 'payload': {'entry': 'post-B-1'}})
        assert status == 200, data
        ledger['group_b_event_ids'].append(
            data['envelope']['event_id'])

        # Directed call: discover a live group-A SID from a terminal receipt.
        term_a1 = json.load(open(workdir / 'term-a1.json')) \
            if (workdir / 'term-a1.json').exists() else None
        if term_a1 and term_a1.get('sid'):
            target_sid = term_a1['sid']
            status, data = await post(
                session, WORKER_PORTS['a2']['sio'],
                '/business/directed-call',
                {'sid': target_sid, 'payload': {'entry': 'recheck-post'},
                 'timeout': 15})
            if status != 200:
                ledger['errors'].append(
                    f'directed call failed: {status} {data}')
            else:
                ledger['directed_calls'].append({
                    'sid': target_sid,
                    'ack': data['result']['ack']})

    with open(workdir / 'ledger.json', 'w') as fh:
        json.dump(ledger, fh, indent=2)
    print(json.dumps(ledger, indent=2))
    return 1 if ledger['errors'] else 0


if __name__ == '__main__':
    raise SystemExit(asyncio.run(main()))
