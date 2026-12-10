#!/usr/bin/env python3
"""Multi-process proof for an in-flight call across an old-Redis shutdown.

Sequence, all over real TCP with real Redis processes:

1. group A (workers a1, a2) runs on R1; group B on R2.
2. a terminal on a2 connects with an ack delay, so its call acknowledgement
   is held back on purpose.
3. a business client asks a1 to issue a directed ``call()`` to that terminal;
   the call is delivered once and stays outstanding.
4. group A is migrated to R2 and R1 is physically shut down while the call is
   still waiting.
5. the terminal is then released; it answers, and a1 must receive the real
   acknowledgement before the call timeout, on its original connection.

It also pushes room events concurrently during the cut-over and checks
exactly-once delivery.
"""

import argparse
import asyncio
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from demo.acceptance_multiprocess import (  # noqa: E402
    PYTHON, R1_PORT, R2_PORT, REDIS_LIB, REDIS_SERVER, redis_cli,
    start_redis, start_worker, wait_http)


async def http(session, method, port, path, body=None):
    url = f'http://127.0.0.1:{port}{path}'
    async with session.request(method, url, json=body) as resp:
        return resp.status, await resp.json(content_type=None)


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--workdir', default='/tmp/qc-call-acceptance')
    args = parser.parse_args()
    workdir = Path(args.workdir)
    workdir.mkdir(parents=True, exist_ok=True)
    procs = {}
    failures = []

    def terminate_all():
        for proc in procs.values():
            if proc.poll() is None:
                proc.send_signal(signal.SIGTERM)
        for proc in procs.values():
            try:
                proc.wait(timeout=5)
            except Exception:
                proc.kill()

    try:
        import aiohttp
        procs['R1'] = start_redis(R1_PORT, workdir)
        procs['R2'] = start_redis(R2_PORT, workdir)
        for port in (R1_PORT, R2_PORT):
            for _ in range(40):
                if redis_cli(port, 'ping').stdout.strip() == 'PONG':
                    break
                time.sleep(0.25)

        procs['a1'] = start_worker('qc-A', 'a1', R1_PORT, 18181, 19101,
                                   workdir)
        procs['a2'] = start_worker('qc-A', 'a2', R1_PORT, 18182, 19102,
                                   workdir)
        for port in (19101, 19102):
            assert await wait_http(f'http://127.0.0.1:{port}/healthz')

        # Terminal on a2 that holds its ack until a release file appears.
        term_out = workdir / 'term-a2.json'
        release_file = workdir / 'term-a2.release'
        term_log = open(workdir / 'term-a2.log', 'w')
        procs['term'] = subprocess.Popen(
            [PYTHON, str(ROOT / 'demo' / 'terminal_client.py'),
             '--name', 'term-a2', '--url', 'http://127.0.0.1:18182',
             '--room', 'review-room', '--ack-delay', '120',
             '--out', str(term_out)],
            cwd=ROOT, stdout=term_log, stderr=subprocess.STDOUT)
        # Wait for the SID to be published.
        sid = None
        for _ in range(60):
            if term_out.exists():
                data = json.load(open(term_out))
                if data.get('sid'):
                    sid = data['sid']
                    break
            await asyncio.sleep(0.25)
        assert sid, 'terminal never reported a SID'
        print('terminal connected with sid', sid)

        async with aiohttp.ClientSession() as session:
            # Start the directed call in a background task (it blocks on ack).
            async def issue_call():
                return await http(
                    session, 'POST', 18181, '/business/directed-call',
                    {'sid': sid, 'payload': {'entry': 'recheck-held'},
                     'timeout': 45})

            call_task = asyncio.create_task(issue_call())

            # Confirm the terminal received the call exactly once.
            for _ in range(60):
                data = json.load(open(term_out))
                if len(data['calls']) >= 1:
                    break
                await asyncio.sleep(0.25)
            data = json.load(open(term_out))
            assert len(data['calls']) == 1, data['calls']
            assert data['calls'][0]['payload'] == \
                {'entry': 'recheck-held'}
            assert data['acks'] == []  # not answered yet
            print('call delivered once and is outstanding')

            # Concurrent room events while migrating.
            for i in range(3):
                status, body = await http(
                    session, 'POST', 18181, '/business/room-event',
                    {'room': 'review-room',
                     'payload': {'entry': f'concurrent-{i}'}})
                assert status == 200, body

            # Migrate group A via the control planes.
            from qc_migration.orchestrator import migrate_group
            report = await migrate_group(
                group='qc-A',
                worker_control_urls=['http://127.0.0.1:19101',
                                     'http://127.0.0.1:19102'],
                target_redis_url=f'redis://127.0.0.1:{R2_PORT}/0',
                old_redis_url=f'redis://127.0.0.1:{R1_PORT}/0',
                old_channel='socketio-qc-A')
            assert report['old_redis_safe_to_shutdown']
            print('migration complete; shutting old Redis down')

            # Power off the old Redis while the call is still outstanding.
            procs['R1'].send_signal(signal.SIGTERM)
            procs['R1'].wait(timeout=10)
            assert not call_task.done(), 'call resolved too early'

            # Release the terminal's ack only now.
            open(release_file, 'w').write('go')
            status, body = await asyncio.wait_for(call_task, timeout=30)
            if status != 200:
                failures.append(f'directed call failed after cut-over: '
                                f'{status} {body}')
            else:
                ack = body['result']['ack']
                assert ack['accepted'] is True
                assert ack['sid'] == sid
                print('in-flight call completed with real ack:', ack)

            # The terminal still saw the call exactly once and got every
            # concurrent room event exactly once.
            await asyncio.sleep(1.0)
            data = json.load(open(term_out))
            if len(data['calls']) != 1:
                failures.append(
                    f'expected exactly one call, got {len(data["calls"])}')
            entries = [e['payload']['entry']
                       for e in data['events']
                       if 'concurrent' in e['payload']['entry']]
            if sorted(entries) != [f'concurrent-{i}' for i in range(3)]:
                failures.append(
                    f'concurrent events mismatch: {entries}')
            if len(entries) != len(set(e['event_id'] for e in data['events']
                                       if 'concurrent' in
                                       e['payload']['entry'])):
                failures.append('duplicate concurrent event detected')
            print('terminal calls:', len(data['calls']),
                  'concurrent events:', len(entries))

    except Exception as exc:
        failures.append(f'acceptance error: {exc!r}')
    finally:
        terminate_all()

    if failures:
        print('CALL ACCEPTANCE FAILED:')
        for f in failures:
            print(' -', f)
        return 1
    print('CALL ACCEPTANCE PASSED')
    return 0


if __name__ == '__main__':
    sys.exit(asyncio.run(main()))
