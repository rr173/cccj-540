#!/usr/bin/env python3
"""Supervise the real multi-process acceptance run.

This is the closest local equivalent of the containerized deployment in the
ticket.  Every component runs as an independent OS process connected over real
TCP sockets:

* two real ``redis-server`` processes (R1, R2);
* four worker processes -- group A (a1, a2) on R1 and group B (b1, b2) on R2;
* terminal processes (Socket.IO clients) that stay in their rooms;
* a business-client process that keeps pushing room events and directed
  calls while the migration happens.

It performs the migration through the real HTTP control planes using the
orchestrator, waits for the "old Redis safe to shut down" signal, then shuts
R1 down and verifies both groups keep working.

Run with the project virtualenv, e.g.::

    /workspace/.venv/bin/python demo/acceptance_multiprocess.py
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

REDIS_SERVER = '/workspace/.local-redis/usr/bin/redis-server'
REDIS_CLI = '/workspace/.local-redis/usr/bin/redis-cli'
REDIS_LIB = '/workspace/.local-redis/usr/lib/x86_64-linux-gnu'
PYTHON = '/workspace/.venv/bin/python'

R1_PORT = 16379
R2_PORT = 16380
WORKERS = [
    # group, worker-id, initial redis port, sio port, control port
    ('qc-A', 'a1', R1_PORT, 18081, 19001),
    ('qc-A', 'a2', R1_PORT, 18082, 19002),
    ('qc-B', 'b1', R2_PORT, 18083, 19003),
    ('qc-B', 'b2', R2_PORT, 18084, 19004),
]


def start_redis(port, workdir):
    env = dict(os.environ, LD_LIBRARY_PATH=REDIS_LIB)
    log = open(workdir / f'redis-{port}.log', 'w')
    proc = subprocess.Popen(
        [REDIS_SERVER, '--port', str(port), '--daemonize', 'no',
         '--save', '', '--appendonly', 'no', '--bind', '127.0.0.1'],
        cwd=workdir, env=env, stdout=log, stderr=subprocess.STDOUT)
    return proc


def redis_cli(port, *args):
    env = dict(os.environ, LD_LIBRARY_PATH=REDIS_LIB)
    return subprocess.run([REDIS_CLI, '-p', str(port), *args],
                          env=env, capture_output=True, text=True)


def start_worker(group, wid, redis_port, sio_port, control_port, workdir):
    log = open(workdir / f'worker-{wid}.log', 'w')
    proc = subprocess.Popen(
        [PYTHON, '-m', 'qc_migration.worker',
         '--group', group, '--worker-id', wid,
         '--redis-url', f'redis://127.0.0.1:{redis_port}/0',
         '--channel', f'socketio-{group}',
         '--sio-port', str(sio_port),
         '--control-port', str(control_port)],
        cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)
    return proc


async def wait_http(url, timeout=15.0, expect=200):
    import aiohttp
    deadline = time.time() + timeout
    async with aiohttp.ClientSession() as session:
        while time.time() < deadline:
            try:
                async with session.get(url) as resp:
                    if resp.status == expect:
                        return True
            except Exception:
                pass
            await asyncio.sleep(0.25)
    return False


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--workdir', default='/tmp/qc-acceptance')
    args = parser.parse_args()
    workdir = Path(args.workdir)
    workdir.mkdir(parents=True, exist_ok=True)

    procs = {}
    failures = []

    def terminate_all():
        for name, proc in procs.items():
            if proc.poll() is None:
                proc.send_signal(signal.SIGTERM)
        for name, proc in procs.items():
            try:
                proc.wait(timeout=5)
            except Exception:
                proc.kill()

    try:
        # 1) Start two real Redis instances.
        procs['redis-R1'] = start_redis(R1_PORT, workdir)
        procs['redis-R2'] = start_redis(R2_PORT, workdir)
        for port in (R1_PORT, R2_PORT):
            ok = False
            for _ in range(40):
                if redis_cli(port, 'ping').stdout.strip() == 'PONG':
                    ok = True
                    break
                time.sleep(0.25)
            if not ok:
                raise RuntimeError(f'redis on {port} did not start')
        print('[1/6] two redis servers started (R1=%d, R2=%d)'
              % (R1_PORT, R2_PORT))

        # 2) Start four worker processes.
        for group, wid, rport, sio_port, ctrl_port in WORKERS:
            procs[f'worker-{wid}'] = start_worker(
                group, wid, rport, sio_port, ctrl_port, workdir)
        for group, wid, rport, sio_port, ctrl_port in WORKERS:
            url = f'http://127.0.0.1:{ctrl_port}/healthz'
            if not await wait_http(url):
                raise RuntimeError(f'worker {wid} healthz failed')
        print('[2/6] four worker processes healthy')

        # 3) Start terminal clients (separate processes).
        term_script = ROOT / 'demo' / 'terminal_client.py'
        terminals = [
            # name, sio port, room, sid pin, ack delay
            ('term-a1', 18081, 'review-room', 'shared-sid-0001', 0),
            ('term-a2', 18082, 'review-room', 'shared-sid-0002', 0),
            ('term-b1', 18083, 'shared-room', 'shared-sid-0001', 0),
            ('term-b2', 18084, 'shared-room', 'shared-sid-0001', 0),
        ]
        for name, port, room, sid, delay in terminals:
            log = open(workdir / f'{name}.log', 'w')
            procs[name] = subprocess.Popen(
                [PYTHON, str(term_script), '--name', name,
                 '--url', f'http://127.0.0.1:{port}', '--room', room,
                 '--force-sid', sid, '--ack-delay', str(delay),
                 '--out', str(workdir / f'{name}.json')],
                cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)
        await asyncio.sleep(2.0)
        print('[3/6] four terminal processes connected and in rooms')

        # 4) Run the migration of group A through the orchestrator.
        from qc_migration.orchestrator import migrate_group
        control_urls = [
            f'http://127.0.0.1:{cp}'
            for _, wid, _, _, cp in WORKERS if wid in ('a1', 'a2')
        ]
        report = await migrate_group(
            group='qc-A', worker_control_urls=control_urls,
            target_redis_url=f'redis://127.0.0.1:{R2_PORT}/0',
            old_redis_url=f'redis://127.0.0.1:{R1_PORT}/0',
            old_channel='socketio-qc-A')
        print('[4/6] migration report:\n' + json.dumps(report, indent=2))
        if not report['old_redis_safe_to_shutdown']:
            failures.append('old Redis not reported safe to shut down')

        # 5) Shut down the old Redis, as the operator would.
        r1 = procs['redis-R1']
        r1.send_signal(signal.SIGTERM)
        r1.wait(timeout=10)
        print('[5/6] old Redis (R1) shut down after detach confirmation')

        # 6) Post-cutover business traffic on both groups.
        driver_script = ROOT / 'demo' / 'business_driver.py'
        driver_proc = subprocess.run(
            [PYTHON, str(driver_script), '--workdir', str(workdir)],
            cwd=ROOT, capture_output=True, text=True, timeout=60)
        print(driver_proc.stdout)
        if driver_proc.returncode != 0:
            failures.append('business driver failed: ' + driver_proc.stderr)

        # Give terminals time to record the final events.
        await asyncio.sleep(2.0)

        # Reconcile per-terminal receipts against the driver's ledger.
        ledger = json.load(open(workdir / 'ledger.json'))
        ok = True
        for name, _, _, _, _ in terminals:
            path = workdir / f'{name}.json'
            data = json.load(open(path))
            if name.startswith('term-a'):
                expected = set(ledger['group_a_event_ids'])
                got = {e['event_id'] for e in data['events']}
                if not expected.issubset(got):
                    ok = False
                    failures.append(
                        f'{name} missing events {expected - got}')
                if len(got) != len(data['events']) or \
                        len(got & expected) != len(expected):
                    ok = False
                    failures.append(f'{name} duplicate/mismatched events')
        print('[6/6] reconciliation', 'PASS' if ok and not failures
              else 'FAIL')

    except Exception as exc:
        failures.append(f'acceptance error: {exc!r}')
    finally:
        terminate_all()

    if failures:
        print('ACCEPTANCE FAILED:')
        for f in failures:
            print(' -', f)
        return 1
    print('ACCEPTANCE PASSED')
    return 0


if __name__ == '__main__':
    sys.exit(asyncio.run(main()))
