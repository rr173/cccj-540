"""Command line entry point for operators to run a group migration.

Example::

    qc-migrate \\
        --group qc-a \\
        --worker http://worker-a1:9001 --worker http://worker-a2:9001 \\
        --target-redis redis://new-redis:6379/0 \\
        --old-redis redis://old-redis:6379/0 \\
        --old-channel socketio-qc-a

The command exits non-zero with a clear message if the target Redis cannot be
reached or any worker fails a phase; in that case every worker is rolled back
to the old Redis.  On success it prints a JSON report whose
``old_redis_safe_to_shutdown`` field tells the operator when the old Redis
may be powered off.
"""

import argparse
import asyncio
import json
import sys

from .manager import MigratableAsyncRedisManager
from .orchestrator import MigrationResultError, migrate_group


async def _run(args):
    report = await migrate_group(
        group=args.group,
        worker_control_urls=args.worker,
        target_redis_url=args.target_redis,
        old_redis_url=args.old_redis,
        old_channel=args.old_channel,
        target_channel=args.target_channel or
        MigratableAsyncRedisManager.group_channel(args.group),
        auth_token=args.token)
    print(json.dumps(report, indent=2))
    if not report.get('old_redis_safe_to_shutdown'):
        return 2
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(
        description='Migrate one Socket.IO worker group to another Redis.')
    parser.add_argument('--group', required=True,
                        help='group identifier, must match the workers.')
    parser.add_argument('--worker', action='append', required=True,
                        help='control-plane URL of a group worker (repeatable).')
    parser.add_argument('--target-redis', required=True,
                        help='Redis URL the group moves to.')
    parser.add_argument('--old-redis', default=None,
                        help='old Redis URL used to confirm safe shutdown.')
    parser.add_argument('--old-channel', default='socketio',
                        help='pub/sub channel currently used on the old Redis.')
    parser.add_argument('--target-channel', default=None,
                        help='channel on the target Redis (group-derived if '
                             'omitted).')
    parser.add_argument('--token', default=None,
                        help='bearer token for the worker control planes.')
    args = parser.parse_args(argv)
    try:
        return asyncio.run(_run(args))
    except MigrationResultError as exc:
        print(f'MIGRATION FAILED: {exc}', file=sys.stderr)
        print(json.dumps(exc.report, indent=2), file=sys.stderr)
        return 1


if __name__ == '__main__':
    sys.exit(main())
