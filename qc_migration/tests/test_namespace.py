"""Acceptance checks for non-default namespaces and room memberships.

The migration must preserve the Socket.IO namespace and room relationship,
not just the default namespace.  These tests use a dedicated namespace and
verify room delivery, skip_sid and room introspection across the cut-over.
"""

import asyncio

import pytest

from qc_migration.manager import MigratableAsyncRedisManager
from qc_migration.terminal import Terminal
from tests.conftest import (
    GROUP_WORKERS,
    _force_sid,
    http_control,
    make_sid,
    wait_len,
)

NAMESPACE = '/qc-review'
CHANNEL = MigratableAsyncRedisManager.group_channel('qc-A')


async def _migrate(session, topology):
    for wid in GROUP_WORKERS['qc-A']:
        status, _ = await http_control(
            session, topology[wid]['control_port'], 'attach',
            body={'target_url': 'redis://R2:6379/0', 'channel': CHANNEL})
        assert status == 200
    for wid in GROUP_WORKERS['qc-A']:
        status, _ = await http_control(
            session, topology[wid]['control_port'], 'switch')
        assert status == 200
    for wid in GROUP_WORKERS['qc-A']:
        status, _ = await http_control(
            session, topology[wid]['control_port'], 'detach')
        assert status == 200


@pytest.mark.asyncio
async def test_custom_namespace_room_and_sid_preserved(
        topology, control_session):
    session = control_session
    sio_a2 = topology['a2']['worker']['sio']
    _force_sid(sio_a2, make_sid('NS', 1))
    term = Terminal(
        't-ns', f"http://127.0.0.1:{topology['a2']['sio_port']}",
        room='ns-room', namespace=NAMESPACE)
    await term.start()
    try:
        assert term.sid == make_sid('NS', 1)
        await asyncio.sleep(0.15)

        # Pre-migration delivery on the custom namespace.
        env = await topology['a1']['worker']['push_room_event'](
            'ns-room', {'entry': 'ns-before'}, namespace=NAMESPACE)
        await wait_len(term.received_events, 1)
        assert term.received_events[0]['event_id'] == env['event_id']

        await _migrate(session, topology)

        # The room membership in the custom namespace is intact.
        rooms = topology['a2']['worker']['sio'].manager.get_rooms(
            term.sid, NAMESPACE)
        assert 'ns-room' in rooms

        # Post-migration delivery and skip_sid both work on the namespace.
        env2 = await topology['a1']['worker']['push_room_event'](
            'ns-room', {'entry': 'ns-after'}, namespace=NAMESPACE)
        await wait_len(term.received_events, 2)
        assert term.received_events[1]['event_id'] == env2['event_id']

        env3 = await topology['a1']['worker']['push_room_event'](
            'ns-room', {'entry': 'ns-skipped'}, namespace=NAMESPACE,
            skip_sid=term.sid)
        await asyncio.sleep(0.2)
        assert all(e['event_id'] != env3['event_id']
                   for e in term.received_events)
        assert len(term.received_events) == 2
    finally:
        await term.stop()
