"""Terminal (QC station) simulator used by the tests and the demo.

The terminal speaks the ordinary Socket.IO client protocol: it opens one
long-lived connection, joins a room, records every room event it receives and
answers server-initiated calls.  It deliberately exposes a hook to delay an
acknowledgement until *after* the old Redis has been shut down, which is the
hardest acceptance scenario.
"""

import asyncio
import logging

import socketio


class Terminal:
    def __init__(self, name, url, room, namespace='/', ack_delay=0.0,
                 logger=None, reconnection=True):
        self.name = name
        self.url = url
        self.room = room
        self.namespace = namespace
        self.ack_delay = ack_delay
        self.logger = logger or logging.getLogger(f'terminal.{name}')
        self.sid = None
        self.received_events = []
        self.received_calls = []
        self.acks_sent = []
        self._delayed = []
        self.client = socketio.AsyncClient(reconnection=reconnection,
                                           logger=False,
                                           engineio_logger=False)
        self._register_handlers()

    def _register_handlers(self):
        client = self.client

        @client.event(namespace=self.namespace)
        async def connect():
            self.sid = client.get_sid(namespace=self.namespace)
            self.logger.info('%s connected sid=%s', self.name, self.sid)

        @client.event(namespace=self.namespace)
        async def review_entry(data):
            self.received_events.append(data)
            self.logger.info('%s room event seq=%s', self.name,
                             data.get('seq') if isinstance(data, dict) else '?')

        @client.event(namespace=self.namespace)
        async def request_recheck(data):
            self.received_calls.append(data)
            call_seq = data.get('call_seq') if isinstance(data, dict) else None
            if self.ack_delay:
                # Keep the call outstanding; the test releases it later.
                gate = asyncio.Event()
                self._delayed.append((call_seq, gate, data))
                await gate.wait()
            ack = {'terminal': self.name, 'sid': self.sid,
                   'call_seq': call_seq, 'accepted': True}
            self.acks_sent.append(ack)
            self.logger.info('%s acking call %s', self.name, call_seq)
            return ack

        @client.event(namespace=self.namespace)
        async def disconnect():
            self.logger.info('%s disconnected', self.name)

    async def start(self):
        await self.client.connect(self.url, namespaces=[self.namespace],
                                  transports=['websocket'])
        reply = await self.client.call('join_room',
                                       {'room': self.room,
                                        'namespace': self.namespace},
                                       namespace=self.namespace, timeout=10)
        self.sid = self.client.get_sid(namespace=self.namespace)
        return reply

    async def release_delayed_ack(self, call_seq=None):
        """Allow a previously received directed call to be answered."""
        for seq, gate, _data in list(self._delayed):
            if call_seq is None or seq == call_seq:
                gate.set()
                self._delayed.remove((seq, gate, _data))
                return seq
        return None

    def pending_ack_count(self):
        return len(self._delayed)

    async def stop(self):
        try:
            await self.client.disconnect()
        except Exception:
            pass

    async def __aenter__(self):
        await self.start()
        return self

    async def __aexit__(self, *exc):
        await self.stop()
