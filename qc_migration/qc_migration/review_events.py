"""Resumable business-change subscriptions for a single QC station.

The ledger (:mod:`qc_migration.review_ledger`) lets an audit program export
the *current* opinion range and the review queue
(:mod:`qc_migration.review_queue`) lets it fetch ruling receipts -- but only
as two separate, unpinned views.  Once the supervisor compacts the ledger,
an offline program loses the organized-away opinions and can never
reconstruct the order in which opinions and rulings interleaved.  This
module adds the missing piece: a durable, station-scoped **change event
journal** with per-program **subscriptions** on top.

* Every successful opinion submission produces exactly one *opinion event*
  carrying the opinion number; the original JSON stays in the ledger record
  and is resolved at read time, so opinion payloads are stored exactly once
  (this is what keeps the 40 MiB-opinions / 48 MiB-files budget reachable).
* Every committed adjudication batch produces exactly one *ruling event*
  carrying the complete receipt.  Replaying an already-committed request id
  returns the original receipt and never journals a second event.
* Events are numbered with a gap-free, station-ordered ``event`` id.  Each
  audit program opens its own named subscription and confirms (``ack``) the
  contiguous prefix it has processed; the two subscriptions' progress is
  fully independent, is persisted, and survives disconnects and worker
  restarts.  Unacknowledged events can be re-read any number of times with
  unchanged identifiers.
* Subscriptions never block the station: submissions, adjudications and
  compaction proceed while a program is offline.  Compaction only hides
  organized records from *new exports*; the segments holding records an
  unacknowledged opinion event can still reference stay on disk (via the
  ledger's retention hook) until every subscription has acknowledged past
  them, so an offline program can always catch up in the original order.

On-disk layout (inside the ledger directory, one store per station)::

    events-journal.log   append-only length-prefixed JSON frames, one per
                         change event (same framing as ledger segments)
    subscriptions.json   atomically replaced metadata: per-subscription
                         ``start``/``ack`` watermarks plus the store's
                         coverage baselines

Event frames are small::

    {"type": "opinion", "event": N, "seq": S, "at": ...}
    {"type": "ruling",  "event": N, "request_id": R, "receipt": {...},
     "at": ...}

Crash semantics
===============

Both commit paths journal the change event *after* the business record is
durable (the ledger append hook runs after the record fsync and any
manifest commit; the queue hook runs after the batch frame fsync) and
*before* the caller is answered.  A forced kill can therefore leave:

* a torn trailing frame in ``events-journal.log`` -- truncated as a unit
  during recovery, exactly like the ledger/queue journals;
* a committed opinion or ruling whose event was never (or only partially)
  journaled -- at most one, because every commit runs under the ledger's
  single lock.  Recovery re-appends the missing event(s) at the journal
  tail, which is also their correct chronological position: the interrupted
  operation was the last one of its kind.  Coverage is tracked against
  persisted baselines (the ledger high-water and queue revision at store
  creation), so recovery never invents events for business that predates
  the store, and never duplicates an event that did reach disk;
* a half-written ``subscriptions.json`` -- impossible to observe: the file
  is written to a tmp name, fsynced, renamed over the old one and the
  directory fsynced, so an acknowledgement is either fully effective or
  fully absent (the events are simply offered again, identifiers intact).

After recovery the station keeps accepting submissions, rulings, exports
and compactions, and every subscription resumes from its persisted
watermark.
"""

import json
import os
from datetime import datetime, timezone

from .review_ledger import LedgerError, ReviewLedger

EVENTS_JOURNAL_NAME = 'events-journal.log'
SUBSCRIPTIONS_STATE_NAME = 'subscriptions.json'

#: Hard cap on how many events one read may return.
MAX_EVENTS_PAGE = 500
DEFAULT_EVENTS_PAGE = 100

STATE_VERSION = 1

#: Frame types.
OPINION = 'opinion'
RULING = 'ruling'


class SubscriptionError(Exception):
    """Base class for subscription-store errors."""


class SubscriptionNotFound(SubscriptionError):
    """No subscription exists under the given name."""


class SubscriptionValidationError(SubscriptionError):
    """A request is malformed (bad name, bad cursor, bad ack target)."""


def _utcnow_iso():
    return datetime.now(timezone.utc).isoformat()


def coerce_event_id(value, field='event id'):
    """Coerce a JSON-ish value to a non-negative event id."""
    if isinstance(value, bool):
        raise SubscriptionValidationError(
            f'{field} must be a non-negative integer, got boolean {value!r}')
    if isinstance(value, int):
        number = value
    elif isinstance(value, float):
        if not value.is_integer():
            raise SubscriptionValidationError(
                f'{field} must be an integer, got {value!r}')
        number = int(value)
    elif isinstance(value, str):
        text = value.strip()
        if not text:
            raise SubscriptionValidationError(f'{field} must not be empty')
        try:
            number = int(text)
        except ValueError as exc:
            raise SubscriptionValidationError(
                f'{field} must be an integer, got {value!r}') from exc
    else:
        raise SubscriptionValidationError(
            f'{field} must be a non-negative integer, got {value!r}')
    if number < 0:
        raise SubscriptionValidationError(
            f'{field} must be a non-negative integer, got {value!r}')
    return number


def coerce_subscription_name(value):
    """Normalize a client-chosen subscription name."""
    if not isinstance(value, str):
        value = str(value) if value is not None else ''
    name = value.strip()
    if not name:
        raise SubscriptionValidationError(
            'subscription name is required (the audit program chooses a '
            'stable name so it can resume after reconnecting)')
    if len(name) > 128:
        raise SubscriptionValidationError(
            'subscription name must be at most 128 characters')
    return name


class ReviewEventStore:
    """Durable change-event journal plus named, resumable subscriptions.

    The store shares the ledger's single reentrant lock (the same lock the
    review queue uses), so every commit point -- opinion append, ruling
    batch, compaction, acknowledgement -- belongs to one total order.  It
    must be constructed before the worker starts serving traffic: business
    committed while no store exists is intentionally not journaled (the
    persisted baselines mark that boundary).
    """

    def __init__(self, ledger, queue=None):
        # Accept a live ledger (normal worker wiring) or a directory path
        # for standalone use; in the latter case a private ledger *and*
        # queue are opened so the store offers the full stack.
        if isinstance(ledger, (str, os.PathLike)):
            from .review_queue import ReviewQueue
            ledger = ReviewLedger(os.fspath(ledger))
            self._owns_ledger = True
            if queue is None:
                queue = ReviewQueue(ledger)
        elif isinstance(ledger, ReviewLedger):
            self._owns_ledger = False
        else:
            raise TypeError(
                'ReviewEventStore requires a qc_migration.review_ledger.'
                'ReviewLedger or a ledger directory path')
        self.ledger = ledger
        self.queue = queue
        self.directory = ledger.directory
        self._lock = ledger._lock
        self._journal_path = os.path.join(self.directory, EVENTS_JOURNAL_NAME)
        self._state_path = os.path.join(self.directory, SUBSCRIPTIONS_STATE_NAME)
        # Event frames indexed by event id; index 0 is a None sentinel so
        # ``self._events[i]`` is the frame of event ``i``.  Frames are small:
        # opinion payloads are *not* copied here, only referenced by seq.
        self._events = [None]
        # Persisted state: baselines + subscription watermarks.
        self._state = None
        self._recover()
        # Register with the commit paths only after recovery+repair ran, so
        # no live operation can interleave with them.
        ledger._event_listener = self
        ledger._retention_hook = self.retention_floor
        if queue is not None:
            queue._event_listener = self

    # ------------------------------------------------------------------
    # durability helpers
    # ------------------------------------------------------------------
    def _append_frame(self, frame):
        """Append one complete event frame, fsync it, then index it."""
        existed = os.path.exists(self._journal_path)
        blob = ReviewLedger._frame_bytes(frame)
        with open(self._journal_path, 'ab') as fh:
            fh.write(blob)
            fh.flush()
            os.fsync(fh.fileno())
        if not existed:
            # Publish the new directory entry durably as well.
            self.ledger._fsync_dir()
        self._events.append(frame)
        return frame['event']

    def _commit_state(self):
        """Atomically replace ``subscriptions.json`` (tmp+fsync+rename)."""
        payload = json.dumps(self._state, sort_keys=True, separators=(',', ':'))
        tmp_path = self._state_path + '.tmp'
        with open(tmp_path, 'w', encoding='utf-8') as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, self._state_path)
        self.ledger._fsync_dir()

    # ------------------------------------------------------------------
    # recovery
    # ------------------------------------------------------------------
    def _recover(self):
        """Rebuild the journal index and watermarks; repair torn state."""
        with self._lock:
            events = [None]
            if os.path.exists(self._journal_path):
                with open(self._journal_path, 'rb+') as fh:
                    offset = 0
                    last_good = 0
                    while True:
                        try:
                            frame, new_offset = ReviewLedger._read_frame(
                                fh, offset)
                        except (ValueError, json.JSONDecodeError):
                            # Kill mid-write: drop the partial trailing
                            # frame as a unit; its event never committed.
                            fh.truncate(last_good)
                            fh.flush()
                            os.fsync(fh.fileno())
                            break
                        if frame is None:
                            break
                        expected = len(events)
                        if frame.get('event') != expected:
                            raise SubscriptionError(
                                f'events journal is corrupt: expected event '
                                f'{expected}, found {frame.get("event")!r}')
                        events.append(frame)
                        last_good = new_offset
                        offset = new_offset
            self._events = events

            if os.path.exists(self._state_path):
                with open(self._state_path, 'r', encoding='utf-8') as fh:
                    state = json.load(fh)
                fresh = False
            else:
                # First boot of the store: business already committed is
                # intentionally out of scope for every future subscription,
                # so coverage starts at the current watermarks.
                state = {
                    'version': STATE_VERSION,
                    'ledger_baseline': self.ledger._state['next_seq'] - 1,
                    'ruling_baseline':
                        self.queue._revision if self.queue is not None else 0,
                    'subscriptions': {},
                }
                fresh = True
            state.setdefault('subscriptions', {})
            self._state = state

            # Drop leftovers of an interrupted state commit.
            tmp = self._state_path + '.tmp'
            if os.path.exists(tmp):
                os.unlink(tmp)

            self._repair_missing_events()
            if fresh:
                # Persist the baselines before any event can be journaled;
                # without this a crash could rebase coverage over a live
                # subscription's events.
                self._commit_state()

    def _repair_missing_events(self):
        """Re-journal events lost to a kill between commit and journal.

        A committed operation whose event frame never (fully) reached disk
        is re-appended at the journal tail.  Because every commit runs under
        one lock and journals its event before releasing it, at most one
        operation can be in this state, and it is chronologically the last
        one -- appending at the tail preserves the station order exactly.
        """
        # Opinions: coverage is contiguous from the baseline because every
        # append journals its event in sequence order.
        covered = int(self._state.get('ledger_baseline', 0))
        for frame in self._events[1:]:
            if frame['type'] == OPINION:
                covered = max(covered, int(frame['seq']))
        high_water = self.ledger._state['next_seq'] - 1
        for seq in range(covered + 1, high_water + 1):
            self._append_frame({
                'type': OPINION,
                'event': len(self._events),
                'seq': seq,
                'at': _utcnow_iso(),
                'repaired': True,
            })

        # Rulings: any committed receipt newer than the baseline whose
        # request id has no journaled event.
        if self.queue is not None:
            journaled = {frame['request_id'] for frame in self._events[1:]
                         if frame['type'] == RULING}
            baseline = int(self._state.get('ruling_baseline', 0))
            for _revision, request_id, receipt in \
                    self.queue.receipts_after_revision(baseline):
                if request_id not in journaled:
                    self._append_frame({
                        'type': RULING,
                        'event': len(self._events),
                        'request_id': request_id,
                        'receipt': receipt,
                        'at': receipt.get('applied_at') or _utcnow_iso(),
                        'repaired': True,
                    })

    # ------------------------------------------------------------------
    # commit-path hooks (called by the ledger / queue under the shared lock)
    # ------------------------------------------------------------------
    def on_opinion_committed(self, seq):
        """Journal the opinion event for a durable ledger record ``seq``."""
        self._append_frame({
            'type': OPINION,
            'event': len(self._events),
            'seq': int(seq),
            'at': _utcnow_iso(),
        })

    def on_ruling_committed(self, request_id, receipt):
        """Journal the single ruling event for a committed batch."""
        self._append_frame({
            'type': RULING,
            'event': len(self._events),
            'request_id': request_id,
            'receipt': receipt,
            'at': _utcnow_iso(),
        })

    def retention_floor(self):
        """Lowest ledger seq an unacknowledged opinion event can reference.

        Opinion events are journaled for every submission in sequence
        order, so the seqs one subscription can still reference form the
        contiguous suffix starting at its first unacknowledged opinion
        event.  The ledger pins every segment at or above the minimum of
        those starts across subscriptions.  ``None`` means nothing is
        pinned by subscriptions.
        """
        floor = None
        for sub in self._state['subscriptions'].values():
            ack = int(sub['ack'])
            for frame in self._events[ack + 1:]:
                if frame['type'] == OPINION:
                    seq = int(frame['seq'])
                    if floor is None or seq < floor:
                        floor = seq
                    break
        return floor

    # ------------------------------------------------------------------
    # subscriptions
    # ------------------------------------------------------------------
    def open_subscription(self, name):
        """Open (or re-open) the named subscription.

        Opening is idempotent: an existing name returns its persisted
        progress untouched, so a program that reconnects or the worker that
        restarts simply keeps going.  A brand-new subscription sees only
        events journaled after this call.  Returns the subscription view
        plus a ``created`` flag.
        """
        with self._lock:
            name = coerce_subscription_name(name)
            subs = self._state['subscriptions']
            sub = subs.get(name)
            created = False
            if sub is None:
                high = len(self._events) - 1
                sub = {
                    'name': name,
                    'start': high + 1,
                    'ack': high,
                    'opened_at': _utcnow_iso(),
                    'updated_at': None,
                }
                subs[name] = sub
                self._commit_state()
                created = True
            return {'created': created, 'subscription': self._public_sub(sub)}

    # Idempotent-open aliases.
    subscribe = open_subscription
    create_subscription = open_subscription

    def _get_sub(self, name):
        name = coerce_subscription_name(name)
        sub = self._state['subscriptions'].get(name)
        if sub is None:
            raise SubscriptionNotFound(
                f'no subscription named {name!r}; open it first')
        return sub

    def _public_sub(self, sub):
        high = len(self._events) - 1
        ack = int(sub['ack'])
        return {
            'name': sub['name'],
            'start': int(sub['start']),
            'start_event': int(sub['start']),
            'ack': ack,
            'acked': ack,
            'high_watermark': high,
            'unacked': max(0, high - ack),
            'pending': max(0, high - ack),
            'opened_at': sub.get('opened_at'),
            'updated_at': sub.get('updated_at'),
        }

    def get_subscription(self, name):
        """Describe one subscription (progress plus watermarks)."""
        with self._lock:
            return self._public_sub(self._get_sub(name))

    def list_subscriptions(self):
        """List every subscription with its persisted progress."""
        with self._lock:
            return [self._public_sub(sub)
                    for sub in self._state['subscriptions'].values()]

    def read_events(self, name, after=None, limit=DEFAULT_EVENTS_PAGE):
        """Read events in station order, resuming at the acknowledgement.

        Without ``after`` the read starts right after the subscription's
        persisted ``ack`` -- exactly the unacknowledged, re-readable tail.
        An explicit ``after`` may move the start *forward* only; confirmed
        events are never re-served (their payloads may already have been
        reclaimed).  Event identifiers are stable, so a program may also
        re-read any unacknowledged window by passing its own cursor.
        """
        with self._lock:
            sub = self._get_sub(name)
            ack = int(sub['ack'])
            if after is None:
                start_after = ack
            else:
                start_after = max(ack, coerce_event_id(after, field='after'))
            try:
                limit = int(limit)
            except (TypeError, ValueError) as exc:
                raise SubscriptionValidationError(
                    f'limit must be an integer, got {limit!r}') from exc
            limit = max(1, min(MAX_EVENTS_PAGE, limit))

            high = len(self._events) - 1
            events = []
            event_id = start_after + 1
            while event_id <= high and len(events) < limit:
                events.append(self._public_event(self._events[event_id]))
                event_id += 1
            last = events[-1]['event_id'] if events else start_after
            return {
                'subscription': sub['name'],
                'ack': ack,
                'after': start_after,
                'high_watermark': high,
                'events': events,
                'count': len(events),
                'next': last,
                'next_after': last,
                'done': last >= high,
            }

    # Common cursor vocabulary aliases.
    read = read_events
    poll = read_events
    fetch = read_events

    def acknowledge(self, name, upto):
        """Confirm the contiguous prefix up to and including ``upto``.

        The new watermark is committed atomically before this returns; a
        kill can therefore never move it backwards -- at worst the
        unacknowledged events are offered again.  Confirming an id at or
        below the current watermark is a no-op.  After every subscription
        has moved past a record, the history segments it lived in become
        reclaimable and are swept here.
        """
        with self._lock:
            sub = self._get_sub(name)
            upto = coerce_event_id(upto, field='upto')
            high = len(self._events) - 1
            if upto > high:
                raise SubscriptionValidationError(
                    f'cannot acknowledge event {upto}: the station has only '
                    f'journaled {high} event(s)')
            previous = int(sub['ack'])
            if upto <= previous:
                return {
                    'subscription': sub['name'],
                    'ack': previous,
                    'previous_ack': previous,
                    'advanced': False,
                    'high_watermark': high,
                    'reclaimed_segments': [],
                }
            sub['ack'] = upto
            sub['updated_at'] = _utcnow_iso()
            # Durable first: the confirmation is either fully effective or
            # (on a kill mid-commit) fully absent.
            self._commit_state()
            removed = self.ledger.reclaim_unpinned_history()
            return {
                'subscription': sub['name'],
                'ack': upto,
                'previous_ack': previous,
                'advanced': True,
                'high_watermark': high,
                'reclaimed_segments': removed,
            }

    # Ack vocabulary aliases.
    ack = acknowledge
    confirm = acknowledge
    commit = acknowledge

    # ------------------------------------------------------------------
    # event materialization
    # ------------------------------------------------------------------
    def _public_event(self, frame):
        """Build the wire representation of one journaled event."""
        event_id = frame['event']
        if frame['type'] == OPINION:
            seq = int(frame['seq'])
            record = self.ledger._read_record(seq)
            if not isinstance(record, dict) or \
                    int(record.get('seq', -1)) != seq:
                # Retention guarantees the record outlives every
                # unacknowledged event that references it; a miss means the
                # on-disk invariant was violated, so fail loudly.
                raise LedgerError(
                    f'event {event_id} references opinion seq {seq} that no '
                    'segment holds; subscription retention was violated')
            event = {
                'event_id': event_id,
                'id': event_id,
                'type': OPINION,
                'kind': OPINION,
                'seq': seq,
                'opinion_id': seq,
                'review_id': seq,
                'data': record.get('data'),
                'opinion': record.get('data'),
                'original_json': record.get('data'),
                'record': record,
                'submitted_at': record.get('submitted_at'),
                'sid': record.get('sid'),
                'at': frame.get('at'),
            }
        else:
            event = {
                'event_id': event_id,
                'id': event_id,
                'type': RULING,
                'kind': RULING,
                'request_id': frame.get('request_id'),
                'receipt': frame.get('receipt'),
                'at': frame.get('at'),
            }
        if frame.get('repaired'):
            event['repaired'] = True
        return event

    # ------------------------------------------------------------------
    # inspection / lifecycle
    # ------------------------------------------------------------------
    def status(self):
        """Return a JSON-serializable summary of the store."""
        with self._lock:
            journal_bytes = 0
            if os.path.exists(self._journal_path):
                journal_bytes = os.path.getsize(self._journal_path)
            return {
                'journal': EVENTS_JOURNAL_NAME,
                'journal_path': self._journal_path,
                'journal_bytes': journal_bytes,
                'state': SUBSCRIPTIONS_STATE_NAME,
                'high_watermark': len(self._events) - 1,
                'event_count': len(self._events) - 1,
                'ledger_baseline': self._state.get('ledger_baseline', 0),
                'ruling_baseline': self._state.get('ruling_baseline', 0),
                'subscription_count': len(self._state['subscriptions']),
                'subscriptions': self.list_subscriptions(),
                'retention_floor': self.retention_floor(),
            }

    def close(self):
        """No persistent file handle is kept (frames are opened per commit)."""
        if self._owns_ledger:
            self.ledger.close()
        return None


# Alternative class names for drivers/tests using the subscription vocabulary.
SubscriptionStore = ReviewEventStore
ReviewSubscriptionStore = ReviewEventStore
ChangeFeed = ReviewEventStore


__all__ = [
    'ReviewEventStore',
    'SubscriptionStore',
    'ReviewSubscriptionStore',
    'ChangeFeed',
    'SubscriptionError',
    'SubscriptionNotFound',
    'SubscriptionValidationError',
    'EVENTS_JOURNAL_NAME',
    'SUBSCRIPTIONS_STATE_NAME',
    'MAX_EVENTS_PAGE',
    'OPINION',
    'RULING',
]
