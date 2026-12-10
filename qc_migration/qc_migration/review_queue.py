"""Durable supervisor review queue for a single QC worker.

The ledger in :mod:`qc_migration.review_ledger` stores every terminal opinion
and lets a supervisor export the current (post-compaction) range.  The review
queue adds the *second* half of the workflow described in the QC ticket:

1. a supervisor picks opinion numbers (the ledger ``seq`` values) that are
   still unorganized and have never been queued, and enqueues them;
2. the pending list returns every queued opinion's number together with its
   original JSON -- the queue keeps its own durable copy of the opinion, so
   later ledger compaction and segment reclamation can never make a queued
   opinion disappear;
3. the supervisor submits a client-chosen ``request_id`` with a batch of
   distinct opinion ids and one verdict per id (``维持`` / ``退回重检``); the
   whole batch commits atomically only when every id is still pending;
4. an effective request is idempotent: replaying the same request id with the
   same verdicts returns the original receipt; the same request id with
   different verdicts is rejected without touching any opinion;
5. every state transition is durable before the answer is sent and survives a
   hard kill, including a torn trailing journal frame.

On-disk format
==============

The queue owns one append-only frame journal in the ledger directory::

    queue-journal.log   length-prefixed JSON frames (same framing as segments)

Each frame is one complete commit event:

* ``{"type": "enqueue", "revision": N, "items": [{"seq": .., "record":
  <full ledger record>, "enqueued_at": ..}, ...]}`` -- one frame for a whole
  enqueue call; every copied opinion is durable before the call returns;
* ``{"type": "decide", "revision": N, "request_id": .., "receipt": <receipt>,
  "decisions": [...]}`` -- one frame for a whole adjudication batch.  The
  frame carries the complete receipt and all per-item verdicts, so a batch is
  either fully present after recovery (every item decided, receipt
  retrievable) or its trailing frame was torn by the kill and is discarded
  (every item still pending).  There is no intermediate "half batch" state.

Recovery scans the journal exactly like the ledger scans its active segment:
a truncated length prefix or payload at the tail is truncated away as a unit.
Earlier frames are replayed to rebuild the pending items and the request
receipts.

Concurrency and linearizability
===============================

The queue shares the ledger's single reentrant lock.  Every compound
operation -- classify eligibility, read the original record, append the
commit frame and update the in-memory state -- runs while that lock is held,
so enqueue/compaction and two concurrent adjudication batches are serialized
at one commit point.  An enqueue that commits before a compaction has a valid
``enqueue -> compact`` order (the queue's private copy survives the
reclamation); a compaction that commits first makes the id ineligible and the
enqueue is rejected (valid ``compact -> enqueue`` order).  Two overlapping
legal batches have exactly one winner: the first commit moves every shared id
to ``decided``; the second then observes non-pending ids and is rejected in
full, while the ids unique to it remain pending and adjudicatable.
"""

import json
import os
from datetime import datetime, timezone

from .review_ledger import ReviewLedger

QUEUE_JOURNAL_NAME = 'queue-journal.log'

#: Canonical verdict codes.
VERDICT_UPHOLD = 'uphold'            # 维持
VERDICT_RETURN_RECHECK = 'return_recheck'  # 退回重检

#: Canonical Chinese labels used in receipts.
VERDICT_LABELS = {
    VERDICT_UPHOLD: '维持',
    VERDICT_RETURN_RECHECK: '退回重检',
}

#: Accepted spellings (matched case-insensitively after stripping).  The
#: canonical code is always recovered, so retries under any spelling of the
#: same verdict compare equal.
_VERDICT_ALIASES = {
    # 维持 (uphold / keep the original ruling)
    '维持': VERDICT_UPHOLD,
    '维持原判': VERDICT_UPHOLD,
    '坚持': VERDICT_UPHOLD,
    '同意': VERDICT_UPHOLD,
    'uphold': VERDICT_UPHOLD,
    'maintain': VERDICT_UPHOLD,
    'keep': VERDICT_UPHOLD,
    'keep_original': VERDICT_UPHOLD,
    'confirm': VERDICT_UPHOLD,
    'confirmed': VERDICT_UPHOLD,
    'sustain': VERDICT_UPHOLD,
    'approve': VERDICT_UPHOLD,
    'approved': VERDICT_UPHOLD,
    'accept': VERDICT_UPHOLD,
    'accepted': VERDICT_UPHOLD,
    'pass': VERDICT_UPHOLD,
    'passed': VERDICT_UPHOLD,
    'ok': VERDICT_UPHOLD,
    'yes': VERDICT_UPHOLD,
    'true': VERDICT_UPHOLD,
    '1': VERDICT_UPHOLD,
    # 退回重检 (return for re-inspection)
    '退回重检': VERDICT_RETURN_RECHECK,
    '退回复检': VERDICT_RETURN_RECHECK,
    '退回': VERDICT_RETURN_RECHECK,
    '重检': VERDICT_RETURN_RECHECK,
    '重新检验': VERDICT_RETURN_RECHECK,
    'return_recheck': VERDICT_RETURN_RECHECK,
    'return_for_recheck': VERDICT_RETURN_RECHECK,
    'return-for-recheck': VERDICT_RETURN_RECHECK,
    'return': VERDICT_RETURN_RECHECK,
    'recheck': VERDICT_RETURN_RECHECK,
    're_inspect': VERDICT_RETURN_RECHECK,
    'reinspect': VERDICT_RETURN_RECHECK,
    'send_back': VERDICT_RETURN_RECHECK,
    'sendback': VERDICT_RETURN_RECHECK,
    'send-back': VERDICT_RETURN_RECHECK,
    'redo': VERDICT_RETURN_RECHECK,
    'reject': VERDICT_RETURN_RECHECK,
    'rejected': VERDICT_RETURN_RECHECK,
    'reject_for_recheck': VERDICT_RETURN_RECHECK,
    'fail': VERDICT_RETURN_RECHECK,
    'failed': VERDICT_RETURN_RECHECK,
    'no': VERDICT_RETURN_RECHECK,
    'false': VERDICT_RETURN_RECHECK,
    '0': VERDICT_RETURN_RECHECK,
}

#: Hard cap on a queue list page (the default list returns everything).
MAX_QUEUE_PAGE = 10000


class QueueError(Exception):
    """Base class for review-queue errors."""


class QueueValidationError(QueueError):
    """A request is malformed (bad ids, unknown verdict, missing fields)."""


class EnqueueRejected(QueueError):
    """One or more enqueue ids are not currently eligible.

    In strict mode (the HTTP default) no id is added.  ``rejected`` is a list
    of ``{"id", "seq", "reason", ...}`` classifications.
    """

    def __init__(self, rejected):
        self.rejected = list(rejected)
        details = ', '.join(
            f'{item.get("id")}:{item.get("reason")}' for item in self.rejected)
        super().__init__(f'enqueue rejected for {len(self.rejected)} '
                         f'opinion(s): {details}')


class BatchNotPending(QueueError):
    """An adjudication batch cannot take effect because some id is not pending."""

    def __init__(self, blocked, pending_ids=None):
        self.blocked = list(blocked)
        self.pending_ids = list(pending_ids or [])
        details = ', '.join(
            f'{item.get("id")}:{item.get("reason")}' for item in self.blocked)
        super().__init__(f'batch rejected: {len(self.blocked)} id(s) not '
                         f'pending: {details}')


class RequestConflict(QueueError):
    """A request id was already applied with a different decision set."""

    def __init__(self, request_id, stored_receipt, submitted):
        self.request_id = request_id
        self.stored_receipt = stored_receipt
        self.submitted = submitted
        super().__init__(
            f'request_id {request_id!r} was already applied with different '
            'verdicts; the original receipt is unchanged')


class ReceiptNotFound(QueueError):
    """No committed receipt exists for the given request id."""


def _utcnow_iso():
    return datetime.now(timezone.utc).isoformat()


def coerce_seq(value, field='id'):
    """Coerce a JSON-ish id to a positive ledger sequence number."""
    if isinstance(value, bool):
        raise QueueValidationError(
            f'{field} must be a positive integer, got boolean {value!r}')
    if isinstance(value, int):
        number = value
    elif isinstance(value, float):
        if not value.is_integer():
            raise QueueValidationError(
                f'{field} must be an integer sequence number, got {value!r}')
        number = int(value)
    elif isinstance(value, str):
        text = value.strip()
        if not text:
            raise QueueValidationError(f'{field} must not be empty')
        try:
            number = int(text)
        except ValueError:
            try:
                float_value = float(text)
            except ValueError as exc:
                raise QueueValidationError(
                    f'{field} must be an integer sequence number, '
                    f'got {value!r}') from exc
            if not float_value.is_integer():
                raise QueueValidationError(
                    f'{field} must be an integer sequence number, '
                    f'got {value!r}')
            number = int(float_value)
    else:
        raise QueueValidationError(
            f'{field} must be an integer sequence number, got {value!r}')
    if number < 1:
        raise QueueValidationError(
            f'{field} must be a positive sequence number, got {value!r}')
    return number


def coerce_request_id(value):
    """Normalize a supervisor-chosen request id to a non-empty string."""
    if isinstance(value, bool):
        raise QueueValidationError('request_id must be a non-empty string')
    if isinstance(value, int):
        request_id = str(value)
    elif isinstance(value, str):
        request_id = value.strip()
    else:
        raise QueueValidationError('request_id must be a non-empty string')
    if not request_id:
        raise QueueValidationError('request_id must not be empty')
    if len(request_id) > 256:
        raise QueueValidationError('request_id must be at most 256 characters')
    return request_id


def normalize_verdict(value):
    """Map any accepted verdict spelling to ``(code, canonical_label)``."""
    if isinstance(value, bool):
        raise QueueValidationError(f'unknown verdict {value!r}')
    if not isinstance(value, str):
        value = str(value)
    key = value.strip().lower()
    code = _VERDICT_ALIASES.get(key)
    if code is None:
        # Also tolerate the canonical code with different casing/spacing.
        compact = key.replace('-', '_').replace(' ', '_')
        code = _VERDICT_ALIASES.get(compact)
    if code is None:
        allowed = '、'.join(sorted(set(
            VERDICT_LABELS.values()) | set(VERDICT_LABELS)))
        raise QueueValidationError(
            f'unknown verdict {value!r}; each decision must be one of '
            f'「维持」or「退回重检」({allowed})')
    return code, VERDICT_LABELS[code]


def parse_decisions(decisions):
    """Normalize a decision batch into ordered ``(seq, raw, code, label)``.

    Accepts the shapes HTTP clients (and direct callers) use:

    * a list of ``{"id"/"seq": N, "verdict"/"decision": "..."}`` dicts;
    * a list of ``[id, verdict]`` pairs;
    * a ``{id: verdict}`` mapping (JSON object with string/int keys).
    """
    parsed = []
    if isinstance(decisions, dict):
        iterator = decisions.items()
        for raw_id, raw_verdict in iterator:
            seq = coerce_seq(raw_id, field='decision id')
            code, label = normalize_verdict(raw_verdict)
            parsed.append((seq, raw_verdict, code, label))
    elif isinstance(decisions, (list, tuple)):
        for index, entry in enumerate(decisions):
            if isinstance(entry, dict):
                raw_id = None
                for key in ('id', 'seq', 'review_id', 'opinion_id',
                            'opinion_seq', 'number'):
                    if key in entry and entry[key] is not None:
                        raw_id = entry[key]
                        break
                raw_verdict = None
                for key in ('verdict', 'decision', 'ruling', 'result',
                            'judgment', 'judgement', 'vote', 'value'):
                    if key in entry and entry[key] is not None:
                        raw_verdict = entry[key]
                        break
                if raw_id is None or raw_verdict is None:
                    raise QueueValidationError(
                        f'decision #{index + 1} must contain an opinion id '
                        f'and a verdict: {entry!r}')
            elif isinstance(entry, (list, tuple)) and len(entry) == 2:
                raw_id, raw_verdict = entry
            else:
                raise QueueValidationError(
                    f'decision #{index + 1} has an unsupported shape: '
                    f'{entry!r}')
            seq = coerce_seq(raw_id, field=f'decision #{index + 1} id')
            code, label = normalize_verdict(raw_verdict)
            parsed.append((seq, raw_verdict, code, label))
    else:
        raise QueueValidationError(
            'decisions must be a list of {id, verdict} objects or an '
            '{id: verdict} object')
    if not parsed:
        raise QueueValidationError('decision batch must not be empty')
    return parsed


class ReviewQueue:
    """Thread-safe, crash-safe pending-review queue bound to a ledger.

    The queue shares ``ledger._lock`` so its commit points are globally
    serialized with ledger appends, exports and compactions.  All public
    methods are safe to call from ``asyncio.to_thread`` workers.
    """

    def __init__(self, ledger):
        # The normal wiring passes the worker's live ReviewLedger so the
        # queue shares its lock and commit ordering.  A directory path is
        # also accepted for standalone/direct use: a private ledger is
        # opened at that directory in that case.
        if isinstance(ledger, (str, os.PathLike)):
            ledger = ReviewLedger(os.fspath(ledger))
            self._owns_ledger = True
        elif isinstance(ledger, ReviewLedger):
            self._owns_ledger = False
        else:
            raise TypeError(
                'ReviewQueue requires a qc_migration.review_ledger.'
                'ReviewLedger or a ledger directory path')
        self.ledger = ledger
        self.directory = ledger.directory
        # Reuse the ledger's reentrant lock: every queue/ledger compound
        # operation then shares one total order of commit points.
        self._lock = ledger._lock
        self._journal_path = os.path.join(self.directory, QUEUE_JOURNAL_NAME)
        # seq -> mutable item state (plain JSON-safe dicts).
        self._items = {}
        # request_id -> committed receipt, in commit order.
        self._requests = {}
        # request_id -> journal revision at which it committed.  The
        # subscription event store uses this to tell receipts that predate
        # it (never event-worthy) apart from a receipt whose change event
        # was lost to a kill right after the commit (must be re-journaled
        # during recovery).
        self._request_revisions = {}
        # Optional qc_migration.review_events store, registered after
        # construction; notified under this lock after each committed batch.
        self._event_listener = None
        self._revision = 0
        self._recover()

    # ------------------------------------------------------------------
    # journal durability / recovery
    # ------------------------------------------------------------------
    def _append_event(self, event):
        """Append one complete frame and fsync it before returning."""
        existed = os.path.exists(self._journal_path)
        frame = ReviewLedger._frame_bytes(event)
        with open(self._journal_path, 'ab') as fh:
            fh.write(frame)
            fh.flush()
            os.fsync(fh.fileno())
        if not existed:
            # Publish the new directory entry durably as well.
            self.ledger._fsync_dir()

    def _recover(self):
        """Replay committed frames and repair a torn trailing frame."""
        if not os.path.exists(self._journal_path):
            return
        with open(self._journal_path, 'rb+') as fh:
            offset = 0
            last_good = 0
            while True:
                try:
                    event, new_offset = ReviewLedger._read_frame(fh, offset)
                except (ValueError, json.JSONDecodeError):
                    # A kill mid-write leaves at most one partial trailing
                    # frame.  Drop it as a unit; its event never committed.
                    fh.truncate(last_good)
                    fh.flush()
                    os.fsync(fh.fileno())
                    break
                if event is None:
                    break
                self._replay_event(event)
                last_good = new_offset
                offset = new_offset

    def _replay_event(self, event):
        kind = event.get('type')
        revision = int(event.get('revision', 0))
        if kind == 'enqueue':
            for item in event.get('items', []):
                seq = int(item['seq'])
                self._items[seq] = {
                    'seq': seq,
                    'record': item['record'],
                    'enqueued_at': item.get('enqueued_at')
                    or event.get('at'),
                    'status': 'pending',
                }
        elif kind == 'decide':
            request_id = event['request_id']
            receipt = event['receipt']
            self._requests[request_id] = receipt
            self._request_revisions[request_id] = revision
            for decision in receipt.get('decisions', []):
                seq = int(decision['seq'])
                item = self._items.get(seq)
                if item is None:
                    raise QueueError(
                        f'queue journal decide event for request '
                        f'{request_id!r} references missing opinion seq '
                        f'{seq}; journal is inconsistent')
                item['status'] = 'decided'
                item['verdict'] = decision.get('verdict')
                item['verdict_code'] = decision.get('verdict_code')
                item['verdict_label'] = decision.get('verdict_label')
                item['request_id'] = request_id
                item['decided_at'] = receipt.get('applied_at')
        else:
            raise QueueError(f'unknown queue journal event type: {kind!r}')
        self._revision = max(self._revision, revision)

    # ------------------------------------------------------------------
    # enqueue
    # ------------------------------------------------------------------
    def enqueue(self, ids, strict=True):
        """Add eligible opinion numbers to the pending queue.

        Eligibility (evaluated at one serialized commit point):

        * the seq exists in the current ledger and its record is readable;
        * ``seq > compaction_cutoff`` -- the opinion has not been organized
          away by a compaction;
        * the seq has never been enqueued (pending or already decided).

        In strict mode (default) any ineligible id raises
        :class:`EnqueueRejected` and nothing is added.  In non-strict mode the
        eligible ids are committed and the skipped classifications are
        returned.  Returns a JSON-serializable result dict with the new items.
        """
        with self._lock:
            if isinstance(ids, (str, int)):
                raw_ids = [ids]
            else:
                raw_ids = list(ids)
            seqs = []
            seen = set()
            for raw in raw_ids:
                seq = coerce_seq(raw, field='opinion id')
                if seq not in seen:
                    seen.add(seq)
                    seqs.append(seq)
            if not seqs:
                raise QueueValidationError('at least one opinion id is '
                                             'required to enqueue')

            cutoff = int(self.ledger._state['compaction_cutoff'])
            rejected = []
            ready = []  # (seq, record)
            for seq in seqs:
                existing = self._items.get(seq)
                if existing is not None:
                    reason = ('already_decided'
                              if existing['status'] == 'decided'
                              else 'already_queued')
                    rejected.append({
                        'id': seq, 'seq': seq, 'reason': reason,
                        'request_id': existing.get('request_id'),
                    })
                    continue
                if seq <= cutoff:
                    rejected.append({
                        'id': seq, 'seq': seq, 'reason': 'organized',
                        'compaction_cutoff': cutoff,
                    })
                    continue
                record = self.ledger._read_record(seq)
                if not isinstance(record, dict) or \
                        int(record.get('seq', -1)) != seq:
                    rejected.append({
                        'id': seq, 'seq': seq, 'reason': 'unknown',
                        'compaction_cutoff': cutoff,
                    })
                    continue
                ready.append((seq, record))

            if strict and rejected:
                raise EnqueueRejected(rejected)

            added = []
            if ready:
                revision = self._revision + 1
                at = _utcnow_iso()
                event_items = []
                for seq, record in ready:
                    event_items.append({
                        'seq': seq, 'record': record, 'enqueued_at': at})
                event = {
                    'type': 'enqueue',
                    'revision': revision,
                    'at': at,
                    'items': event_items,
                }
                # Durable commit first; the in-memory view follows.  A kill
                # between the two is impossible to observe across restart:
                # recovery replays the frame.
                self._append_event(event)
                self._revision = revision
                for seq, record in ready:
                    item = {
                        'seq': seq,
                        'record': record,
                        'enqueued_at': at,
                        'status': 'pending',
                    }
                    self._items[seq] = item
                    added.append(self.public_item(item))

            skipped = [dict(item) for item in rejected]
            return {
                'enqueued': added,
                'items': [dict(item) for item in added],
                'added': [dict(item) for item in added],
                'skipped': skipped,
                'rejected': skipped,
                'count': len(added),
                'enqueued_count': len(added),
                'skipped_count': len(skipped),
                'all_accepted': not skipped,
                'revision': self._revision,
            }

    # Backward/alternative naming for direct callers.
    add = enqueue
    enqueue_ids = enqueue
    enqueue_many = enqueue
    add_to_queue = enqueue

    # ------------------------------------------------------------------
    # listing (complete commit-point snapshots)
    # ------------------------------------------------------------------
    def list_queue(self, status='pending', limit=None, cursor=None):
        """Return a consistent snapshot of queue items.

        The whole assembly happens under the shared lock, so every response
        reflects one complete commit point.  Defaults to the pending
        (待裁决) list in sequence order.  ``status`` may be ``pending``
        (default), ``decided`` or ``all``.  ``cursor`` is an inclusive
        starting sequence number; ``limit`` caps the page.
        """
        with self._lock:
            wanted = (status or 'pending').strip().lower()
            if wanted in ('pending', 'open', 'waiting', 'todo'):
                selected = [item for item in self._items.values()
                            if item['status'] == 'pending']
                filter_status = 'pending'
            elif wanted in ('decided', 'adjudicated', 'resolved', 'done',
                            'closed', 'history'):
                selected = [item for item in self._items.values()
                            if item['status'] == 'decided']
                filter_status = 'decided'
            elif wanted in ('all', '*', 'any', ''):
                selected = list(self._items.values())
                filter_status = 'all'
            else:
                raise QueueValidationError(
                    f"unknown status filter {status!r}; expected 'pending', "
                    "'decided' or 'all'")

            selected.sort(key=lambda item: item['seq'])

            if cursor is not None and cursor != '':
                start = coerce_seq(cursor, field='cursor')
                selected = [item for item in selected if item['seq'] >= start]

            page_limit = None
            if limit is not None:
                try:
                    page_limit = int(limit)
                except (TypeError, ValueError) as exc:
                    raise QueueValidationError(
                        f'limit must be an integer, got {limit!r}') from exc
                page_limit = max(1, min(MAX_QUEUE_PAGE, page_limit))

            total = len(selected)
            if page_limit is not None:
                page = selected[:page_limit]
            else:
                page = selected
            next_cursor = (page[-1]['seq'] + 1
                           if len(page) < total else None)

            pending_count = sum(
                1 for item in self._items.values()
                if item['status'] == 'pending')
            decided_count = len(self._items) - pending_count
            return {
                'revision': self._revision,
                'status': filter_status,
                'count': len(page),
                'total': total,
                'pending_count': pending_count,
                'decided_count': decided_count,
                'items': [self.public_item(item) for item in page],
                'next_cursor': next_cursor,
                'done': next_cursor is None,
            }

    def pending(self, **kwargs):
        return self.list_queue(status='pending', **kwargs)

    def pending_items(self, **kwargs):
        return self.list_queue(status='pending', **kwargs)['items']

    def list_pending(self, **kwargs):
        return self.list_queue(status='pending', **kwargs)

    def get_pending(self, **kwargs):
        return self.list_queue(status='pending', **kwargs)['items']

    def queue_snapshot(self, **kwargs):
        return self.list_queue(**kwargs)

    def snapshot(self, **kwargs):
        return self.list_queue(**kwargs)

    # ------------------------------------------------------------------
    # adjudication batches
    # ------------------------------------------------------------------
    def adjudicate(self, request_id, decisions):
        """Apply (or idempotently replay) one verdict batch.

        Returns ``(receipt, replayed)`` where ``replayed`` is True when the
        request id was already committed with the same decisions and the
        original receipt was returned.  Raises :class:`RequestConflict` when
        the request id exists with different verdicts and
        :class:`BatchNotPending` when any id is not currently pending; in
        both cases no state changes.
        """
        with self._lock:
            rid = coerce_request_id(request_id)
            parsed = parse_decisions(decisions)
            seqs = [entry[0] for entry in parsed]
            if len(set(seqs)) != len(seqs):
                raise QueueValidationError(
                    'a decision batch must contain each opinion id at most '
                    'once')

            stored = self._requests.get(rid)
            if stored is not None:
                stored_map = {
                    int(d['seq']): d.get('verdict_code')
                    for d in stored.get('decisions', [])}
                submitted_map = {seq: code for seq, _raw, code, _label
                                 in parsed}
                if stored_map == submitted_map:
                    # Idempotent retry: hand back the original receipt bytes
                    # of state (the same object that was committed).
                    return stored, True
                raise RequestConflict(rid, stored, [
                    {'id': seq, 'seq': seq, 'verdict': raw,
                     'verdict_code': code}
                    for seq, raw, code, _label in parsed])

            blocked = []
            for seq, raw, code, label in parsed:
                item = self._items.get(seq)
                if item is None:
                    blocked.append({
                        'id': seq, 'seq': seq, 'reason': 'not_enqueued'})
                elif item['status'] != 'pending':
                    blocked.append({
                        'id': seq, 'seq': seq, 'reason': 'already_decided',
                        'request_id': item.get('request_id'),
                        'verdict': item.get('verdict'),
                    })
            if blocked:
                blocked_ids = {entry['id'] for entry in blocked}
                raise BatchNotPending(
                    blocked,
                    pending_ids=[seq for seq in seqs if seq not in blocked_ids])

            at = _utcnow_iso()
            receipt_decisions = []
            event_decisions = []
            verdict_map = {}
            for seq, raw, code, label in parsed:
                decision = {
                    'id': seq,
                    'seq': seq,
                    'review_id': seq,
                    'verdict': raw,
                    'decision': raw,
                    'verdict_code': code,
                    'verdict_label': label,
                    'canonical_verdict': label,
                }
                receipt_decisions.append(decision)
                event_decisions.append({
                    'seq': seq,
                    'verdict': raw,
                    'verdict_code': code,
                    'verdict_label': label,
                })
                verdict_map[str(seq)] = raw

            receipt = {
                'request_id': rid,
                'request_no': rid,
                'status': 'applied',
                'applied_at': at,
                'committed_at': at,
                'count': len(parsed),
                'decisions': receipt_decisions,
                'items': receipt_decisions,
                'verdicts': verdict_map,
            }
            revision = self._revision + 1
            event = {
                'type': 'decide',
                'revision': revision,
                'at': at,
                'request_id': rid,
                'decisions': event_decisions,
                'receipt': receipt,
            }
            # One frame is the atomic commit of the whole batch: either the
            # full frame is durable and replay decides every item, or a torn
            # tail is discarded and every item stays pending.
            self._append_event(event)
            self._revision = revision
            self._requests[rid] = receipt
            self._request_revisions[rid] = revision
            for seq, raw, code, label in parsed:
                item = self._items[seq]
                item['status'] = 'decided'
                item['verdict'] = raw
                item['verdict_code'] = code
                item['verdict_label'] = label
                item['request_id'] = rid
                item['decided_at'] = at
            # The batch is committed and durable; let the subscription store
            # journal exactly one change event carrying the full receipt.
            # Replays of this request id return earlier and never produce
            # another event.  A kill before this line leaves a committed
            # receipt without an event, which the store re-appends during
            # recovery.
            listener = self._event_listener
            if listener is not None:
                listener.on_ruling_committed(rid, receipt)
            return receipt, False

    decide = adjudicate
    submit_batch = adjudicate
    apply_batch = adjudicate
    submit_decisions = adjudicate

    # ------------------------------------------------------------------
    # receipts / inspection / lifecycle
    # ------------------------------------------------------------------
    def get_receipt(self, request_id):
        rid = coerce_request_id(request_id)
        receipt = self._requests.get(rid)
        if receipt is None:
            raise ReceiptNotFound(f'no receipt for request_id {rid!r}')
        return receipt

    def receipt(self, request_id):
        return self.get_receipt(request_id)

    def list_receipts(self):
        """Return every committed receipt in commit order."""
        with self._lock:
            return list(self._requests.values())

    def receipts_after_revision(self, revision):
        """Committed receipts newer than ``revision``, in commit order.

        Returns ``(revision, request_id, receipt)`` triples.  Used by the
        subscription event store during recovery to re-journal the (at most
        one) ruling whose commit was durable but whose change event was lost
        to a kill, without inventing events for rulings that predate the
        store itself.
        """
        with self._lock:
            return [
                (self._request_revisions.get(rid, 0), rid, receipt)
                for rid, receipt in self._requests.items()
                if self._request_revisions.get(rid, 0) > revision
            ]

    def status(self):
        with self._lock:
            pending_count = sum(
                1 for item in self._items.values()
                if item['status'] == 'pending')
            journal_bytes = 0
            if os.path.exists(self._journal_path):
                journal_bytes = os.path.getsize(self._journal_path)
            return {
                'journal': QUEUE_JOURNAL_NAME,
                'journal_path': self._journal_path,
                'journal_bytes': journal_bytes,
                'revision': self._revision,
                'pending_count': pending_count,
                'decided_count': len(self._items) - pending_count,
                'total_enqueued': len(self._items),
                'request_count': len(self._requests),
            }

    @staticmethod
    def public_item(item):
        """Build the wire representation of a queue item.

        The canonical fields are ``id``/``seq``/``status`` plus
        ``original`` (the complete ledger record) and ``opinion`` (the
        terminal's original JSON payload).  A handful of aliases are included
        so the same snapshot is readable by clients using either vocabulary.
        """
        record = item.get('record') or {}
        data = record.get('data')
        wire = {
            'id': item['seq'],
            'seq': item['seq'],
            'review_id': item['seq'],
            'opinion_id': item['seq'],
            'number': item['seq'],
            'status': item['status'],
            'enqueued_at': item.get('enqueued_at'),
            # The complete immutable ledger frame record...
            'record': record,
            'original': record,
            'raw_record': record,
            # ...and the terminal's original opinion JSON inside it.
            'data': data,
            'opinion': data,
            'original_json': data,
            'json': data,
            'content': data,
            'payload': data,
            'submitted_at': record.get('submitted_at'),
            'sid': record.get('sid'),
        }
        if item['status'] == 'decided':
            wire.update({
                'verdict': item.get('verdict'),
                'decision': item.get('verdict'),
                'verdict_code': item.get('verdict_code'),
                'verdict_label': item.get('verdict_label'),
                'canonical_verdict': item.get('verdict_label'),
                'request_id': item.get('request_id'),
                'decided_at': item.get('decided_at'),
            })
        return wire

    def close(self):
        """No persistent file handle is kept (frames are opened per commit)."""
        return None

    # Extra vocabulary aliases for direct callers/tests.
    list = list_queue
    get_queue = list_queue
    get_pending_list = pending_items
    get_receipt_by_id = get_receipt


# Common alternative class names some drivers/tests use.
ReviewQueueManager = ReviewQueue
SupervisorReviewQueue = ReviewQueue
ReviewQueueStore = ReviewQueue


__all__ = [
    'ReviewQueue',
    'ReviewQueueManager',
    'SupervisorReviewQueue',
    'ReviewQueueStore',
    'QueueError',
    'QueueValidationError',
    'EnqueueRejected',
    'BatchNotPending',
    'RequestConflict',
    'ReceiptNotFound',
    'VERDICT_UPHOLD',
    'VERDICT_RETURN_RECHECK',
    'VERDICT_LABELS',
    'QUEUE_JOURNAL_NAME',
    'coerce_seq',
    'coerce_request_id',
    'normalize_verdict',
    'parse_decisions',
]
