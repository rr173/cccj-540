"""Durable local review ledger for a single QC worker.

The Socket.IO ``submit_review`` handler used to answer terminals without
keeping anything: once the acknowledgement was sent there was no way for the
quality supervisor to find the opinion again, and a worker restart lost every
un-exported record.  This module is the persistent counterpart of that
acknowledgement: every successful ``submit_review`` corresponds to *one*
durable ledger entry carrying a strictly increasing, gap-free sequence number
ordered by submission time.

On-disk layout
==============

All files live in one directory (one ledger per worker)::

    manifest.json          atomically replaced metadata (see below)
    segment-<base>.log     append-only record segment; first record is ``base``
    ...

Each segment is a sequence of self-delimited frames::

    +-------------------+----------------------+
    | 8-byte big-endian | JSON payload (UTF-8) |
    | payload length n  | exactly n bytes      |
    +-------------------+----------------------+

The JSON payload of a frame is ``{"seq": int, "submitted_at": str,
"sid": str, "data": <terminal JSON>}``.  A frame whose length prefix or JSON
cannot be fully read can only be the *last* frame of the active segment (a
worker killed mid-write).  On open it is discarded as a unit, so a reader can
never observe half a record and the sequence number it would have consumed is
reused by the next submission.

The manifest is the single source of truth for committed metadata.  It is
written to ``manifest.json.tmp``, fsynced, renamed over ``manifest.json`` and
the directory is fsynced, so it is either the previous complete version or
the new complete version -- never a torn one.  It records:

``next_seq``
    next sequence number to assign; one past the highest confirmed entry.
``active``
    name and base sequence of the segment currently being appended to.
``segments``
    every segment file still on disk with its inclusive ``[lo, hi]`` seq
    range and a ``retained`` flag (true while an open export still needs it).
``compaction_cutoff``
    highest sequence number that has been organized/compacted away; new
    exports only see entries with ``seq`` greater than this value.
``exports``
    the open export snapshots: id, secret token, inclusive ``[first, last]``
    range, the highest sequence handed out via pagination and the pages
    already served.

Guarantees
==========

* **Acknowledgement durability.** An entry is fsynced before the worker
  answers the terminal; every successful ack maps to a readable record.
* **Snapshot exports.** Opening an export captures a complete commit point:
  its range never changes, later submissions and later compaction cannot
  alter it.  At most two exports may be open at once.
* **Resumable pagination.** Pages are keyed by the next sequence to read (a
  cursor the supervisor passes back), and the cursor is also persisted in the
  manifest, so paging continues from the same position after a restart.
* **Compaction with pinned history.** Entries at or below a cutoff are removed
  from new exports, but segments an open export can still read are retained
  physically until that export closes.
* **Crash atomicity.** All metadata changes go through the atomic manifest
  rename; all record writes are append-only.  A forced kill can only leave a
  partial trailing frame, which is dropped on recovery -- confirmed entries,
  finished compactions and live exports all survive intact.
"""

import json
import os
import secrets
import threading
import uuid
from datetime import datetime, timezone

MANIFEST_NAME = 'manifest.json'
MANIFEST_TMP = 'manifest.json.tmp'
SEGMENT_PREFIX = 'segment-'
SEGMENT_SUFFIX = '.log'

#: Maximum number of exports that may be open concurrently.
MAX_OPEN_EXPORTS = 2
#: Rotate the active segment once it reaches this size.
DEFAULT_SEGMENT_MAX_BYTES = 4 * 1024 * 1024
#: Hard cap on how many records one page may return.
MAX_PAGE_SIZE = 5000
DEFAULT_PAGE_SIZE = 500

MANIFEST_VERSION = 1


class LedgerError(Exception):
    """Base class for ledger usage errors."""


class ExportLimitError(LedgerError):
    """Raised when opening an export would exceed ``MAX_OPEN_EXPORTS``."""


class ExportNotFound(LedgerError):
    """Raised when an export id/token pair does not match an open export."""


class CompactionError(LedgerError):
    """Raised when a compaction cutoff is not currently legal."""


def _utcnow_iso():
    return datetime.now(timezone.utc).isoformat()


def _segment_name(base):
    return f'{SEGMENT_PREFIX}{base:012d}{SEGMENT_SUFFIX}'


def _segment_base_from_name(name):
    stem = name[len(SEGMENT_PREFIX):-len(SEGMENT_SUFFIX)]
    return int(stem)


class ReviewLedger:
    """Thread-safe, crash-safe local ledger of submitted review opinions.

    All public methods are safe to call from the worker's asyncio handlers;
    disk work is plain synchronous I/O guarded by a single lock, which keeps
    the crash-recovery reasoning simple (strictly serial commit points).
    """

    def __init__(self, directory, segment_max_bytes=DEFAULT_SEGMENT_MAX_BYTES):
        self.directory = os.path.abspath(directory)
        self.segment_max_bytes = segment_max_bytes
        self._lock = threading.RLock()
        # Optional collaborators, registered after construction by the
        # subscription event store (qc_migration.review_events).  Both run
        # under ``self._lock`` while it is already held:
        # * ``_event_listener.on_opinion_committed(seq)`` is invoked at the
        #   end of every committed append, after the record is durable;
        # * ``_retention_hook()`` returns the lowest sequence number still
        #   referenced by an unacknowledged subscription event (or None), so
        #   compaction keeps the segments a subscription can still re-read.
        self._event_listener = None
        self._retention_hook = None
        self._active_fh = None
        self._active_path = None
        # lo seq -> file offset index for the active segment, rebuilt lazily.
        self._active_offsets = {}
        # Sealed segment name -> {seq: file offset}, built on first read so
        # sequential export paging stays linear instead of rescanning.
        self._sealed_offsets = {}
        self._state = None
        os.makedirs(self.directory, exist_ok=True)
        self._recover()

    # ------------------------------------------------------------------
    # low level durability helpers
    # ------------------------------------------------------------------
    def _manifest_path(self):
        return os.path.join(self.directory, MANIFEST_NAME)

    def _segment_path(self, name):
        return os.path.join(self.directory, name)

    def _fsync_dir(self):
        fd = os.open(self.directory, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def _write_manifest(self, state):
        payload = json.dumps(state, sort_keys=True, separators=(',', ':'))
        tmp_path = self._segment_path(MANIFEST_TMP)
        with open(tmp_path, 'w', encoding='utf-8') as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, self._manifest_path())
        self._fsync_dir()
        self._state = state

    @staticmethod
    def _frame_bytes(record):
        body = json.dumps(record, separators=(',', ':'),
                          ensure_ascii=False).encode('utf-8')
        return len(body).to_bytes(8, 'big') + body

    @staticmethod
    def _read_frame(fh, offset):
        """Read one frame at ``offset``; return ``(record, new_offset)``.

        Returns ``(None, offset)`` at a clean EOF.  Raises ``ValueError`` on a
        truncated/torn frame, which recovery only tolerates at the end of the
        active segment.
        """
        fh.seek(offset)
        header = fh.read(8)
        if not header:
            return None, offset
        if len(header) < 8:
            raise ValueError('truncated frame length prefix')
        (length,) = int.from_bytes(header, 'big'),
        body = fh.read(length)
        if len(body) < length:
            raise ValueError('truncated frame payload')
        return json.loads(body.decode('utf-8')), offset + 8 + length

    # ------------------------------------------------------------------
    # recovery
    # ------------------------------------------------------------------
    def _recover(self):
        """Rebuild a consistent in-memory state from the ledger directory."""
        with self._lock:
            manifest_path = self._manifest_path()
            if os.path.exists(manifest_path):
                with open(manifest_path, 'r', encoding='utf-8') as fh:
                    state = json.load(fh)
            else:
                state = {
                    'version': MANIFEST_VERSION,
                    'next_seq': 1,
                    'compaction_cutoff': 0,
                    'active': None,
                    'segments': [],
                    'exports': {},
                }

            on_disk = {
                name for name in os.listdir(self.directory)
                if name.startswith(SEGMENT_PREFIX) and
                name.endswith(SEGMENT_SUFFIX)
            }
            known = {seg['name'] for seg in state['segments']}

            # Files never referenced by a committed manifest cannot contain
            # confirmed records (a segment is committed in the same manifest
            # write that first makes its records visible); remove them.
            for name in sorted(on_disk - known):
                os.unlink(self._segment_path(name))

            # Retention is derived from the surviving open exports rather than
            # trusted from a manifest written moments before a crash.
            self._state = state
            self._recompute_retention()

            surviving_segments = []
            for seg in state['segments']:
                path = self._segment_path(seg['name'])
                if not os.path.exists(path):
                    if seg.get('retained'):
                        # An open export still needs this file; refuse to
                        # start rather than silently serving a hole.
                        raise LedgerError(
                            f"retained segment {seg['name']} is missing; an "
                            'open export can no longer be served')
                    continue  # physically gone and nobody needs it
                is_active = (state['active'] is not None and
                             seg['name'] == state['active']['name'])
                # The scan validates frame integrity and (for the active
                # segment) repairs a torn tail.  The manifest ``hi`` stays the
                # authority for the readable range: a split straddler's file
                # may physically hold extra frames above its capped hi.
                self._verify_segment(seg, is_active=is_active)
                surviving_segments.append(seg)
            state['segments'] = surviving_segments

            if state['active'] is not None and not any(
                    seg['name'] == state['active']['name']
                    for seg in state['segments']):
                state['active'] = None

            # Manifest hi values (not physical frame counts) define the
            # committed watermark; never move it backwards.
            manifest_high = max(
                (seg['hi'] for seg in state['segments']), default=0)
            state['next_seq'] = max(state['next_seq'],
                                    manifest_high + 1)

            # Drop leftovers of an interrupted manifest write or compaction.
            tmp = self._segment_path(MANIFEST_TMP)
            if os.path.exists(tmp):
                os.unlink(tmp)
            for name in list(os.listdir(self.directory)):
                if name.endswith('.tmp'):
                    os.unlink(self._segment_path(name))

            self._open_active_fh()
            # Commit the reconciled state so repeated restarts are stable.
            self._write_manifest(state)

    def _verify_segment(self, seg, is_active):
        """Validate a segment and repair a torn tail on the active one.

        Returns the highest sequence number physically present in the file,
        or ``None`` if the segment contains no usable frame.  Only the active
        segment may have its manifest ``hi`` rewritten here: it is the sole
        file a writer can still be appending to, so its last frame can be a
        torn, never-confirmed write that must be truncated away.

        A sealed segment's manifest ``hi`` is authoritative and is left
        untouched.  Its file can legitimately contain extra frames past
        ``hi`` -- the original file of a compaction split keeps the copied
        frames on disk while only an open export still references it -- and
        those unreferenced frames must not widen the manifest range again.
        """
        path = self._segment_path(seg['name'])
        offset = 0
        physical_hi = None
        last_good = 0
        with open(path, 'rb+') if is_active else open(path, 'rb') as fh:
            while True:
                try:
                    record, new_offset = self._read_frame(fh, offset)
                except ValueError:
                    if not is_active:
                        raise LedgerError(
                            f"sealed segment {seg['name']} is corrupt at "
                            f'offset {offset}')
                    # Kill happened mid-write: drop the partial trailing frame
                    # entirely.  Its seq was never confirmed and is reused.
                    fh.truncate(last_good)
                    fh.flush()
                    os.fsync(fh.fileno())
                    break
                if record is None:
                    break
                physical_hi = record['seq']
                last_good = new_offset
                offset = new_offset
        if is_active:
            seg['hi'] = physical_hi if physical_hi is not None \
                else seg['lo'] - 1
        return physical_hi

    def _open_active_fh(self):
        if self._active_fh is not None:
            return
        active = self._state['active']
        if active is None:
            return
        path = self._segment_path(active['name'])
        self._active_fh = open(path, 'ab+')
        self._active_path = path
        self._active_offsets = self._index_active_offsets()

    def _index_active_offsets(self):
        """Map sequence number -> file offset for the active segment."""
        offsets = {}
        fh = self._active_fh
        fh.seek(0)
        offset = 0
        while True:
            try:
                record, new_offset = self._read_frame(fh, offset)
            except ValueError:
                break
            if record is None:
                break
            offsets[record['seq']] = offset
            offset = new_offset
        return offsets

    # ------------------------------------------------------------------
    # submission path
    # ------------------------------------------------------------------
    def append(self, data, sid=None):
        """Persist one terminal opinion and return its sequence number.

        The record is on disk (fsynced) before this returns, so the worker may
        acknowledge the terminal afterwards.  ``data`` must be JSON
        serializable; the original JSON content is stored verbatim and handed
        back unchanged by exports.
        """
        # Serialize before taking the lock so a bad payload fails without
        # touching any committed state.
        record_body = {
            'seq': -1,
            'submitted_at': _utcnow_iso(),
            'sid': sid,
            'data': data,
        }
        # Validate serializability up front.
        json.dumps(record_body, ensure_ascii=False)

        with self._lock:
            state = self._state
            seq = state['next_seq']
            record_body['seq'] = seq
            frame = self._frame_bytes(record_body)

            created_segment = False
            if state['active'] is None:
                self._create_active_segment(seq)
                created_segment = True
            else:
                size = os.path.getsize(self._active_path)
                if size and size + len(frame) > self.segment_max_bytes:
                    self._rotate_active_segment(seq)
                    created_segment = True

            fh = self._active_fh
            active = state['active']
            self._active_offsets[seq] = fh.tell()
            fh.write(frame)
            fh.flush()
            os.fsync(fh.fileno())

            state['next_seq'] = seq + 1
            for seg in state['segments']:
                if seg['name'] == active['name']:
                    seg['hi'] = seq
                    break
            if created_segment:
                # A brand-new segment must become reachable before its first
                # record can be acknowledged, so publish the segment and the
                # watermark together.  Appends to an existing active segment
                # only touch the fsynced log: on restart the active-segment
                # scan rebuilds its hi and the watermark from the frames that
                # actually reached disk.
                self._write_manifest(state)
            # The record is fully durable (and its segment manifest-known)
            # at this point; let the subscription store journal the matching
            # change event before the terminal is acknowledged.  A kill
            # before this line leaves a committed record without an event,
            # which the store re-appends during recovery.
            listener = self._event_listener
            if listener is not None:
                listener.on_opinion_committed(seq)
            return seq

    def _create_active_segment(self, base_seq):
        state = self._state
        name = _segment_name(base_seq)
        path = self._segment_path(name)
        fh = open(path, 'ab+')
        self._active_fh = fh
        self._active_path = path
        self._active_offsets = {}
        state['active'] = {'name': name, 'base': base_seq}
        state['segments'].append({
            'name': name, 'lo': base_seq, 'hi': base_seq - 1,
            'retained': False,
        })
        self._fsync_dir()

    def _rotate_active_segment(self, base_seq):
        """Seal the current active segment and open a new one."""
        self._active_fh.flush()
        os.fsync(self._active_fh.fileno())
        self._active_fh.close()
        self._active_fh = None
        self._create_active_segment(base_seq)

    # ------------------------------------------------------------------
    # exports (supervisor snapshots)
    # ------------------------------------------------------------------
    def open_export(self):
        """Open an export pinned to the current complete commit point.

        Returns a credential dict ``{"export_id", "token", "first_seq",
        "last_seq", "count"}``.  The export's inclusive range is fixed at
        opening time and is unaffected by later submissions or compaction.
        Raises :class:`ExportLimitError` when two exports are already open.
        """
        with self._lock:
            state = self._state
            if len(state['exports']) >= MAX_OPEN_EXPORTS:
                raise ExportLimitError(
                    f'at most {MAX_OPEN_EXPORTS} exports may be open at once')
            first = state['compaction_cutoff'] + 1
            last = state['next_seq'] - 1
            export_id = uuid.uuid4().hex
            token = secrets.token_urlsafe(18)
            state['exports'][export_id] = {
                'export_id': export_id,
                'token': token,
                'first': first,
                'last': last,
                'cursor': first,
                'pages': 0,
                'opened_at': _utcnow_iso(),
            }
            self._pin_segments_for(first, last)
            self._write_manifest(state)
            export = state['exports'][export_id]
            return {
                'export_id': export_id,
                'token': token,
                'first_seq': first,
                'last_seq': last,
                'count': max(0, last - first + 1),
                'opened_at': export['opened_at'],
            }

    def _pin_segments_for(self, first, last):
        """Mark every segment intersecting ``[first, last]`` as retained."""
        if first > last:
            return
        state = self._state
        for seg in state['segments']:
            if seg['lo'] <= last and seg['hi'] >= first:
                seg['retained'] = True

    def _get_export(self, export_id, token):
        export = self._state['exports'].get(export_id)
        if export is None or not secrets.compare_digest(
                export['token'], token or ''):
            raise ExportNotFound('unknown export_id or invalid token')
        return export

    def read_page(self, export_id, token, limit=DEFAULT_PAGE_SIZE,
                 cursor=None):
        """Read one page of an open export in sequence-number order.

        ``cursor`` is the sequence number to start at; when omitted the export
        resumes at its persisted position (so a supervisor restart keeps
        paging where it stopped).  The response carries the records, the next
        cursor and a ``done`` flag.  The served cursor is persisted before the
        call returns.
        """
        with self._lock:
            state = self._state
            export = self._get_export(export_id, token)
            limit = min(MAX_PAGE_SIZE, max(1, int(limit)))
            first, last = export['first'], export['last']

            if cursor is None:
                cursor = export['cursor']
            cursor = max(first, min(int(cursor), last + 1))

            records = []
            seq = cursor
            while seq <= last and len(records) < limit:
                record = self._read_record(seq)
                if record is None:
                    # Every seq in an export's pinned range must map to a
                    # retained segment; a miss means the on-disk invariant was
                    # violated, so fail loudly instead of returning a page the
                    # caller can never advance past.
                    raise LedgerError(
                        f'ledger gap: seq {seq} is inside export range '
                        f'[{first}, {last}] but no segment holds it')
                records.append(record)
                seq += 1
            next_cursor = seq
            done = next_cursor > last

            export['cursor'] = next_cursor
            export['pages'] += 1
            self._write_manifest(state)
            return {
                'export_id': export_id,
                'first_seq': first,
                'last_seq': last,
                'cursor': cursor,
                'next_cursor': next_cursor,
                'done': done,
                'count': max(0, last - first + 1),
                'records': records,
            }

    def _segment_for_seq(self, seq):
        for seg in self._state['segments']:
            if seg['lo'] <= seq <= seg['hi']:
                return seg
        return None

    def _read_record(self, seq):
        seg = self._segment_for_seq(seq)
        if seg is None:
            return None
        active = self._state['active']
        if active is not None and seg['name'] == active['name']:
            offset = self._active_offsets.get(seq)
            if offset is None:
                return None
            record, _ = self._read_frame(self._active_fh, offset)
            return record
        offsets = self._sealed_offsets.get(seg['name'])
        if offsets is None:
            offsets = self._index_sealed_segment(seg['name'])
            self._sealed_offsets[seg['name']] = offsets
        offset = offsets.get(seq)
        if offset is None:
            return None
        path = self._segment_path(seg['name'])
        with open(path, 'rb') as fh:
            record, _ = self._read_frame(fh, offset)
            return record

    def _index_sealed_segment(self, name):
        """Build ``{seq: file offset}`` for a sealed segment once."""
        offsets = {}
        path = self._segment_path(name)
        with open(path, 'rb') as fh:
            offset = 0
            while True:
                record, new_offset = self._read_frame(fh, offset)
                if record is None:
                    break
                offsets[record['seq']] = offset
                offset = new_offset
        return offsets

    def close_export(self, export_id, token):
        """Close an export and release the segments only it was pinning."""
        with self._lock:
            state = self._state
            export = self._get_export(export_id, token)
            first, last = export['first'], export['last']
            del state['exports'][export_id]

            # Recompute retention from the exports that remain, then mark for
            # deletion anything that is now unpinned history.  The manifest
            # commit precedes the unlinks so a crash never removes a file a
            # committed manifest still references.
            self._recompute_retention()
            removed = self._sweep_segments()
            self._write_manifest(state)
            self._unlink_files(removed)
            return {
                'export_id': export_id,
                'first_seq': first,
                'last_seq': last,
                'removed_segments': removed,
                'open_exports': len(state['exports']),
            }

    def _recompute_retention(self):
        state = self._state
        for seg in state['segments']:
            seg['retained'] = False
        for export in state['exports'].values():
            self._pin_segments_for(export['first'], export['last'])
        # Subscription floor: segments holding records that an
        # unacknowledged change event can still reference must survive
        # compaction sweeps exactly like export-pinned ones.
        hook = self._retention_hook
        floor = hook() if hook is not None else None
        if floor is not None:
            for seg in state['segments']:
                if seg['hi'] >= floor:
                    seg['retained'] = True

    def reclaim_unpinned_history(self):
        """Re-derive retention and physically drop unpinned history segments.

        Called by the subscription store after an acknowledgement advances
        every subscription past some records: segments those records lived in
        may now be reclaimable.  The commit protocol matches
        :meth:`close_export` -- the manifest drop is committed before any
        file is unlinked.  Returns the removed segment names.
        """
        with self._lock:
            self._recompute_retention()
            removed = self._sweep_segments()
            if removed:
                self._write_manifest(self._state)
                self._unlink_files(removed)
            return removed

    def _sweep_segments(self):
        """Plan the deletion of history segments without touching the disk.

        The caller must persist the manifest *before* unlinking the returned
        file names (see :meth:`_unlink_files`); a crash in between then leaves
        files that no committed manifest references, which recovery removes as
        orphans.  A segment is history once its range starts at or below the
        cutoff, so it is reclaimable when no open export retains it and it is
        not the active append target.
        """
        state = self._state
        active_name = state['active']['name'] if state['active'] else None
        cutoff = state['compaction_cutoff']
        removed = []
        survivors = []
        for seg in state['segments']:
            is_history = seg['lo'] <= cutoff
            if (is_history and not seg['retained'] and
                    seg['name'] != active_name):
                removed.append(seg['name'])
            else:
                survivors.append(seg)
        for name in removed:
            self._sealed_offsets.pop(name, None)
        state['segments'] = survivors
        return removed

    def _unlink_files(self, names):
        """Physically remove files *after* the manifest drop is committed."""
        deleted = []
        for name in names:
            path = self._segment_path(name)
            if os.path.exists(path):
                os.unlink(path)
                deleted.append(name)
        if deleted:
            self._fsync_dir()
        return deleted

    # ------------------------------------------------------------------
    # compaction (supervisor organizing old records)
    # ------------------------------------------------------------------
    def compact(self, cutoff):
        """Organize away every entry with ``seq <= cutoff``.

        Entries at or below ``cutoff`` disappear from all exports opened
        afterwards.  Segments an already-open export can still read stay on
        disk (and readable) until that export closes.  Submissions concurrent
        with compaction simply block briefly and then continue with fresh
        sequence numbers; the monotonic numbering is never reused.
        """
        with self._lock:
            state = self._state
            cutoff = int(cutoff)
            high_water = state['next_seq'] - 1
            if cutoff < 0 or cutoff > high_water:
                raise CompactionError(
                    f'cutoff {cutoff} must be within 0..{high_water}')
            if cutoff <= state['compaction_cutoff']:
                raise CompactionError(
                    f'cutoff {cutoff} is not above the current cutoff '
                    f'{state["compaction_cutoff"]}')

            active = state['active']
            retained_names = {seg['name'] for seg in state['segments']
                              if seg.get('retained')}

            # At most one segment straddles the cutoff (segments are
            # contiguous).  Whether sealed or active, its below-cutoff prefix
            # must be split off so the old bytes can be reclaimed once no
            # export pins them, while the surviving suffix stays readable.
            straddler = next(
                (seg for seg in state['segments']
                 if seg['lo'] <= cutoff < seg['hi']), None)
            if straddler is not None:
                self._rewrite_straddling_segment(
                    straddler, cutoff, straddler['name'] in retained_names)
            elif active is not None:
                active_seg = next(
                    seg for seg in state['segments']
                    if seg['name'] == active['name'])
                if active_seg['hi'] <= cutoff:
                    # Every existing record is below the cutoff: seal the
                    # active segment and let the next submission open a fresh
                    # one above the cutoff.
                    self._active_fh.flush()
                    os.fsync(self._active_fh.fileno())
                    self._active_fh.close()
                    self._active_fh = None
                    state['active'] = None

            state['compaction_cutoff'] = cutoff
            # Re-derive retention from the open exports against the *new*
            # segment layout.  A split creates a replacement segment that an
            # already-open export can still read; without this recompute it
            # would be born retained=False and be swept away at a later
            # compaction, silently dropping records that export must serve.
            self._recompute_retention()
            removed = self._sweep_segments()
            # Publish the new cutoff, the split and the segment drop as one
            # commit point; only then unlink the history files.
            self._write_manifest(state)
            self._unlink_files(removed)
            return {
                'cutoff': cutoff,
                'next_seq': state['next_seq'],
                'removed_segments': removed,
                'retained_segments': [
                    seg['name'] for seg in state['segments']
                    if seg.get('retained')],
            }

    def _rewrite_straddling_segment(self, straddler, cutoff, was_retained):
        """Split ``straddler`` at ``cutoff``.

        The frames with ``seq > cutoff`` are copied verbatim into a new
        segment whose base is ``cutoff + 1``.  The old segment is sealed and
        stays on disk only while an open export pins it; the sweep after the
        manifest commit removes it otherwise.  When the straddler is the
        active segment the replacement becomes the new active segment.
        """
        state = self._state
        active = state['active']
        is_active = active is not None and \
            straddler['name'] == active['name']

        # Snapshot the surviving frames (seq > cutoff) from the old file.
        surviving = []
        path = self._segment_path(straddler['name'])
        with open(path, 'rb') as fh:
            offset = 0
            while True:
                record, new_offset = self._read_frame(fh, offset)
                if record is None:
                    break
                if record['seq'] > cutoff:
                    fh.seek(offset)
                    header = fh.read(8)
                    (length,) = int.from_bytes(header, 'big'),
                    surviving.append((record, header + fh.read(length)))
                offset = new_offset

        if is_active:
            # Stop appending to the old segment before publishing the rewrite.
            self._active_fh.flush()
            os.fsync(self._active_fh.fileno())
            self._active_fh.close()
            self._active_fh = None

        new_base = cutoff + 1
        new_name = _segment_name(new_base)
        new_path = self._segment_path(new_name)
        tmp_path = new_path + '.tmp'
        with open(tmp_path, 'wb') as fh:
            for _record, frame in surviving:
                fh.write(frame)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, new_path)
        self._fsync_dir()

        # The old segment is now sealed history covering only [lo, cutoff].
        # Its physical file may still contain the frames above the cutoff
        # (they were copied, not moved, into the replacement), but the
        # manifest no longer references them: capping ``hi`` keeps the two
        # segments non-overlapping so future exports pin and read only the
        # replacement.  The unreferenced tail is harmless and disappears with
        # the file once no open export retains it.
        straddler['retained'] = was_retained
        straddler['hi'] = cutoff
        new_hi = surviving[-1][0]['seq'] if surviving else new_base - 1
        state['segments'].append({
            'name': new_name, 'lo': new_base, 'hi': new_hi,
            'retained': False,
        })
        self._sealed_offsets.pop(straddler['name'], None)

        if is_active:
            state['active'] = {'name': new_name, 'base': new_base}
            # Reopen the replacement for appends and build its offset map.
            self._active_fh = open(new_path, 'ab+')
            self._active_path = new_path
            self._active_offsets = self._index_active_offsets()

    # ------------------------------------------------------------------
    # inspection / lifecycle
    # ------------------------------------------------------------------
    def status(self):
        """Return a JSON-serializable summary of the ledger state."""
        with self._lock:
            state = self._state
            return {
                'directory': self.directory,
                'next_seq': state['next_seq'],
                'last_seq': state['next_seq'] - 1,
                'compaction_cutoff': state['compaction_cutoff'],
                'active_segment': state['active']['name']
                if state['active'] else None,
                'segments': [dict(seg) for seg in state['segments']],
                'open_export_count': len(state['exports']),
                'exports': [
                    {
                        'export_id': export['export_id'],
                        'first_seq': export['first'],
                        'last_seq': export['last'],
                        'cursor': export['cursor'],
                        'pages': export['pages'],
                    }
                    for export in state['exports'].values()
                ],
                'total_bytes': self.disk_bytes(),
            }

    def disk_bytes(self):
        """Total size in bytes of ledger-owned files in the directory."""
        total = 0
        for name in os.listdir(self.directory):
            path = os.path.join(self.directory, name)
            if os.path.isfile(path):
                total += os.path.getsize(path)
        return total

    def close(self):
        """Flush and release open file handles (state stays on disk)."""
        with self._lock:
            if self._active_fh is not None:
                self._active_fh.flush()
                os.fsync(self._active_fh.fileno())
                self._active_fh.close()
                self._active_fh = None
                self._active_path = None
