"""Unit and durability tests for :class:`qc_migration.review_ledger`.

The tests exercise the full lifecycle the ticket requires:

* gap-free, submission-ordered sequence numbers with every ack durable;
* snapshot exports (at most two) whose ranges never move;
* resumable, ordered pagination including across a worker restart;
* compaction that hides old entries from new exports while open exports keep
  their own history, and reclaims the bytes once the last export closes;
* crash recovery from torn trailing frames and orphan files;
* the disk-space budget: ~24 MiB of incompressible history collapses to well
  under 12 MiB after the last referencing export closes.
"""

import base64
import json
import os
import struct
import threading

import pytest

from qc_migration.review_ledger import (
    CompactionError,
    ExportLimitError,
    ExportNotFound,
    ReviewLedger,
)

MI = 1024 * 1024


@pytest.fixture
def ledger(tmp_path):
    led = ReviewLedger(str(tmp_path / 'ledger'),
                       segment_max_bytes=64 * 1024)
    yield led
    led.close()


def _drain(led, credential, page_size=37):
    """Page an export fully, exercising the cursor protocol."""
    out = []
    cursor = None
    while True:
        page = led.read_page(credential['export_id'], credential['token'],
                             limit=page_size, cursor=cursor)
        out.extend(page['records'])
        if page['done']:
            return out
        cursor = page['next_cursor']


def test_append_assigns_gap_free_ordered_seq(ledger):
    payloads = [{'case': f'QC-{i}', 'score': i} for i in range(50)]
    seqs = [ledger.append(p, sid=f'term-{i % 3}')
            for i, p in enumerate(payloads)]
    assert seqs == list(range(1, 51))

    export = ledger.open_export()
    records = _drain(ledger, export)
    ledger.close_export(export['export_id'], export['token'])
    assert [r['seq'] for r in records] == list(range(1, 51))
    assert [r['data'] for r in records] == payloads
    assert all('submitted_at' in r and r['sid'] for r in records)


def test_original_json_content_round_trips_verbatim(ledger):
    tricky = {
        'unicode': '质检意见 ✓ 返品',
        'nested': {'a': [1, 2, {'b': None, 'c': True}]},
        'numbers': [3.14159, 10 ** 12, 0],
        'empty': '',
    }
    seq = ledger.append(tricky)
    export = ledger.open_export()
    page = ledger.read_page(export['export_id'], export['token'])
    ledger.close_export(export['export_id'], export['token'])
    assert page['records'][0]['seq'] == seq
    assert page['records'][0]['data'] == tricky


def test_segment_rotation_keeps_all_records_readable(ledger):
    for i in range(200):
        ledger.append({'i': i, 'pad': 'z' * 2000})
    assert len(ledger.status()['segments']) > 1
    export = ledger.open_export()
    records = _drain(ledger, export, page_size=25)
    ledger.close_export(export['export_id'], export['token'])
    assert [r['data']['i'] for r in records] == list(range(200))


def test_export_is_a_fixed_snapshot(ledger):
    for i in range(10):
        ledger.append({'i': i})
    export = ledger.open_export()
    assert (export['first_seq'], export['last_seq'], export['count']) == \
        (1, 10, 10)

    # Submissions and a second snapshot after opening must not move the first.
    for i in range(10, 20):
        ledger.append({'i': i})
    export2 = ledger.open_export()
    assert export2['count'] == 20

    records = _drain(ledger, export)
    assert [r['seq'] for r in records] == list(range(1, 11))
    ledger.close_export(export['export_id'], export['token'])
    ledger.close_export(export2['export_id'], export2['token'])


def test_at_most_two_open_exports(tmp_path):
    ledger = ReviewLedger(str(tmp_path))
    e1 = ledger.open_export()
    e2 = ledger.open_export()
    with pytest.raises(ExportLimitError):
        ledger.open_export()
    # Closing one frees a slot.
    ledger.close_export(e1['export_id'], e1['token'])
    e3 = ledger.open_export()
    ledger.close_export(e2['export_id'], e2['token'])
    ledger.close_export(e3['export_id'], e3['token'])


def test_export_credentials_are_checked(ledger):
    ledger.append({'x': 1})
    export = ledger.open_export()
    with pytest.raises(ExportNotFound):
        ledger.read_page(export['export_id'], 'wrong-token')
    with pytest.raises(ExportNotFound):
        ledger.read_page('nonexistent-id', export['token'])
    with pytest.raises(ExportNotFound):
        ledger.close_export(export['export_id'], 'wrong-token')
    ledger.close_export(export['export_id'], export['token'])


def test_pagination_resumes_after_reopen(tmp_path):
    directory = str(tmp_path / 'ledger')
    ledger = ReviewLedger(directory, segment_max_bytes=4096)
    for i in range(100):
        ledger.append({'i': i, 'pad': 'p' * 100})
    export = ledger.open_export()

    first = ledger.read_page(export['export_id'], export['token'], limit=30)
    assert [r['seq'] for r in first['records']] == list(range(1, 31))
    second = ledger.read_page(export['export_id'], export['token'], limit=30)
    assert [r['seq'] for r in second['records']] == list(range(31, 61))
    ledger.close()

    # Restart: no cursor means "resume at the persisted position".
    ledger = ReviewLedger(directory, segment_max_bytes=4096)
    resumed = ledger.read_page(export['export_id'], export['token'],
                               limit=1000)
    assert [r['seq'] for r in resumed['records']] == list(range(61, 101))
    assert resumed['done'] is True

    # An explicit cursor still works and the export range is unchanged.
    again = ledger.read_page(export['export_id'], export['token'],
                             cursor=1, limit=1000)
    assert [r['seq'] for r in again['records']] == list(range(1, 101))
    ledger.close_export(export['export_id'], export['token'])
    ledger.close()


def test_compaction_hides_old_entries_from_new_exports(ledger):
    for i in range(30):
        ledger.append({'i': i})
    ledger.compact(20)
    assert ledger.status()['compaction_cutoff'] == 20

    export = ledger.open_export()
    assert (export['first_seq'], export['last_seq']) == (21, 30)
    records = _drain(ledger, export)
    assert [r['data']['i'] for r in records] == list(range(20, 30))
    ledger.close_export(export['export_id'], export['token'])

    # New submissions keep the monotonic numbering above the cutoff.
    assert ledger.append({'i': 30}) == 31


def test_open_export_keeps_its_history_through_compaction(ledger):
    for i in range(40):
        ledger.append({'i': i})
    snapshot = ledger.open_export()  # pins 1..40
    ledger.compact(25)

    # The supervisor still reads the complete pre-compaction snapshot.
    records = _drain(ledger, snapshot)
    assert [r['seq'] for r in records] == list(range(1, 41))

    # A fresh export starts above the cutoff.
    fresh = ledger.open_export()
    assert fresh['first_seq'] == 26 and fresh['last_seq'] == 40
    fresh_records = _drain(ledger, fresh)
    assert [r['seq'] for r in fresh_records] == list(range(26, 41))

    # Submissions continue during the whole operation.
    assert ledger.append({'i': 40}) == 41
    ledger.close_export(snapshot['export_id'], snapshot['token'])
    ledger.close_export(fresh['export_id'], fresh['token'])


def test_compaction_validates_cutoff(ledger):
    for i in range(5):
        ledger.append({'i': i})
    ledger.compact(3)
    with pytest.raises(CompactionError):
        ledger.compact(3)   # must advance
    with pytest.raises(CompactionError):
        ledger.compact(2)   # cannot move backwards
    with pytest.raises(CompactionError):
        ledger.compact(99)  # above high water
    with pytest.raises(CompactionError):
        ledger.compact(-1)


def test_closing_last_export_reclaims_history_bytes(tmp_path):
    directory = str(tmp_path / 'ledger')
    ledger = ReviewLedger(directory, segment_max_bytes=128 * 1024)
    # ~400 records x ~11 KiB base64 blob => a few MiB of incompressible data.
    for i in range(400):
        ledger.append({'i': i, 'blob': base64.b64encode(
            os.urandom(8 * 1024)).decode()})
    total = ledger.status()['last_seq']
    snapshot = ledger.open_export()
    ledger.compact(total - 30)

    # While the export is open its pinned history must stay on disk.
    before_close = ledger.disk_bytes()
    assert before_close > 3 * MI
    records = _drain(ledger, snapshot, page_size=128)
    assert len(records) == total

    result = ledger.close_export(snapshot['export_id'], snapshot['token'])
    assert result['removed_segments']
    # Only the small retained tail survives; well under the 12 MiB budget.
    assert ledger.disk_bytes() < 1 * MI
    assert ledger.disk_bytes() < before_close / 4
    fresh = ledger.open_export()
    assert fresh['first_seq'] == total - 29
    fresh_records = _drain(ledger, fresh)
    assert [r['seq'] for r in fresh_records] == \
        list(range(total - 29, total + 1))
    ledger.close_export(fresh['export_id'], fresh['token'])


def test_history_24mib_shrinks_below_12mib_budget(tmp_path):
    directory = str(tmp_path / 'ledger')
    # 1 MiB segments; 300 incompressible ~80 KiB records ~= 24 MiB.
    ledger = ReviewLedger(directory, segment_max_bytes=1 * MI)
    target = 24 * MI
    written = 0
    n = 0
    while written < target:
        blob = base64.b64encode(os.urandom(60 * 1024)).decode()
        ledger.append({'case': n, 'blob': blob})
        written += len(blob)
        n += 1
    raw_size = ledger.disk_bytes()
    assert raw_size >= 23 * MI  # genuinely ~24 MiB of hard-to-compress data

    snapshot = ledger.open_export()
    cutoff = n - 10  # retain well under 1 MiB of live records
    ledger.compact(cutoff)
    # Retention keeps the full history while the export is open.
    assert ledger.disk_bytes() >= 23 * MI
    records = _drain(ledger, snapshot, page_size=128)
    assert len(records) == n

    ledger.close_export(snapshot['export_id'], snapshot['token'])
    final = ledger.disk_bytes()
    assert final <= 12 * MI, f'budget violated: {final} bytes'
    assert final < 2 * MI

    # The retained tail is fully readable from a new export, in order.
    fresh = ledger.open_export()
    tail = _drain(ledger, fresh, page_size=64)
    assert [r['seq'] for r in tail] == list(range(cutoff + 1, n + 1))
    assert tail[0]['data']['case'] == cutoff
    ledger.close_export(fresh['export_id'], fresh['token'])


def test_repair_drops_only_the_torn_tail(tmp_path):
    directory = str(tmp_path / 'ledger')
    ledger = ReviewLedger(directory)
    for i in range(1, 6):
        ledger.append({'i': i}, sid=f's{i}')
    ledger.close()

    seg = next(f for f in os.listdir(directory)
               if f.startswith('segment-'))
    with open(os.path.join(directory, seg), 'ab') as fh:
        body = json.dumps({'seq': 6, 'submitted_at': 'x', 'sid': 's6',
                           'data': {'i': 6}}).encode()
        fh.write(struct.pack('>Q', len(body)))
        fh.write(body[:9])  # partial payload: unconfirmed write
        fh.flush()
        os.fsync(fh.fileno())

    ledger = ReviewLedger(directory)
    assert ledger.status()['last_seq'] == 5
    assert ledger.append({'i': 6}) == 6  # the number is reused, never skipped
    export = ledger.open_export()
    records = _drain(ledger, export)
    assert [r['seq'] for r in records] == list(range(1, 7))
    assert records[-1]['data'] == {'i': 6}
    ledger.close_export(export['export_id'], export['token'])


def test_repair_handles_truncated_length_prefix(tmp_path):
    directory = str(tmp_path / 'ledger')
    ledger = ReviewLedger(directory)
    ledger.append({'i': 1})
    ledger.append({'i': 2})
    ledger.close()
    seg = next(f for f in os.listdir(directory)
               if f.startswith('segment-'))
    with open(os.path.join(directory, seg), 'ab') as fh:
        fh.write(b'\x00\x00\x01')
    ledger = ReviewLedger(directory)
    assert ledger.status()['last_seq'] == 2
    assert ledger.append({'i': 3}) == 3


def test_recovery_removes_orphan_files_and_stale_tmp(tmp_path):
    directory = str(tmp_path / 'ledger')
    ledger = ReviewLedger(directory)
    for i in range(3):
        ledger.append({'i': i})
    ledger.close()

    with open(os.path.join(directory, 'segment-000000000999.log'),
              'wb') as fh:
        fh.write(b'partial garbage')
    with open(os.path.join(directory, 'manifest.json.tmp'), 'w') as fh:
        fh.write('{not finished')

    ledger = ReviewLedger(directory)
    names = os.listdir(directory)
    assert 'segment-000000000999.log' not in names
    assert 'manifest.json.tmp' not in names
    assert ledger.status()['last_seq'] == 3
    assert ledger.append({'i': 3}) == 4


def test_recovery_preserves_exports_and_compaction(tmp_path):
    directory = str(tmp_path / 'ledger')
    ledger = ReviewLedger(directory, segment_max_bytes=8192)
    for i in range(40):
        ledger.append({'i': i})
    snapshot = ledger.open_export()
    page = ledger.read_page(snapshot['export_id'], snapshot['token'],
                            limit=10)
    assert page['next_cursor'] == 11
    ledger.compact(20)
    ledger.close()

    ledger = ReviewLedger(directory, segment_max_bytes=8192)
    assert ledger.status()['compaction_cutoff'] == 20
    # The open export survived with its range and its paging position.
    resumed = ledger.read_page(snapshot['export_id'], snapshot['token'])
    assert resumed['records'][0]['seq'] == 11
    full = ledger.read_page(snapshot['export_id'], snapshot['token'],
                            cursor=1, limit=1000)
    assert [r['seq'] for r in full['records']] == list(range(1, 41))

    fresh = ledger.open_export()
    assert fresh['first_seq'] == 21
    ledger.close_export(snapshot['export_id'], snapshot['token'])
    ledger.close_export(fresh['export_id'], fresh['token'])


def test_concurrent_appends_are_serialized_and_gap_free(tmp_path):
    ledger = ReviewLedger(str(tmp_path))
    errors = []

    def worker(start):
        try:
            for i in range(start, start + 100):
                ledger.append({'i': i})
        except Exception as exc:  # pragma: no cover - failure surfaced below
            errors.append(exc)

    threads = [threading.Thread(target=worker, args=(k * 100,))
               for k in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors

    export = ledger.open_export()
    records = _drain(ledger, export)
    ledger.close_export(export['export_id'], export['token'])
    assert sorted(r['seq'] for r in records) == list(range(1, 401))
    assert len({r['seq'] for r in records}) == 400


def test_compaction_split_reclaims_sealed_straddler(tmp_path):
    """The cutoff can land inside a *sealed* segment, not just the active one.

    Regression test: after such a split the original sealed segment must be
    capped at the cutoff in the manifest, become reclaimable once the last
    export closes, and never overlap the replacement segment's range.
    """
    directory = str(tmp_path / 'ledger')
    ledger = ReviewLedger(directory, segment_max_bytes=4096)
    for i in range(60):
        ledger.append({'i': i, 'pad': 'p' * 300})
    segments_before = [dict(s) for s in ledger.status()['segments']]
    assert len(segments_before) > 1

    # Pick a cutoff strictly inside an already-sealed (non-active) segment.
    active_name = ledger.status()['active_segment']
    sealed = next(s for s in segments_before
                  if s['name'] != active_name and
                  s['lo'] < s['hi'])
    cutoff = sealed['lo'] + 1  # inside the sealed segment's range

    snapshot = ledger.open_export()
    ledger.compact(cutoff)

    # No two manifest segments may overlap after the split.
    ranges = sorted((s['lo'], s['hi'])
                    for s in ledger.status()['segments'])
    for (lo1, hi1), (lo2, hi2) in zip(ranges, ranges[1:]):
        assert hi1 < lo2, f'overlapping segment ranges: {ranges}'

    # The snapshot still reads every pre-compaction record in order.
    records = _drain(ledger, snapshot, page_size=16)
    assert [r['seq'] for r in records] == list(range(1, 61))

    # A fresh export starts above the cutoff and reads the replacement only.
    fresh = ledger.open_export()
    fresh_records = _drain(ledger, fresh, page_size=16)
    assert [r['seq'] for r in fresh_records] == list(range(cutoff + 1, 61))
    ledger.close_export(fresh['export_id'], fresh['token'])

    # Closing the snapshot removes the now-unpinned historical segments,
    # including the capped original of the split straddler.
    result = ledger.close_export(snapshot['export_id'], snapshot['token'])
    assert result['removed_segments']
    final_ranges = sorted((s['lo'], s['hi'])
                          for s in ledger.status()['segments'])
    assert all(lo > cutoff for lo, _hi in final_ranges), final_ranges
    # Survivors stay non-overlapping after the sweep.
    for (lo1, hi1), (lo2, hi2) in zip(final_ranges, final_ranges[1:]):
        assert hi1 < lo2, f'overlapping survivor ranges: {final_ranges}'


def test_recovery_after_append_without_manifest_update(tmp_path):
    """An fsynced frame whose manifest watermark was never written survives.

    Appends to an already-active segment advance the in-memory watermark and
    fsync the log without rewriting the manifest on every record.  Simulate a
    hard kill there: the manifest lags behind the log, and recovery must adopt
    the frames actually on disk rather than reuse their sequence numbers.
    """
    directory = str(tmp_path / 'ledger')
    ledger = ReviewLedger(directory, segment_max_bytes=1 << 20)
    for i in range(1, 4):
        ledger.append({'i': i})
    ledger.close()

    # Hand-append two well-formed frames (seq 4 and 5) without touching the
    # manifest, exactly the state a kill after the data fsync would leave.
    # The manifest intentionally lags (it is rewritten on segment creation and
    # on metadata changes, not on every append); the fsynced log is the
    # durability record for the active segment.
    import struct
    active = next(f for f in os.listdir(directory)
                  if f.startswith('segment-'))
    with open(os.path.join(directory, active), 'ab') as fh:
        for seq in (4, 5):
            body = json.dumps(
                {'seq': seq, 'submitted_at': 'x', 'sid': 's',
                 'data': {'i': seq}}).encode()
            fh.write(struct.pack('>Q', len(body)))
            fh.write(body)
        fh.flush()
        os.fsync(fh.fileno())

    ledger = ReviewLedger(directory, segment_max_bytes=1 << 20)
    assert ledger.status()['last_seq'] == 5
    # The numbers are not reused; the next submission is seq 6.
    assert ledger.append({'i': 6}) == 6
    export = ledger.open_export()
    records = _drain(ledger, export)
    assert [r['seq'] for r in records] == list(range(1, 7))
    assert records[4]['data'] == {'i': 5}
    ledger.close_export(export['export_id'], export['token'])


def test_recovery_after_compaction_split_crash(tmp_path):
    """Crash between the segment split and the manifest commit is coherent.

    The split writes the replacement segment (fsync + rename) before the
    manifest commit.  Simulating a hard kill there leaves an unreferenced
    replacement file while the old manifest still points at the pre-split
    state; recovery must treat the new file as an orphan, keep every
    confirmed record and the open export intact, and resume cleanly.
    """
    directory = str(tmp_path / 'ledger')
    ledger = ReviewLedger(directory, segment_max_bytes=4096)
    for i in range(30):
        ledger.append({'i': i, 'pad': 'p' * 200})
    snapshot = ledger.open_export()
    cutoff = 18
    # Reproduce just the durable side effects that precede the manifest
    # commit inside compact(): a renamed replacement segment and a stale
    # manifest tmp, with the manifest itself still at the pre-compaction state.
    replacement = os.path.join(
        directory, f'segment-{cutoff + 1:012d}.log')
    with open(replacement, 'wb') as fh:
        fh.write(b'newly written replacement, never committed')
        fh.flush()
        os.fsync(fh.fileno())
    with open(os.path.join(directory, 'manifest.json.tmp'), 'w') as fh:
        fh.write('{interrupted')
    ledger.close()

    ledger = ReviewLedger(directory, segment_max_bytes=4096)
    # Compaction did not commit: cutoff unchanged and the orphan is gone.
    assert ledger.status()['compaction_cutoff'] == 0
    assert not os.path.exists(replacement)
    # All confirmed records and the export survived.
    records = _drain(ledger, snapshot, page_size=16)
    assert [r['seq'] for r in records] == list(range(1, 31))

    # The operation can simply be retried and now commits fully.
    ledger.compact(cutoff)
    fresh = ledger.open_export()
    assert fresh['first_seq'] == cutoff + 1
    fresh_records = _drain(ledger, fresh, page_size=16)
    assert [r['seq'] for r in fresh_records] == list(range(cutoff + 1, 31))
    ledger.close_export(snapshot['export_id'], snapshot['token'])
    ledger.close_export(fresh['export_id'], fresh['token'])


def test_repeated_compactions_with_interleaved_exports(tmp_path):
    """Several advancing cutoffs, rotations and exports all stay coherent."""
    directory = str(tmp_path / 'ledger')
    ledger = ReviewLedger(directory, segment_max_bytes=8192)
    total = 250
    for i in range(total):
        ledger.append({'i': i, 'pad': 'z' * 120})

    # First export pins the full history; compact in several advancing steps.
    full = ledger.open_export()
    cutoffs = [30, 75, 130, 200, 248]
    for cutoff in cutoffs:
        ledger.compact(cutoff)
        # The original export still sees everything, in order, regardless of
        # its persisted paging cursor (explicit cursor restarts at seq 1).
        seen = []
        cursor = 1
        while True:
            page = ledger.read_page(full['export_id'], full['token'],
                                    limit=64, cursor=cursor)
            seen.extend(r['seq'] for r in page['records'])
            if page['done']:
                break
            cursor = page['next_cursor']
        assert seen == list(range(1, total + 1))
        # No overlapping segment ranges at any step.
        ranges = sorted((s['lo'], s['hi'])
                        for s in ledger.status()['segments'])
        for (lo1, hi1), (lo2, hi2) in zip(ranges, ranges[1:]):
            assert hi1 < lo2

    # New submissions after all compactions keep the global numbering.
    assert ledger.append({'i': total}) == total + 1

    fresh = ledger.open_export()
    assert fresh['first_seq'] == cutoffs[-1] + 1
    fresh_records = _drain(ledger, fresh, page_size=32)
    assert [r['seq'] for r in fresh_records] == \
        list(range(cutoffs[-1] + 1, total + 2))

    ledger.close_export(fresh['export_id'], fresh['token'])
    ledger.close_export(full['export_id'], full['token'])

    # After the last referencing export closes, only post-cutoff data remains.
    final = ledger.status()
    assert all(seg['lo'] > cutoffs[-1] for seg in final['segments'])
    assert ledger.disk_bytes() < 1 * MI


def test_empty_export_behaves_cleanly(tmp_path):
    ledger = ReviewLedger(str(tmp_path))
    export = ledger.open_export()
    assert export['count'] == 0
    page = ledger.read_page(export['export_id'], export['token'])
    assert page['records'] == [] and page['done'] is True
    # The first submission afterwards is still seq 1.
    assert ledger.append({'i': 0}) == 1
    ledger.close_export(export['export_id'], export['token'])
