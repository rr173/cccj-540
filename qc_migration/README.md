# Online, group-scoped Redis migration for `python-socketio`

This package lets a group of Socket.IO async workers backed by
`AsyncRedisManager` move from one Redis instance to another **without dropping
client connections** and **without changing SIDs, namespaces or room
memberships**.  Terminals keep using their existing client protocol and
long-lived connections throughout the cut-over.

It directly addresses the split-brain symptom in the ticket: two workers of
the same group connected to different Redis instances could not exchange room
events or directed calls, even with identical channel and room names.

## Why the stock manager cannot do this

`AsyncRedisManager` binds a process to one Redis and one pub/sub channel for
its whole lifetime.  Moving to another Redis normally means recreating the
manager, which:

* resets the in-process room/SID registries and pending acknowledgements;
* interrupts the single background listener;
* gives no coordinated moment at which the whole group is safe on the new
  instance, so the old Redis cannot be shut down confidently.

## How it works

`MigratableAsyncRedisManager` keeps everything the upstream manager relies on
— a stable per-process `host_id`, the in-process `rooms`/`callbacks`
registries, and one merged consumer stream — but makes the Redis endpoints
behind them reconfigurable.

A migration is three coordinated phases, run on **every** worker of the group:

| Phase | Old Redis | Target Redis | Publisher |
|-------|-----------|--------------|-----------|
| `attach` | consumed | connected + consumed | old |
| `switch` | consumed | consumed | **target** |
| `detach` | closed | consumed | target |

Three correctness mechanisms make the overlap safe:

1. **Exactly-once de-duplication.** Every published envelope gets a unique
   `_mid`.  While both Redis instances are consumed, an envelope that is
   visible on both (or delivered twice by a reconnect) is handled once.  The
   window is bounded by count and age.
2. **Stable `host_id` and ack ids.** Acknowledgement callbacks always carry
   the original sender's `host_id` and the original local ack id, even when
   they are published after the cut-over.  An `AsyncServer.call()` that was
   outstanding during the migration therefore completes when the terminal
   eventually replies — even if that reply only happens after the old Redis
   is gone.
3. **Group-specific channels on the shared target.** The target channel is
   derived as `socketio:<group>`, so two groups that reuse the same room
   names, SIDs and local ack numbers remain fully isolated when they land on
   the same Redis.

The client-facing Socket.IO protocol is unchanged; the only wire-format
addition is the private `_mid` field, which older managers ignore.

## Operator workflow

### Per worker (HTTP control plane)

Every worker exposes a small authenticated control API alongside its Socket.IO
service:

```
GET  /migration/status
POST /migration/attach   {"target_url": "...", "channel": "..."}
POST /migration/switch
POST /migration/detach
POST /migration/abort
```

### Whole group (recommended)

Use the orchestrator, which PINGs the target Redis first, drives every worker
through the phases, rolls the group back on any failure, and reports when the
old Redis is safe to shut down:

```bash
qc-migrate \
  --group qc-A \
  --worker http://worker-a1:9001 --worker http://worker-a2:9001 \
  --target-redis redis://redis-new:6379/0 \
  --old-redis redis://redis-old:6379/0 \
  --old-channel socketio-qc-A
```

Success output contains:

```json
{
  "group": "qc-A",
  "phases": {"attach": 2, "switch": 2, "detach": 2},
  "old_redis_safe_to_shutdown": true,
  "worker_states": [ {"state": "steady_new", ...}, ... ]
}
```

Only when `old_redis_safe_to_shutdown` is `true` (every worker reports
`steady_new` and the old channel has zero subscribers) should the old Redis be
powered off.

### Failure semantics

* If the **target Redis is unreachable when the operation starts**, the
  orchestrator fails fast with a clear error.  No worker changes state and the
  group keeps serving on the old Redis.
* If a phase fails on any worker after work began, the orchestrator calls
  `abort` on every worker, closing target connections and returning the group
  to `steady_old`.

## Guarantees verified by the test suite

* terminals keep the same connection, SID, namespace and room across the
  cut-over; ordinary JSON room events use the existing room and `skip_sid`
  semantics and reach every in-room terminal **exactly once**;
* two groups may share room names, SIDs and local ack numbers while their
  events and acknowledgements stay correctly attributed, and the target's
  existing tenant keeps working;
* an in-flight cross-worker `AsyncServer.call()` is delivered once and
  completes with the terminal's real ack before its timeout, even if the
  terminal answers only after the old Redis has been shut down;
* legal requests issued concurrently by both groups throughout the migration
  all succeed, and both groups continue after the old Redis is gone.

## Repository layout

```
qc_migration/
  manager.py       MigratableAsyncRedisManager (state machine + dedup)
  control.py       per-worker HTTP control plane
  orchestrator.py  group-wide migration, fail-fast and rollback
  worker.py        example Socket.IO worker wiring everything together
  business_api.py  HTTP hooks used by the external business client
  review_ledger.py durable local review-opinion ledger (crash-safe)
  review_api.py    supervisor HTTP routes for exports and compaction
  terminal.py      in-process terminal simulator (unit/integration tests)
  ops_cli.py       `qc-migrate` command
tests/             pytest cases (fakeredis, two groups, four workers)
demo/              real multi-process acceptance harnesses
deploy/            Dockerfile and docker-compose for the container topology
```

## Durable local review ledger

A terminal's `submit_review` acknowledgement is now backed by a crash-safe,
per-worker local ledger (`review_ledger.py`).  Every successful ack
corresponds to exactly one fsynced entry with a gap-free, submission-ordered
sequence number, so opinions can no longer be lost on restart and the quality
supervisor has a durable way to export them.

### On-disk format and durability

* Records are length-prefixed JSON frames appended to rolling
  `segment-NNN.log` files; `manifest.json` (written via
  `tmp + fsync + rename + fsync(dir)`) is the single source of truth for the
  sequence watermark, segment ranges, open exports and the compaction cutoff.
* A hard kill mid-write can only leave a partial trailing frame, which is
  truncated on restart.  Confirmed records, finished compactions and live
  exports all survive; the unconfirmed record either fully appears or is
  absent and never consumes or rewrites a confirmed number.
* Metadata changes (export open/page/close, compaction) are committed through
  the atomic manifest rename; segment files are only unlinked *after* the
  manifest that drops them has been committed, so a crash never removes a file
  a committed manifest still references.

### Supervisor HTTP API (on the worker's Socket.IO port)

```
POST /reviews/exports                         open a snapshot export
GET  /reviews/exports/{id}/pages?token=&cursor=&limit=   read a page
POST /reviews/exports/{id}/close   {"token": "..."}       close an export
POST /reviews/compact              {"cutoff": N}          organize old entries
GET  /reviews/status                                       inspect the ledger
```

* **Snapshot semantics.** Opening an export pins the inclusive
  `[first_seq, last_seq]` range visible at that commit point and returns an
  `export_id` plus a secret `token`.  Later submissions and compactions never
  change an open export's range.  At most two exports may be open at once.
* **Resumable pagination.** Pages return records in sequence order with a
  `next_cursor`; omitting the cursor resumes at the position persisted
  server-side, so paging continues from the same place after a worker restart.
* **Compaction with pinned history.** `compact(cutoff)` hides every entry with
  `seq <= cutoff` from future exports while open exports keep reading their own
  pre-compaction records.  Segments an open export still needs are retained
  physically until that export closes.  With ~24 MiB of incompressible history
  and under 1 MiB retained, closing the last relevant export brings the total
  ledger footprint well under the 12 MiB budget (a test asserts this on real
  random data).

The ledger directory defaults to `./qc-ledger/<group>/<worker-id>` and can be
overridden with `--ledger-dir` or the `QC_LEDGER_DIR` environment variable.


## Running the tests

```bash
pip install -e .[test]
pytest -q
```

## Real-process acceptance

`demo/acceptance_multiprocess.py` and `demo/acceptance_call_survives_shutdown.py`
launch two real `redis-server` processes, four worker processes and terminal
client processes over real TCP sockets, then perform the migration, shut the
old Redis down, and reconcile every terminal receipt against the emitted
ledger.  They require a local `redis-server`/`redis-cli`; the harness points at
`/workspace/.local-redis` by default (override the constants at the top of the
module for another location).
