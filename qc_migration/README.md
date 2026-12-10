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
  review_queue.py  supervisor re-inspection queue + idempotent batch verdicts
  review_events.py change-event journal + resumable audit subscriptions
  review_api.py    supervisor HTTP routes for exports, compaction and the queue
  queue_api.py     HTTP route aliases/field tolerances for the review queue
  subscription_api.py HTTP routes for the audit-program subscriptions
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

### Supervisor re-inspection queue

On top of the ledger, each worker runs a durable **review queue**
(`review_queue.py`) for the quality supervisor's disputed opinions.  The
queue is bound to the worker's `ReviewLedger`, shares its single lock and
keeps a private copy of every enqueued opinion's original JSON in its own
append-only `queue-journal.log` (same length-prefixed frame discipline as the
segments; a torn trailing frame is truncated on recovery).

```
POST /reviews/queue/enqueue        {"ids": [1, 2, 3]}
GET  /reviews/queue?status=pending&limit=&cursor=
POST /reviews/queue/adjudicate     {"request_id": "req-1",
                                    "decisions": [{"id": 1, "verdict": "维持"},
                                                  {"id": 2, "verdict": "退回重检"}]}
GET  /reviews/queue/requests/{id}  fetch one stored receipt
GET  /reviews/queue/requests       list all committed receipts
GET  /reviews/queue/status         queue counters
```

The same endpoints are also mounted under `/reviews/review-queue/...` and
`/reviews/review_queue/...`; `POST /reviews/queue` dispatches enqueue vs
adjudication from the body shape, and the decision payload accepts
`{"verdicts": {"1": "维持", "2": "recheck"}}` and English verdict codes
(`uphold` / `return_recheck`, plus common aliases).

* **Enqueue eligibility.** Only numbers that exist in the current ledger,
  are above the compaction cutoff (not yet organized) and have never been
  enqueued are accepted.  The default enqueue call is strict: any ineligible
  id yields `409 enqueue_rejected` with a per-id reason (`unknown`,
  `organized`, `already_queued`, `already_decided`) and adds nothing;
  `{"partial": true}` commits the eligible ids and reports the skips.
* **Original text is pinned by the queue.** A successful enqueue copies the
  full ledger record (including the terminal's original JSON) into the queue
  journal.  A later compaction that moves the opinion out of new exports and
  reclaims its segment never changes the pending list; the opinion is still
  shown with its number and original JSON and can still be adjudicated.
* **Linearizable enqueue/compaction.** Queue and ledger operations share one
  lock and one commit order, so an enqueue racing compaction is equivalent to
  either `enqueue -> compact` (the queued copy survives) or
  `compact -> enqueue` (the id is rejected as organized).
* **Atomic verdict batches.** A batch carries a supervisor-chosen
  `request_id` and distinct ids with one verdict each (`维持` or
  `退回重检`).  It takes effect only when **every** id is still pending:
  the whole batch is committed in one journal frame and the response is a
  receipt containing the request id and the per-item verdicts.  Otherwise the
  whole batch is rejected with `409 batch_not_pending` (and the blocked ids
  and reasons); no opinion changes state.  Decided items leave the pending
  list forever and can never be enqueued again.
* **Contention.** Two supervisors submitting overlapping legal batches are
  serialized: the first batch commits the shared ids; the second is rejected
  in full, while the ids unique to it remain pending and can be adjudicated
  in a later batch.
* **Idempotent requests.** Replaying a committed `request_id` with the same
  ids and verdicts returns the *original* receipt (`"replayed": true`)
  without changing state.  The same request id with different verdicts is
  rejected with `409 request_id_conflict` and leaves every opinion and the
  stored receipt untouched.
* **Crash semantics.** Each batch is one fsynced journal frame that contains
  all decisions and its receipt.  A hard kill during the save can only leave a
  partial trailing frame, which recovery discards: after restart the batch
  is either fully decided (frame committed; its receipt is returned by
  replay or `GET /reviews/queue/requests/{id}`) or fully pending (torn frame
  dropped; retrying the same request applies one complete receipt).  Earlier
  confirmed receipts, the pending originals, the ledger exports and their
  paging cursors all survive; new opinions and batches continue.

`GET /reviews/status` additionally includes a `queue` summary
(`pending_count`, `decided_count`, `total_enqueued`, `request_count`,
`revision`).

### Resumable business-change subscriptions

Exports and receipts give an audit program two *separate* views, and both
move under it: once the supervisor compacts the ledger, an offline program
loses the organized-away opinions and can never reconstruct the order in
which opinions and rulings interleaved.  The **change-event store**
(`review_events.py`) closes that gap with a durable, station-scoped event
journal and named, resumable **subscriptions** -- one per audit program,
each with its own independently confirmed position.

```
POST /reviews/subscriptions                    {"name": "audit-1"}
GET  /reviews/subscriptions                    list every program's progress
GET  /reviews/subscriptions/{name}             one program's watermarks
GET  /reviews/subscriptions/{name}/events?after=&limit=   read a page
POST /reviews/subscriptions/{name}/ack         {"upto": N}
GET  /reviews/subscriptions/{name}/status      same as GET .../{name}
```

* **Station-ordered change events.**  Every successful `submit_review`
  journals exactly one *opinion* event (the event carries the opinion
  number and, at read time, the original JSON); every committed
  adjudication batch journals exactly one *ruling* event carrying the
  complete receipt.  Events are numbered with a gap-free `event_id` in
  station submission order.  Replaying an already-committed ruling request
  returns the original receipt and journals **no** new event.
* **Named, idempotent subscriptions.**  A program opens its subscription
  once under a stable name; re-opening the same name (after a reconnect or
  a worker restart) returns the persisted progress untouched.  A new
  subscription sees only business committed *after* it opened.
* **Independent, durable confirmations.**  `ack {"upto": N}` confirms the
  contiguous processed prefix and is committed atomically
  (`tmp + fsync + rename + fsync(dir)`).  The two programs' watermarks
  never affect each other.  Reads default to right after the confirmed
  watermark, so a program simply re-reads when in doubt: unacknowledged
  events are always re-readable with unchanged identifiers.
* **Offline programs never lose events.**  Submissions, rulings, exports
  and compactions never wait on a subscription.  Compaction still hides
  organized records from *new* exports, but the ledger's retention now also
  pins every segment an unacknowledged opinion event can still reference:
  the offline program catches up in the original order even after its
  opinions disappeared from fresh exports, and the pinned bytes are
  physically reclaimed once every subscription has confirmed past them.
* **Payloads are stored once.**  Opinion events reference the ledger record
  by sequence number instead of copying the JSON, which is what keeps the
  scale scenario within budget: with ~40 MiB of incompressible opinions,
  two subscriptions (one offline), a few small rulings and the first half
  organized away, ledger + subscription files stay under 48 MiB while the
  offline program can still re-read every event (asserted by a test on real
  random data).
* **Crash semantics.**  The change event is journaled (and fsynced) after
  the business record is durable and before the caller is answered, all
  under the ledger's single lock.  A hard kill can leave at most one
  committed operation without its event; recovery truncates a torn trailing
  journal frame and re-journals the missing event at the tail -- its
  correct chronological position -- without ever inventing events for
  business that predates the store (tracked via persisted baselines) or
  duplicating events that did reach disk.  Confirmed watermarks either
  survive whole or the events are simply offered again.

`GET /reviews/status` additionally includes a `subscriptions` summary
(`high_watermark`, per-subscription `start`/`ack`, `retention_floor`).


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
