# Query Checkpoints

Query checkpoints are coordinated point-in-time snapshots of both the main Pebble store and the read index. They enable consistent historical queries without affecting live operations.

Historical reads select a checkpoint that was actually captured. They do not
reconstruct arbitrary past timestamps from the live store: current attribute
values and derived indexes do not retain every superseded value. Keeping the
audit/log history permanently does not turn a live query into a historical state
query. Capture checkpoints at the reconciliation or reporting boundaries that
must remain queryable, and delete them when their storage is no longer needed.

## Lifecycle

1. **Create** via `ledgerctl query-checkpoint create` or automatic cron schedule.
2. **Query** using `checkpoint_id` on the supported read requests. Every read that exposes the
   field honors it: `GetTransaction`, `ListTransactions`, `GetAccount`,
   `ListAccounts`, `GetLedger`, `GetLedgerStats`, `AggregateVolumes`,
   `GetNumscript`, `ListNumscripts`, `GetLog`, `ListLogs`, and `InspectIndex`.
   A non-zero `checkpoint_id` routes the read to a controller bound to the
   checkpoint's main store and read index instead of the live ones.
3. **Delete** via `ledgerctl query-checkpoint delete <id>` when no longer needed.

Checkpoint IDs are assigned sequentially by the FSM (1, 2, 3, ...).

## Creation Flow

1. Client submits a `create_query_checkpoint` request through `BucketService.Apply` — the only gRPC entry point for it since EN-1954. Admission accepts the trigger only as the last action of a batch. The local audit projection does not gate admission.
2. The request is proposed through Raft consensus.
3. The FSM commits pending state and records `QueryCheckpointState` metadata in
   Pebble, including the entry's Raft applied index `H`.
4. The Applier materializes the main store at `{dataDir}/query-checkpoints/{id}/main/`, **per-replica** and **atomic**: flush the live main store, build into `main.tmp/`, fsync, write `.ready` into the temp directory, rename, fsync the parent. The flush puts committed memtable rows into SSTs before the checkpoint is copied, avoiding a large checkpoint WAL that would otherwise replay into many memtables on each read-only open. It may delay later Raft apply batches for the duration of the flush. A flush failure leaves the live store usable but publishes no checkpoint; the attempt is cleaned up and retried through recovery. `pebble.DB.Checkpoint` writes the MANIFEST that makes a directory openable *before* it copies any residual WAL files, so a directory caught mid-copy may open while missing writes made after the flush; the marker is what vouches for completeness, and because it is written before the rename the final path never exists without it. Residual state after a crash is nothing, a temp directory (marked or not), or the finished result. The Applier is gated for the whole materialization — later entries wait in the spool, the live store stays at `H` — and the spool is reset on restart, so `RecoverAndReplay` reopens with the live store still at `H`: before replaying the WAL it rebuilds the main store of every registered checkpoint whose `applied_index` equals the live index and whose marker is missing, discarding any temp residue. A call against a marked directory is a no-op, which keeps the materialization idempotent; the applier does not re-cross the trigger entry (its cursor commits in the same batch as that entry, and apply skips entries at or below the cursor), so the no-op is a guard rather than a path the applier depends on.
5. The index builder folds the complete audit entry ending in
   `CreatedQueryCheckpointLog`. With audit search enabled, the same commit
   publishes the business and audit-search certificates for `H`. Creation
   records restored from another cluster carry `restored_from_backup`. The
   builder folds their historical effects and skips local capture because the
   physical main checkpoint is absent. It certifies the destination Raft
   target after reaching that target's audit and log heads.
6. Only after every promised projection covers `H`, the builder flushes the
   WAL-less read store and materializes `{dataDir}/query-checkpoints/{id}/readindex/`.
   The flush is required: otherwise newly committed memtable-only rows and
   certificates have no WAL or SST for Pebble to link. The physical snapshot
   includes internal progress, per-index version state, backfill cursors, and
   the EN-1771 per-ledger `EMPTY`/`NON_EMPTY` history tracker at that same
   certified boundary. Materialization is **per-replica** and **atomic**: build
   into `readindex.tmp/`, fsync, rename, then write `.ready` last. The
   audit search uses the same fold boundary. The builder holds the checkpoint
   lease before opening the frozen primary store and through publication.
   Checkpoint reads still trim
   every candidate to the audit sequence visible in the frozen main store. A crash before the marker never
   exposes a partial checkpoint. Link/compaction races are retried from a clean
   temp directory. The builder commits the whole audit entry containing the
   trigger, any preceding index mutations, the business audit cursor, the
   log watermark, and the pending checkpoint position in one Pebble batch.
   A second commit clears the pending position after publication or a
   skip when the local projection has failed or the frozen audit fields
   cannot be certified. The worker allows one backfill batch per field in the
   unpublished copy, with a one-second deadline checked during backfill.
   When a field's incarnation and audit sequence match the frozen main
   store, the builder can lower a later Raft certificate to `H` in the
   copy while retaining its index rows. Raft-only progress leaves the rows
   at the same audit sequence.
   If a field remains incomplete or the deadline expires, the worker discards
   the temporary copy, clears the pending position and continues the business
   fold without publishing `.ready`. If the builder stops between the commits,
   it rereads the checkpoint action and retries at the same folded boundary.
   The first commit can survive with no directory, a markerless directory,
   or a marked directory. Retry reuses the folded certificates, discards
   unmarked residue, and keeps any already marked directory.
7. Both stores are opened read-only when a query specifies `checkpoint_id`, and
   only once **both** directories carry their `.ready` marker — openability is
   not a completeness signal (see step 4). Reads additionally verify the frozen
   read projection certificate against the main checkpoint's durable applied
   index rather than trusting `.ready` alone. Opening the pair also acquires a
   node-local filesystem lease before checking readiness. A committed deletion
   rejects later acquisitions immediately, but physical removal of both
   directories waits for every already-acquired reader to close; this preserves
   lazy Pebble SST opens for the reader's full lifetime.
8. **One open serves every concurrent reader of a checkpoint.** Pebble takes a
   directory lock on open and keeps the held paths in a process-global table, so
   a second open of a directory this process already holds fails with `lock held
   by current process`; `ReadOnly` does not exempt it, because the lock exists to
   keep writers from corrupting each other. A checkpoint is frozen and every one
   of these opens is read-only, so there is no writer to exclude:
   `checkpointStoreCache` (`internal/adapter/grpc/checkpoint_store_cache.go`)
   holds one open per checkpoint id, refcounted, and the last reader to leave
   closes both databases. A cache at rest holds no handles, so nothing has to be
   drained at shutdown. Three properties it depends on:
   - **The lease of step 7 stays per-reader.** Taking it once per shared open
     would let a reader arriving after a committed deletion be served from an
     open held by an earlier one; per-reader keeps such a reader refused at
     acquisition, as that step describes.
   - **The close runs in the same critical section that removes the entry.**
     Removing it first would let a reader arriving mid-close install a fresh
     entry and open the directory while Pebble still held its lock. The cost is
     that a slow close briefly delays acquisitions of other checkpoints.
   - **Readers waiting on another reader's open honor their context**, and the
     open unwinds any handle it has taken on a panic as well as on an error — one
     left open would hold the directory lock against every later reader. A panic
     inside `pebble.Open` is unwound by Pebble itself: the pinned Pebble fork
     implementation defers releasing its directory lock before propagating the
     panic. Ledger logs the recovered panic and returns an error to affected
     readers; the shared entry is withdrawn as that error publishes, so a reader
     arriving afterwards opens again.

## Readiness and Error Contract

Both halves materialize asynchronously on each replica (steps 4 and 6).
Each component publishes its own `.ready` marker. Reads require both markers
because an incomplete directory can still open successfully. Recovery runs
locally at restart while the corresponding recovery boundary is intact. A
follower that installs a donor snapshot at a checkpoint's creation index can
also recover its primary directory before replaying later entries.

- A fresh `Apply` scans the committed logs for a creation and waits for both
  local markers, or a concurrent deletion, before signing or stripping
  response payloads. Normal projections can advance while a local checkpoint
  stays unavailable. The markers establish readiness. The log watermark and
  pending checkpoint position distinguish a folded creation from a completed
  filesystem attempt.
- A follower forwards to the leader, which waits for its own markers first.
  After a successful leader response the follower waits for its own markers
  if it received the creation log. With `skip_response=true` the leader strips
  that payload, so only the leader waits.
- If the builder clears the pending creation without a read-index marker, the
  normal projection fails before publishing that marker, or the local primary
  store passes the creation index without a main marker, a fresh `Apply` reports
  `CHECKPOINT_COMMITTED_NOT_READY` (gRPC `FailedPrecondition`, HTTP 400).
  For the primary check, the waiter samples a fresh local snapshot and then
  checks the marker. At the creation index the applier can still be capturing
  the main store. A follower that installs a later donor snapshot can have
  the registry row and log without ever applying the creation entry locally.
  The waiter compares indexes only for a registry row with a known creation
  index from the current cluster.
  The full batch has committed. The checkpoint ID is in the message and the
  gRPC `ErrorInfo.metadata.checkpointId`. On a forwarded call the error may
  come from the leader before the follower checks its own markers.
  A caller deadline or cancellation ends the wait and cannot roll back
  committed work. A lost or canceled response may leave the caller uncertain
  whether the batch committed. Retry the same batch and retained idempotency
  key to recover its outcome.
- **An idempotent replay returns the historical outcome immediately.** A keyed
  creation can be retried after deletion or while its first call is still
  materializing. The retry returns the original log/checkpoint IDs without
  creating a new log, recreating the checkpoint, or waiting for a marker.
  Success records the original mutation; it does not promise that the resource
  still exists or is currently ready. The FSM sets `Replayed` at the deduplication
  gate; admission and the controller retain it alongside the resolved logs.
  The leader emits the server-produced `ledger-apply-replayed` response trailer,
  and forwarding followers require and preserve it. A request header cannot
  suppress the wait. Inferring replay from log payloads or marker existence
  would confuse historical results with fresh creations or follower lag.
- **Deletion supersedes an in-flight new creation's readiness wait.** Each wait
  checks a fresh, consistent main-store snapshot: an absent checkpoint row
  with a next checkpoint ID greater than this ID proves it was allocated and
  subsequently deleted. Absence before allocation is follower lag and continues
  waiting. The wait rechecks after read-index progress, at most every 100 ms,
  and immediately before returning a terminal readiness error. This gives
  deletion precedence if it committed before the waiter observed a missing
  marker. The wait returns the committed creation success without recreating
  files. A deletion racing after readiness
  can still make a subsequent read return `NotFound`; success is not a resource
  lease. The registry deletion commits before filesystem cleanup, so the wait
  can end while cleanup is still removing directories. No durable tombstone or
  new restore state is introduced; the existing checkpoint counter and registry
  provide the lifecycle evidence.
- **Deletion does not invalidate an acquired reader.** The metadata deletion is
  authoritative for new requests as soon as it commits. On each replica, file
  cleanup is deferred while a request or checkpoint certification holds a
  lease. The final release removes the whole `{id}/` directory.
  The main-store apply cleanup and the read-index builder cleanup share this
  lease gate, so neither component can unlink an SST that Pebble may still open
  lazily. These leases are node-local and ephemeral because they protect only
  live process resources; checkpoint IDs are never reused.
  The index builder clears its durable pending deletion after removal succeeds
  or the lease gate defers removal to the last release. An immediate
  filesystem error keeps the action pending at the committed fold boundary.
  The builder retries it before folding later entries, including after a
  restart. Deferred removal runs at last release and logs any filesystem error
  encountered there.
- **Declared audit indexes are part of the readiness promise.** Admission does
  not read derived projection state. The shared worker commits business rows
  and already-serving audit fields before capturing the read-index directory.
  It reconciles the unpublished copy against the field declarations in the
  frozen primary checkpoint and certifies those fields at the checkpoint
  horizon. The worker checks the audit lifecycle generation again when it
  publishes `.ready`. A replica that cannot certify the checkpoint leaves its
  marker absent. Unfiltered and sequence-only audit reads use the primary.
- **A read on a node that has not yet materialized the checkpoint returns a typed, retryable error.** Checkpoint reads are served locally on whichever node receives the request (no leader routing). On a node where either half is still unmaterialized — the applier has not finished the main store, or the builder has not yet crossed the checkpoint log — `openCheckpointStores` finds a missing `.ready` marker but sees the checkpoint in the replicated `QueryCheckpointState` registry, and returns `ErrCheckpointNotReady` — reason `CHECKPOINT_NOT_READY`, mapped to gRPC `Unavailable`. This mirrors the per-replica `INDEX_BUILDING → Unavailable` pattern for metadata indexes: clients retry until that node materializes the checkpoint inline. The read never returns partial state.
- **A read for a checkpoint id that does not exist returns `NotFound`.** If there is no `.ready` marker *and* no `QueryCheckpointState` entry for the id, `openCheckpointStores` returns `NotFound` (permanent) so clients stop retrying — distinct from the retryable `Unavailable` above. A deletion committed before the read is refused at lease acquisition and resolves the same way; a deletion committed after it cannot unlink under the open (see step 7), so a read-only open that fails with both markers present is damage, never a race.
- **Transient live materialization failures are retried before later mutations.**
  The pending position remains in the read store after a failed filesystem
  action. The apply waiter samples it and the folded log watermark in the same
  snapshot. A missing marker can prove an abandoned attempt only after the
  pending action clears. Later logs, backfills, promotions, and event GC stay
  behind the retry boundary so the read store still represents the checkpoint
  horizon.
- **A missed primary capture leaves the checkpoint unavailable and releases the live fold.**
  Before creating the read-index copy, the builder samples fresh local primary
  progress and checks the primary marker. A missing marker at the creation
  index keeps the action pending. If the primary has passed that index and the
  marker is still absent, the builder clears the pending position without
  publishing a read-index marker. Later work can proceed. This covers a
  replica that installed a newer donor snapshot and a historical checkpoint
  whose files were already deleted locally.
- **A damaged directory fails permanently instead of retrying forever.** Both markers present means each half was complete when it was published, so a read-only open that then fails is damage, not lag: the error surfaces as-is and reaches the client as a sanitized permanent `Unknown` carrying a correlation ID (the node log holds the cause), never the retryable `Unavailable` that `actions.GRPCRetryPolicy` would attempt five times. Recovery is the same delete-and-recreate as the cases below. Readers already waiting on that open receive the same error; the shared entry is withdrawn as the error publishes, so the next reader to arrive opens again (step 8). A transient cause such as a descriptor or disk-space limit is not distinguished from damage.
- **A panicking open is a failed read, not a wedged checkpoint.** The pinned Pebble fork releases its directory lock while unwinding an open-time panic, and a panic out of the read-index open unwinds the main store the same call already opened. The recovered panic is logged with its stack and surfaces as an error to the readers sharing that open; the entry is withdrawn as it publishes, so a later reader opens again. No node restart is needed.
- **Restart can retry an interrupted materialization.** Main-store recovery
  requires the live store to remain at `H`. Read-index recovery after a fold
  commit requires the pending action to survive with that commit and the audit
  projection to retain the common fold's certificate (steps 4 and 6). Reads return
  `Unavailable` while either marker is missing. If the replica missed the
  creation entry and its primary store has passed `H`, or if the read builder
  cleared the pending action without a marker, the exact local recovery boundary is
  gone. Restore normal and audit projection health, then delete the unavailable
  declaration and create a new checkpoint. The `AcquireCheckpoint` client
  helper deletes and recreates on timeout. Deletion makes reads of the old
  checkpoint return `NotFound`.

The `.ready` markers and the checkpoint directories are rebuildable filesystem lifecycle state (a projection of the audit log), not a persisted Pebble projection, so they are outside the checker's scope.

## Retention cap (query-checkpoint limit)

The number of *live* query checkpoints is bounded by the Raft-replicated cluster policy (`ClusterPolicy.query_checkpoint_limit`; see [the cluster policy](../fsm/deterministic-fsm.md#36-raft-replicated-cluster-policy)). Enforcement is in the **FSM apply path, after the idempotency gate**, so a committed order resolves identically on every node:

- **`CreateQueryCheckpoint`** is rejected with `ErrCheckpointLimitReached` (`CHECKPOINT_LIMIT_REACHED`) when the live count is already at the limit. Creation never evicts; an operator deletes a checkpoint to free a slot. A limit of `0` (the unset default before any policy is committed) means uncapped — write readiness holds business writes until a policy is committed, so a real create sees a configured limit.
- **`DeleteQueryCheckpoint`** is rejected with `ErrCheckpointNotFound` (`CHECKPOINT_NOT_FOUND`) for an id that is not live, and with `ErrCheckpointIDRequired` for id `0`.

The live-id set is deterministic FSM state (`FSMState.LiveQueryCheckpointIDs`), rehydrated at boot by scanning the `SubBucketQueryCheckpoint` rows and updated by the create/delete handlers, so apply enforces the cap and existence without a Pebble read. The rows are a checker-verified projection: `compareQueryCheckpoints` re-derives the live set (with each row's `max_sequence`, `created_at`, and `applied_index`) from the `CreatedQueryCheckpoint` / `DeletedQueryCheckpoint` logs and diffs it against the stored rows, and the audit-rebuild path recreates the rows from those logs.

Admission observes live IDs and the replicated capacity policy from the batch
preparation snapshot. Earlier deletes in the batch update that view. Apply
checks journal read identities and decides from its current live set and
policy. The checkpoint ID, sequence, and Raft index come from apply.

Because enforcement sits after the idempotency gate, a keyed retry replays the first apply's frozen outcome: a create that filled the cap replays its original success, and a create that hit the limit replays that rejection (`ErrCheckpointLimitReached` is a definitive, freezable outcome) even after a slot later frees — one outcome per idempotency key.

The `pkg/actions.CreateQueryCheckpoint` and `DeleteQueryCheckpoint` helpers assign
a fresh key to each invocation so automatic transport retries after a lost
commit response preserve that invocation's identity, within the configured
idempotency retention window. Independent invocations remain independent:
creates allocate different IDs, and a second delete of the same ID still fails.
A replay returns the historical outcome without renewing the creation readiness
guarantee. Callers that retry after a helper has returned an ambiguous error must
instead retain their own key/request, using `WithIdempotencyKey` with
`CreateQueryCheckpointAction` or `DeleteQueryCheckpointAction`.

## Automatic Checkpoint Creation (Cron Scheduler)

Checkpoint creation can be automated via a cron schedule. The schedule is a runtime-modifiable configuration stored in Raft.

### Configuration

```bash
# Create a checkpoint every day at midnight
ledgerctl query-checkpoint set-schedule "0 0 * * *"

# Create a checkpoint every hour
ledgerctl query-checkpoint set-schedule "0 * * * *"

# Disable automatic creation
ledgerctl query-checkpoint delete-schedule

# Show current schedule
ledgerctl query-checkpoint get-schedule
```

The cron expression uses the standard 5-field format (`minute hour day-of-month month day-of-week`) or the extended 6-field format with an optional leading seconds field (`second minute hour day-of-month month day-of-week`).

Admission rejects a parsed expression whose next occurrence is zero, such as
`0 0 31 2 *`, with `INVALID_CRON_EXPRESSION` (`schedule never fires`). The next
occurrence is evaluated against the admission node's current clock. Raft apply
never consults the clock for schedule validation. Invalid expressions return
`INVALID_CRON_EXPRESSION`; some are rejected at admission with no audit entry,
others in apply with an audited failure.

Admission also rejects `@every` intervals of zero or less, such as `@every 0s`,
`@every -1h`, or `TZ=UTC @every 0s`, with `INVALID_CRON_EXPRESSION`
(`schedule interval must be positive`). The cron library otherwise rounds these
intervals up to one second.
Positive subsecond intervals are still rounded up to one second, and a valid
one-second schedule can consume all ten live checkpoint slots in about ten
seconds if checkpoints are not deleted.

#### Time zone prefix

The cron parser accepts a `TZ=<zone>` or `CRON_TZ=<zone>` prefix and resolves
the zone with `time.LoadLocation`. That lookup reads node-local tzdata and the
`ZONEINFO` environment variable. FSM apply parses the expression, so a zone
known on one node and unknown on another would store the schedule on one
replica and record an audited `INVALID_CRON_EXPRESSION` failure on the other.
Admission therefore accepts only `TZ=UTC ` and `CRON_TZ=UTC `, which Go
resolves without tzdata. It rejects every other prefix, including `Local`, an
empty zone, and a prefix without a following space, which makes the parser
panic. Apply parses committed entries unchanged. The check ships with the RC.7
fresh-storage cutover, so every committed schedule passed it and apply never
resolves a node-local zone; see the [upgrade note](../../../../ops/upgrades.md#query-checkpoint-schedule-time-zones).

Without a prefix the parser uses `time.Local`. That only affects when the
leader's scheduler fires, not FSM apply.

### How It Works

The `QueryCheckpointScheduler` runs on every node but only triggers checkpoint creation on the **Raft leader**. When the cron fires, the leader proposes a `CreateQueryCheckpoint` order through the admission layer directly, as a leader-internal system actor. That is not a gRPC handler, so it is outside the Apply-only rule; `ledgerctl query-checkpoint create` reaches the same order through `Apply`.

1. Raft replicates the schedule. Pebble stores it under `[0x09][bucketID BE8][0x06][0x0D]` (`BucketZoneSettings` / `SubBucketQueryCheckpointSchedule`).
2. When the schedule changes, a notification signal wakes the scheduler goroutine to recompute the next fire time.
3. On leader change, the new leader's scheduler is already running and will fire at the next scheduled time.

If the next occurrence is zero or a stored `@every` interval is nonpositive,
the scheduler logs an error and leaves its timer disarmed until a schedule-change
notification. This applies both at startup with
a previously stored schedule and when replacing an armed schedule. No proposal
or persisted rewrite occurs on this path: the stored schedule and existing
checkpoints remain intact. Replacing the schedule re-arms the same worker;
deleting it keeps automatic creation disabled. The scheduler never interprets
the zero time as an immediate deadline.

During an RC rolling upgrade, an old leader can still accept an impossible
schedule or a nonpositive `@every` interval and run the old creation loop. Delete
that schedule before upgrading,
or finish upgrading all potential leaders before relying on the new guard.
No storage migration or checkpoint reconstruction is needed. If the old loop
already filled the live-checkpoint limit, delete unneeded checkpoints explicitly;
upgrading does not remove them or increase the limit.

Scheduled creation returns the committed result to the scheduler without waiting for local materialization. A checkpoint that a replica cannot serve still occupies a live slot. Checkpoints accumulate over time. Old checkpoints are **not** automatically cleaned up — use `ledgerctl query-checkpoint delete` to remove them when no longer needed.

**File**: `internal/infra/state/query_checkpoint_scheduler.go`

### Protobuf Messages

```protobuf
// Raft-replicated log entries
message SetQueryCheckpointScheduleLog {
  string cron = 1;
}
message DeletedQueryCheckpointScheduleLog {}

// gRPC requests (via Apply)
message SetQueryCheckpointScheduleRequest {
  string cron = 1;
}
message DeleteQueryCheckpointScheduleRequest {}

// gRPC query (ClusterService)
rpc GetQueryCheckpointSchedule(GetQueryCheckpointScheduleRequest) returns (GetQueryCheckpointScheduleResponse);
```

## gRPC API

| Method | Service | Description |
|--------|---------|-------------|
| `ListQueryCheckpoints` | ClusterService | List all checkpoints (read, any node) |
| `GetQueryCheckpointInfo` | ClusterService | Get checkpoint details (read, any node) |
| `GetQueryCheckpointSchedule` | ClusterService | Get the current schedule (read, any node) |
| `Apply(SetQueryCheckpointScheduleRequest)` | BucketService | Set the schedule (write, leader-only) |
| `Apply(DeleteQueryCheckpointScheduleRequest)` | BucketService | Delete the schedule (write, leader-only) |
| `Apply(CreateQueryCheckpointRequest)` | BucketService | Create a checkpoint (write, leader-only). Returns the id and max sequence in the `CreatedQueryCheckpointLog`; new execution waits for readiness unless deleted; replay returns the historical result |
| `Apply(DeleteQueryCheckpointRequest)` | BucketService | Delete a checkpoint (write, leader-only) |

ClusterService keeps only the three read RPCs. EN-1954 removed its
`CreateQueryCheckpoint` and `DeleteQueryCheckpoint` mutation RPCs, and with them
its admission dependency, so every audited write reaches Raft through `Apply`.

## CLI Commands

```bash
# Create a checkpoint
ledgerctl query-checkpoint create

# Delete a checkpoint
ledgerctl query-checkpoint delete <id>

# List all checkpoints
ledgerctl query-checkpoint list

# Show checkpoint details
ledgerctl query-checkpoint info <id>

# Set automatic creation schedule
ledgerctl query-checkpoint set-schedule "0 0 * * *"

# Disable automatic creation
ledgerctl query-checkpoint delete-schedule

# Show current schedule
ledgerctl query-checkpoint get-schedule
```

## Storage

In RC.7 these keys belong to the default bucket, whose ID is zero. The first
column lists the zone and sub-prefix bytes within the bucket envelope.

| Bucket-local prefix | Physical key | Value |
|---------------------|--------------|-------|
| `0x06, 0x0A` | `[0x09][bucketID BE8][BucketZoneSettings][SubBucketQueryCheckpoint][checkpointID BE8]` | `QueryCheckpointState` protobuf (`max_sequence`, `created_at`, `applied_index`, plus technical `restored_from_backup` provenance) |
| `0x06, 0x0B` | `[0x09][bucketID BE8][BucketZoneSettings][SubBucketNextQueryCheckpointID]` | `uint64` — next checkpoint ID counter |
| `0x06, 0x0D` | `[0x09][bucketID BE8][BucketZoneSettings][SubBucketQueryCheckpointSchedule]` | Cron expression string (empty = disabled) |

Physical checkpoint data is stored outside Pebble:

```
data/
  query-checkpoints/
    1/
      main/              # Pebble checkpoint of main store
        .ready           # readiness marker, published with the directory
      main.tmp/          # only while materializing, or left by a crash
      readindex/         # Pebble checkpoint of read index
        .ready           # readiness marker, written last by the index builder
      readindex.tmp/     # only while materializing, or left by a crash
    2/
      main/
        .ready
      readindex/
        .ready
```
