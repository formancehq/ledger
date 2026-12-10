# Audit secondary field selection

## Requirement and scope

Operators need to omit individual audit secondary indexes while retaining the
primary audit and its sequence reads. Previously the worker maintained a fixed
set, with only a global kill switch. Selection is a server setting for the
whole audit log, following the existing node-local worker configuration. It is
not a per-ledger index definition or a new audited order. Configure the same
selection on serving replicas for consistent availability across routing.

All eight secondary fields remain enabled by default: `outcome`, `ledger`,
`caller_subject`, `order_type`, `timestamp`, `proposal_id`, `log_seq`, and
`idempotency_key`. `ledger run --disable-audit-index-fields=timestamp,idempotency_key`
omits just those fields. Repeated flag values accumulate; duplicates are harmless.
Use comma-separated names on a single line per flag occurrence. Unknown names,
empty names, embedded newlines, and `seq` are rejected before startup. Sequence is
an authoritative primary-store ordering, not a configurable secondary index.
The existing `--disable-audit-index` still stops the entire worker and takes
precedence over the field selection.

## Query contract

The complete filter is validated before availability checks. Any referenced
disabled field causes `AUDIT_DISABLED` (gRPC `FailedPrecondition`, HTTP 400),
including inside AND/OR branches that could otherwise return an empty set.
No predicate scan fallback or partial results establish absence. Rebuilding
returns the existing `INDEX_BUILDING` availability error (gRPC `Unavailable`,
HTTP 503). Enabled-field queries still align to the fixed main-store Raft
horizon, then read candidates and the selection from the same peer snapshot.
An omitted field does not prevent queries using only other enabled fields once
the worker has completed catch-up.

Unfiltered and sequence-only conjunctions keep reading the primary audit without
waiting for this worker. Primary audit entries/items, hash verification,
idempotency admission, Raft apply and supported backup data are unaffected.
A frozen query checkpoint retains the field selection it captured; changing
live flags cannot make an omitted checkpoint field readable.

## Restart, upgrade, and recovery

Selection is rebuildable peer state under `[0xFE][0x0B]` (one disabled-field
bitmask, bit `field-1`). A missing marker means all fields enabled, including a fresh peer store before
its first fold. This is not a promise of compatibility with an earlier RC.
The marker is outside the primary-store checker, Raft and main-store backups.

The worker starts with conservative readiness. If the stored selection differs
from configuration, it marks rebuilding, then atomically deletes secondary
rows and writes the new selection, native cursor zero and Raft certificate zero.
It replays primary audit history in existing bounded batches and publishes
readiness only after reaching its captured main horizon. A failed reset leaves
the old committed batch; a failure after reset leaves the new selection and a
resumable cursor. A restart resumes replay rather than serving an old high
certificate over missing rows. Reenabling a field therefore includes history
written while it was disabled. This first implementation rebuilds all selected
fields on a selection change; they share a cursor and certificate. All dependent
filtered reads are temporarily unavailable during that rebuild. Work is linear
in retained audit entries/items, with the existing batch size and cancellation
checks between batches; there is no proposal, WAL or primary-store amplification.

### Release boundary and recovery

The next RC is a binary compatibility break. Deploy it by recreating clusters
on fresh volumes; do not migrate or reopen an earlier RC's volumes, restore an
earlier RC backup, or roll back an upgraded volume to an older binary under
this procedure. No automatic startup deletion implements this cutover. Use the
release's explicit fresh-storage procedure in the [upgrade guide](../../../../ops/upgrades.md#one-time-compatibility-break-in-rc7).

Within the new release, primary checkpoints retain the audit and creation
evidence. Fresh peer stores rebuild the destination selection from that history.
Main backups exclude peer indexes; physical query checkpoints capture their own
selection marker. Restart/configuration changes still require complete replay
before readiness. Losing an unflushed peer rebuild repeats work after restart;
the persisted selection is rechecked before an old cursor can be reused.

Offline `store rebuild-audit-index --disable-audit-index-fields=...` accepts the
same names; match the server selection to avoid another rebuild on startup.
Its default rebuilds all fields. The command flushes the rebuilt peer store
before announcing success, so reconstructed rows, selection and cursors survive
close/reopen. A flush failure is an error, never a successful offline repair.

## Operator ownership recovery

Both singleton index creations and initial ledger-create batches are recovered
using the existing `idempotency_key` secondary index. The CLI combines the
singleton `ledger-operator/index/<CR UID>/` prefix with the initial creation
`operator-ledger-create:<CR UID>:` prefix. The latter requires a complete,
successful batch beginning with `CreateLedger` and containing only supported
same-ledger `CreateIndex` orders afterward. Fresh contiguous log sequences and
the timestamp of each current registry row must match the creation evidence.
The initial schema is embedded in the `CreateLedger` order; it adds no separate
schema orders to this batch.

Disabling `timestamp` does not prevent ownership recovery. Disabling
`idempotency_key`, global disablement, rebuilding, malformed evidence or a failed
read produces `IndexesSynced=False`, reason `OwnershipUnavailable`, with the
lookup failure and deferred-drop explanation in the condition message. The
operator retries without trusting old Kubernetes status or executing dependent
drops. There is no unfiltered audit fallback and no compatibility fallback to a
CLI lacking the initial-batch flag: an older CLI also leaves evidence unavailable.

### Ownership lookup cost

Each audit page rematerializes and sorts all candidates under both ownership
prefixes before applying the sequence cursor. For N matching entries and page
size P (the CLI uses 1000), a full traversal visits approximately
`N * ceil(N/P)` candidate rows, with additional sorting per page. Candidate
memory is O(N) per RPC. Unrelated prefixes are not scanned, but pagination does
not bound the work to P. The command timeout limits client waiting; the current
server-side prefix scan does not receive cancellation and may finish after the
client has timed out. Body fetches add work for successful candidates under the two prefixes.

`BenchmarkAuditOwnershipPages` measures the real compiler, peer scans and
primary page materialization at 1000 and 10000 candidates split across the two
prefixes. It excludes RPC overhead and individual `GetAuditEntry` body fetches;
its runtime is a lower bound for an operator reconciliation, not a capacity or
latency guarantee. At large retry/generation counts, lookup can exceed the
command timeout and defer drops. A cursor-bounded or creation-date lookup is a
separate read-path change. See [operator ownership](operator-ownership.md).

A local warm-cache sample on Apple M5 Pro, darwin/arm64, with the pinned Nix
Go 1.27.4 toolchain (`go test ./internal/query -run '^$' -bench
'^BenchmarkAuditOwnershipPages$' -benchtime=3x -count=1`) measured about 0.89 ms
and 1.15 MB allocated for a complete 1000-candidate traversal, versus 14.12 ms
and 23.11 MB at 10000 candidates. These three-iteration samples demonstrate the
fixture's cost, not a production timeout budget. Larger histories, RPC/body
fetches, disk misses and concurrent load require separate capacity measurements.
