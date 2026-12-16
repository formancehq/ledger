# Sentinel Mode

Sentinel mode enables **runtime volume consistency assertions** that verify the correctness of the ledger's volume tracking at every Raft apply. Two checks run during proposal preparation and two run after the batch commits, detecting bugs, cache/storage divergence, and accounting invariant violations as early as possible.

This mode is designed for **testing environments** (e.g., Antithesis chaos testing) and **staging deployments** where catching bugs early is more important than raw throughput. It adds overhead to every write operation.

## Quick Start

```bash
# Enable sentinel mode at startup
ledger-server run --sentinel-mode [other flags...]
```

Environment variable: `SENTINEL_MODE=true`

## Checks Performed

Sentinel mode runs two checks during proposal preparation and two after the batch commits:

### 1. Volume Update Monotonicity

Verifies that volumes **never decrease** (input and output can only grow). A shrinking volume indicates a stale base value was used during processing.

- **Where**: `WriteSet.Merge()`, before Pebble commit
- **Catches**: Stale preloads, cache eviction bugs, concurrent processing errors

### 2. Delta / Posting Cross-Check

After merge, computes the expected volume deltas from the postings in the committed logs and compares them to the actual volume deltas produced by the processing pipeline. The comparison runs in both directions: every expected delta must be present and equal, and every nonzero actual delta must be explained by a posting, so an extra debit/credit pair fails even though it balances. An unchanged touched key carries no delta and is legitimate.

When a check fails it names one offender — the lowest-sorting `(ledger, account, asset, color)` among those found, chosen so that the same divergent input produces the same message on every replica and every replay — and reports how many keys offended in total.

- **Where**: `applyProposal()`, after `Merge()`
- **Catches**: Wrong amount applied, wrong account credited/debited, missed posting, unrelated balanced pair

### 3. Post-Commit Volume Verification

After the Pebble batch commits, `CommitPreparedBatch()` reads a snapshot pinned
to that commit and compares the surviving volume rows with values captured by
`Merge()`. Repeated updates use the last value for each canonical key. Ephemeral
cell purges invalidate that key's earlier updates. Account closure invalidates
all earlier and same-proposal volume updates for the address; re-funding in a
later proposal remains checked with its new totals. A successful ledger deletion
invalidates every update for that ledger at or before the deletion, including
updates in the same proposal. A later update would still be checked: recreating
a deleted ledger name is rejected. Other ledgers remain checked, and unexpected
missing rows or different values still fail.

The ledger-deletion and account-closure lists are captured from the successful
`WriteSet`, with independent slice ownership before the next proposal resets it. Rejected deletion orders do
not invalidate expectations. Same-name ledger recreation remains rejected by
the ledger tombstone contract.

### 4. Aggregated Volume Balance

On the same post-commit snapshot, every touched surviving ledger's aggregate
volumes must satisfy the **double-entry invariant**: total inputs equal total
outputs for each asset. A successfully deleted ledger must have no volume rows,
even when its deletion is the only order in the batch. This also detects an
incomplete cascade that leaves balanced rows behind.

Both post-commit checks run for live apply, follower catch-up, and WAL replay.
Preparation has already mutated the in-memory FSM and staged its writes; the
Pebble commit happens before verification. A failed check therefore returns an
error after those writes are durable; it does not roll back the committed batch.

## Antithesis Integration

The post-commit checks report missing or changed volumes, aggregate imbalances,
and residual volumes after ledger deletion through the Antithesis SDK's
`assert.Unreachable()`. They also return errors, so these failures remain fatal
to apply or replay. Pebble read errors return errors without asserting that
data is missing or corrupt.

## Raft coverage boundary

The mode checks each node's local accounting and durable write results. It
does not compare replicas and cannot by itself detect two internally
consistent nodes applying different histories. The Antithesis configurations
already enable it; `nonempty sentinel verification completed` records an
executed, nonempty post-commit check, rather than merely the enabled flag.

The complementary workload checks preserve exact acknowledged witness
transactions through operational changes and compare all current replicas'
account/audit state at a qualified common durable horizon. See the
[Antithesis evidence contract](../../tests/antithesis/README.md#raft-and-sentinel-evidence).
The `SENTINEL restore snapshot` log reports diagnostic cache counts; it is not
an inter-replica correctness assertion.

`TestSentinelRaftApplyLifecycle` exercises live apply, startup WAL replay and
spool replay with real local storage. Bootstrap runs with sentinels disabled;
the reopened target path must emit a completed nonempty sentinel at its first
business commit. Final durable index and volume checks independently verify
the remaining replay batches, so setup writes cannot satisfy the evidence.
`TestSentinelRaftPipelinedCommitBoundary` captures expectations before a later
batch is prepared, and verifies both correct commits and balanced but incorrect
durable writes. A failed post-commit check leaves its writes durable and does
not publish successful completion. These fixtures do not simulate distributed
elections or prove a remote Antithesis campaign passed.

## Performance Impact

Sentinel mode adds measurable overhead:

- **Monotonicity check**: O(n) over volume updates — negligible
- **Delta/posting cross-check**: O(n) over volume updates + log postings — negligible
- **Post-commit verification**: One Pebble read per volume update — moderate
- **Aggregated volume balance/deletion check**: Full Pebble scan per touched or deleted ledger — **significant for large ledgers**

**Recommendation**: Enable in testing/staging. Disable in production unless actively investigating a suspected volume corruption issue.

## Key Files

| File | Role |
|------|------|
| `internal/infra/state/sentinel.go` | All four verification functions and helper utilities |
| `internal/infra/state/machine.go` | Guard conditions (`sentinelMode`) at apply and post-commit |
| `internal/infra/state/write_set.go` | Guard condition for monotonicity check at merge time |
| `internal/bootstrap/config.go` | `SentinelMode` configuration field |
| `cmd/server/server.go` | `--sentinel-mode` flag definition |
