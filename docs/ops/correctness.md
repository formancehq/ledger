# Verify Ledger integrity

Ledger combines checks during Raft apply with an on-demand store checker.
These checks answer different questions: apply-time checks detect accounting
inconsistencies as entries execute; the store checker compares persisted
history and projections at a fixed point in time.

<a id="store-integrity-check"></a>

## Enable the experimental store checker

The store checker is experimental in RC.7 and disabled by default. To run a
check, restart the target server with `--experimental-store-check` or
`EXPERIMENTAL_STORE_CHECK=true`. Each node logs its effective setting at normal
startup as `Experimental store checker configuration` with an `enabled` field.

For an Operator-managed Cluster, add `storeCheck` to `spec.experimental`
and wait for the Pods to roll out.

```yaml
spec:
  experimental:
    - storeCheck
```

If a development manifest already sets `EXPERIMENTAL_STORE_CHECK` in
`spec.extraEnv`, remove that entry in the same edit. The Operator reserves
the variable for the experimental feature list. Remove `storeCheck` from the
list to disable the checker on the next rollout.

Target the enabled node directly when only some nodes have opted in. With
authorization enabled, the RPC requires `ledger:ReadOps` through the
`OPS_READ` policy. A disabled node returns gRPC `FailedPrecondition` before
opening a snapshot or replay store. After the check, remove the opt-in and
restart the server or wait for the Operator rollout.

## Run a store check

`ledgerctl store check` connects to a running server over gRPC. It is not an
offline database tool and does not repair data.

```bash
# Human-readable progress and findings
ledgerctl store check

# Structured result for automation
ledgerctl store check --json

# Allow more time for a large store
ledgerctl store check --timeout 30m --json
```

Use the connection, authentication, and signing settings required by your
cluster. See the [CLI guide](cli.md) and `ledgerctl store check --help` for
connection and output flags.

The checker pins a snapshot of the primary store, verifies the audit chain,
replays business history, compares persisted projections, and checks account
incarnations when applicable. Writes committed after that snapshot are outside
that run. Findings stream from `BucketService.CheckStore`; progress reports
count logs, not the work remaining in every verification phase.

In JSON or YAML output, inspect `valid`, `errorCount`, and `errors`. Structured
output currently returns successfully after encoding even when findings exist;
automation must check `valid`, rather than treating a zero process exit status
as proof of integrity. Human-readable output returns an error when findings
exist. Transport, timeout, or execution failures also prevent a completed check.

A large check may consume substantial memory and time. After restoring a backup,
run the checker after normal startup and before opening client traffic. Backup
creation, restore finalization, and offline bootstrap do not run it automatically.
A failed check does not undo a restore.

## What the checker verifies

The primary-store checks cover the audit chain, log identity and continuity,
and business projections such as account volumes and metadata, transaction
state, ledger policy, signing state, indexes, allocation boundaries, Numscript
library state, and query-checkpoint controls. The precise passes, error types,
and incomplete-history rules belong to the
[checker contract](../technical/architecture/subsystems/checker/checker.md).

A successful check has limits:

- It checks one primary-store snapshot, not agreement between replicas.
- Secondary read indexes and usage stores are outside its scope.
- Some primary-store projections have documented integrity gaps or operational
  exemptions. See the [checker scope](../technical/architecture/subsystems/checker/README.md).
- A broken or incomplete audit chain can prevent dependent comparisons. Read
  every finding; the absence of a particular mismatch does not establish that
  its comparison completed.

Preserve the findings and relevant backup before investigating. Do not edit the
live database to make an error disappear.

## Audit hash chaining

Audit entries bind proposals and their outcomes into a hash chain. The default
BLAKE3 algorithm uses a persisted audit key that travels with restored history.
XXH3 is a non-cryptographic alternative and does not provide the same tamper
resistance. Hash chaining is not an external attestation against an attacker
who can replace both stored history and its local trust material. See the
[audit-chain contract](../technical/architecture/subsystems/checker/audit-chain.md)
for the exact hash inputs and trust boundary.

## Apply-time accounting checks

`WriteSet.Merge()` checks that input and output volume deltas balance before
committing the prepared batch. A failure stops apply rather than accepting an
unbalanced update. [Sentinel mode](sentinel-mode.md) adds monotonicity,
posting/delta, post-commit volume, and aggregate-balance assertions. Its
post-commit failures occur after writes are durable and do not roll them back.

These checks complement the store checker; they do not replace backup recovery
exercises or replica-consistency monitoring.

## Timestamp ordering

The FSM advances a hybrid logical clock for processed proposals using the
larger of the proposal date and the previous timestamp plus one microsecond.
Logs produced within a single proposal share its effective date; distinct logs
are therefore not guaranteed to have strictly increasing timestamps. The FSM
persists its timestamp alongside apply progress and restores it during recovery.

Peer clock-skew health checks complement this ordering by detecting unhealthy
physical-clock drift. See the [HLC contract](../technical/architecture/subsystems/consensus/hybrid-logical-clock.md)
for persistence, configuration, and health-check behavior.
