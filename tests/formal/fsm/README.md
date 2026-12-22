# FSM TLA+ design models

Run from the repository root with `just`:

```sh
just test-formal -run 'TestTLA/Fsm'
```

These are bounded finite-state **design models** (not Go execution). See
[tests/formal/README.md](../README.md) for the full scope and trust boundaries.

## Models

- **[FsmCacheRecovery.tla](./FsmCacheRecovery.tla)**: Two nodes applying the
  same Raft log where pipelined `CommitWrite` proposals capture preloads from
  the leader's `pebbleMain` BEFORE earlier committed writes apply (producing
  genuine stale preloads) and each write computes a read-dependent value
  (`kVal + 1`). Models 2-generation cache rotation (`gen0`/`gen1`), durable
  cache mirroring, crash + `RestoreFromStore`, and checkpoint capture.
  *Modeling assumption:* `CommitRotate` requires `appliedIdx[1] = Len(raftLog)`
  (in production, rotation follows Raft-index thresholds during apply via
  `CheckRotationNeeded` rather than an explicit proposal, and the excluded
  double-rotation-ahead-of-stale-preload case is guarded by `CacheUnreachable`
  in `CheckCache` in [cache.go](../../../internal/infra/cache/cache.go), which
  this model does not verify). Checks
  physical generation equality (`CacheConsistency`), `DeterministicPebble`,
  independent sequential oracle parity (`PebbleMatchesOracle`),
  `CheckpointParity`, and `CacheMatchesPebble`. Negative controls:
  - `FaultSkipMirror=TRUE` omits durable preload mirroring -> violates
    `CacheConsistency` after crash recovery.
  - `FaultIgnoreCache=TRUE` reads `cmd.preloadKey` instead of live cache ->
    violates `PebbleMatchesOracle` under pipelined stale preloads.
- **[FsmAtomicity.tla](./FsmAtomicity.tla)**: Multi-step FSM apply separating
  `committedBal` from in-progress `stagedBal` across atomic 2-order batches,
  continue-on-failure (`skippable`) batches, monotonic HLC, idempotency replays,
  and idempotency conflicts. Checks `NonNegativeBalances`,
  `MonetaryConservation`, `CommittedMatchesOracle` (computed strictly from
  independent oracle state, never sharing execution flags),
  `AuditCountMatchesOracle`, and `IdempotencyNeverOverwritten` (locking
  `oracleIdemPayload` on first keyed commit and enforcing
  `idemLive = (oracleIdemPayload # "none")`). Negative controls:
  - `FaultLeakSkipped=TRUE` leaks a balanced transfer from a skipped order ->
    violates `CommittedMatchesOracle`.
  - `FaultSkipValidOrder=TRUE` drops an admissible order -> violates
    `CommittedMatchesOracle`.
  - `FaultReplayAudits=TRUE` increments `auditSeq` on replay -> violates
    `AuditCountMatchesOracle`.
  - `FaultConflictClearsIdem=TRUE` clears `idemLive` on conflict -> violates
    `IdempotencyNeverOverwritten`.
  - `FaultConflictOverwritesPayload=TRUE` overwrites `idemPayload` while keeping
    `idemLive=TRUE` -> violates `IdempotencyNeverOverwritten`.
