# Formal verification suite (TLA+ / TLC + Gobra)

Run the entire suite from the repository root with `just` (which always enters
the pinned `nix develop .#formal` environment and passes `-count=1 -timeout 10m`):

```sh
just test-formal
```

Or pass standard `go test` filters to run a specific proof:

```sh
just test-formal -run TestTLA/FsmCacheRecovery
```

All tests live in [formal_test.go](./formal_test.go) (`//go:build formal`), run
in parallel behind a shared concurrency cap, and isolate temporary files (and
`java.io.tmpdir` / `logger.log`) inside `t.TempDir()`. TLC negative controls
toggle fault constants in `.cfg`.

## Verification layers (honest scope boundaries)

- **Bounded TLA+ / TLC design models (`tests/formal/**/*.tla`)** —
  exhaustively explore finite-state interleavings across nodes, cache
  generations, pipelined preloads, wall-clock eviction, crashes, rollbacks,
  and double checkpoints against independent mathematical oracles. They do not
  execute Go code; Go tests and Antithesis bridge the gap to production.
- **Gobra (`--overflow`) toolchain** — pinned in `flake.nix` (`devShells.formal`,
  with `z3` and `jre_headless`) for direct production Go proofs and composition
  models added in follow-up PRs.

## CI note

`.github/workflows/formal.yml` runs `nix develop .#formal --command go test -tags formal -count=1 -timeout 10m -v ./tests/formal/...`
on `merge_group`, `workflow_dispatch`, and `pull_request` events matching the
formal/domain/state paths (do not mark the path-filtered PR job as a required
branch-protection check without a gate job).

## Test matrix

### Bounded TLA+ / TLC design models

| Go Test | Spec File | Verified Properties | Negative Controls |
|---|---|---|---|
| `TestTLA/Idempotency` | [Idempotency.tla](./idempotency/Idempotency.tla) | Independent `wallClock`, `hlc`, and `evictionCutoff`; bridge-only apply; atomic map+disk eviction; crash/restart; preload eviction & freshness guards | `AllowStale`, `FaultUseHLCForPreload` |
| `TestTLA/FsmCacheRecovery` | [FsmCacheRecovery.tla](./fsm/FsmCacheRecovery.tla) | Pipelined stale proposal preloads, read-dependent state transition (`kVal + 1`), sequential oracle parity (`PebbleMatchesOracle`), physical 2-generation cache equality (`gen0` & `gen1`), crash/recovery | `FaultSkipMirror`, `FaultIgnoreCache` |
| `TestTLA/FsmAtomicity` | [FsmAtomicity.tla](./fsm/FsmAtomicity.tla) | Multi-step staged vs committed WriteSet, independent balance/audit/idempotency oracles (`CommittedMatchesOracle`, `AuditCountMatchesOracle`, `IdempotencyNeverOverwritten`) | `FaultLeakSkipped`, `FaultSkipValidOrder`, `FaultReplayAudits`, `FaultConflictClearsIdem`, `FaultConflictOverwritesPayload` |
| `TestTLA/RevertLifecycle` | [RevertLifecycle.tla](./invariants/RevertLifecycle.tla) | 2-posting chain revert executed with identical balance check in RC.7 reverse vs forward order; 2-step staged `stagedReverted` overlay for intra-batch double-revert rejection | `FaultAllowDoubleRevert`, `FaultIgnoreStagedReverted`, `FaultForwardRevert` |
| `TestTLA/BackupCheckpointParity` | [BackupCheckpointParity.tla](./invariants/BackupCheckpointParity.tla) | Memtable vs flushed SST separation, double-checkpoint restore parity against independent committed history oracle | `FaultSkipFlush` |
