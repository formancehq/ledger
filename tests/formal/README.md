# Formal verification suite (TLA+ / TLC and Gobra)

Run the entire suite from the repository root with `just` (which always enters
the pinned `nix develop .#formal` environment and passes `-race -count=1 -timeout 10m`):

```sh
just test-formal
```

Or pass standard `go test` filters to run a specific proof:

```sh
just test-formal -run TestTLA/FsmCacheRecovery
just test-formal -run TestGobra/Idempotency
```

All tests live in [formal_test.go](./formal_test.go) (`//go:build formal`), run
in parallel behind a shared concurrency cap, and isolate temporary files (and
`java.io.tmpdir` / `logger.log`) inside `t.TempDir()`. TLC negative controls
toggle fault constants in `.cfg`.

## Verification layers (honest scope boundaries)

- **Bounded TLA+ / TLC design models (`tests/formal/**/*.tla`)** —
  exhaustively explore finite-state interleavings across nodes, cache
  generations, pipelined preloads, wall-clock eviction, crashes, rollbacks,
  and atomic commits against independent oracles. These models do not execute
  the Go implementation. Go tests and Antithesis exercise the actual system.

- **[Gobra](./gobra/README.md)** checks the existing [idempotency rules](../../internal/infra/state/idempotency_rules.go)
  for expiry, eviction and saturating TTL addition across the uint64 domain.
  [Lemmas](./gobra/lemmas.gobra) check monotonic expiry and zero TTL. Negative
  controls remove the overflow guard and change the inclusive expiry boundary.
  The proof does not check which clock or cutoff the FSM supplies.

## CI note

The `Tests-Formal` job in `.github/workflows/main.yml` runs
`nix develop .#formal --command just test-formal` alongside the other test
suites. During the pilot it is non-blocking and independent of `Tests`.
Review the job logs for per-case durations and failures before making it required.

## Test matrix

### Bounded TLA+ / TLC design models

| Go Test | Spec File | Verified Properties | Negative Controls |
|---|---|---|---|
| `TestTLA/Idempotency` | [Idempotency.tla](./idempotency/Idempotency.tla) | Independent `wallClock`, `hlc`, and `evictionCutoff`; bridge-only apply; atomic map+disk eviction; crash/restart; preload eviction & freshness guards | `AllowStale`, `FaultUseHLCForPreload` |
| `TestTLA/FsmCacheRecovery` | [FsmCacheRecovery.tla](./fsm/FsmCacheRecovery.tla) | Pipelined stale proposal preloads, read-dependent state transition (`kVal + 1`), sequential oracle parity (`PebbleMatchesOracle`), physical 2-generation cache equality (`gen0` & `gen1`), crash/recovery | `FaultSkipMirror`, `FaultIgnoreCache` |
| `TestTLA/FsmAtomicity` | [FsmAtomicity.tla](./fsm/FsmAtomicity.tla) | Multi-step staged vs committed WriteSet, independent balance/audit/idempotency oracles (`CommittedMatchesOracle`, `AuditCountMatchesOracle`, `IdempotencyNeverOverwritten`) | `FaultLeakSkipped`, `FaultSkipValidOrder`, `FaultReplayAudits`, `FaultConflictClearsIdem`, `FaultConflictOverwritesPayload` |
