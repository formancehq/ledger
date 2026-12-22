# Formal verification suite (TLA+ / TLC + Gobra)

Run the entire suite from the repository root with `just` (which always enters
the pinned `nix develop .#formal` environment and passes `-race -count=1 -timeout 10m`):

```sh
just test-formal
```

Or pass standard `go test` filters to run a specific proof:

```sh
just test-formal -run TestGobra/Idempotency
just test-formal -run TestTLA/FsmCacheRecovery
```

All tests live in [formal_test.go](./formal_test.go) (`//go:build formal`), run
in parallel behind a shared concurrency cap, and isolate temporary files (and
`java.io.tmpdir` / `logger.log`) inside `t.TempDir()`. Every Gobra negative
control parses Go files with `go/parser` (and anchors `.gobra` files on `^func`)
to mutate **only** the target executable function body, asserting annotations
remain byte-identical; TLC negative controls toggle fault constants in `.cfg`.

## Verification layers (honest scope boundaries)

1. **Direct Gobra (`--overflow`) proofs on production Go files (`internal/`)** —
   every exported function in these files has a direct production caller. Gobra
   proves its contract across the full `uint64` domain with zero intermediate
   overflow.
   *What is NOT proven by this layer:* call-site preconditions outside the `-i`
   files (including callers that pass constant guard booleans after earlier
   short-circuits such as `ShouldFreezeIdempotencyFailure`), protobuf aliasing (Invariant #10),
   Pebble persistence, and Raft consensus.
2. **Bounded TLA+ / TLC design models (`tests/formal/**/*.tla`)** —
   exhaustively explore finite-state interleavings across nodes, cache
   generations, pipelined preloads, wall-clock eviction, crashes, rollbacks,
   and double checkpoints against independent mathematical oracles. They do not
   execute Go code; Go tests and Antithesis bridge the gap to production.

## CI note

The `Tests-Formal` job in `.github/workflows/main.yml` runs
`nix develop .#formal --command just test-formal` alongside the other test
suites and is required by the `Tests` aggregator job.

## Test matrix

### Direct Gobra proofs on production Go code (+ companion relational lemmas)

| Go Test | Production File (direct callers) | Companion Lemma File | Verified Properties | Negative Controls (AST-scoped) |
|---|---|---|---|---|
| `TestGobra/Idempotency` | [idempotency_rules.go](../../internal/infra/state/idempotency_rules.go) | [lemmas.gobra](./gobra/lemmas.gobra) | Expiry/eviction frontier, overflow-free `MaxUint64` saturation, preload candidate & freshness gate, exhaustive replay/conflict classification, conflict non-overwrite (lemma) | `missing_overflow_guard`, `stale_preload_overwrite`, `off_by_one_expiry`, `conflict_overwrites_idempotency` |
| `TestGobra/FSMSequences` | [sequence_rules.go](../../internal/domain/seqcheck/sequence_rules.go) | [sequence_lemmas.gobra](./gobra/fsm/sequence_lemmas.gobra) | Non-wrapping `uint64`/`uint32` sequence allocators | `sequence_wraparound` |
| `TestGobra/Revert` | [revert_rules.go](../../internal/domain/processing/revert_rules.go) | [revert_lemmas.gobra](./gobra/invariants/revert_lemmas.gobra) | Existence & double-revert guards, RC.7 reverse-order index bijection | `double_revert_permitted` |
| `TestGobra/DeterministicMin` | [deterministic_min_rules.go](../../internal/domain/processing/deterministic_min_rules.go) | [deterministic_min_lemmas.gobra](./gobra/invariants/deterministic_min_lemmas.gobra) | Lexicographic minimum predicate + permutation-invariant offender selection (lemma) | `nondeterministic_error_selection` |

### Bounded TLA+ / TLC design models

| Go Test | Spec File | Verified Properties | Negative Controls |
|---|---|---|---|
| `TestTLA/Idempotency` | [Idempotency.tla](./idempotency/Idempotency.tla) | Independent `wallClock`, `hlc`, and `evictionCutoff`; bridge-only apply; atomic map+disk eviction; crash/restart; preload eviction & freshness guards | `AllowStale`, `FaultUseHLCForPreload` |
| `TestTLA/FsmCacheRecovery` | [FsmCacheRecovery.tla](./fsm/FsmCacheRecovery.tla) | Pipelined stale proposal preloads, read-dependent state transition (`kVal + 1`), sequential oracle parity (`PebbleMatchesOracle`), physical 2-generation cache equality (`gen0` & `gen1`), crash/recovery | `FaultSkipMirror`, `FaultIgnoreCache` |
| `TestTLA/FsmAtomicity` | [FsmAtomicity.tla](./fsm/FsmAtomicity.tla) | Multi-step staged vs committed WriteSet, independent balance/audit/idempotency oracles (`CommittedMatchesOracle`, `AuditCountMatchesOracle`, `IdempotencyNeverOverwritten`) | `FaultLeakSkipped`, `FaultSkipValidOrder`, `FaultReplayAudits`, `FaultConflictClearsIdem`, `FaultConflictOverwritesPayload` |
| `TestTLA/RevertLifecycle` | [RevertLifecycle.tla](./invariants/RevertLifecycle.tla) | 2-posting chain revert executed with identical balance check in RC.7 reverse vs forward order; 2-step staged `stagedReverted` overlay for intra-batch double-revert rejection | `FaultAllowDoubleRevert`, `FaultIgnoreStagedReverted`, `FaultForwardRevert` |
| `TestTLA/BackupCheckpointParity` | [BackupCheckpointParity.tla](./invariants/BackupCheckpointParity.tla) | Memtable vs flushed SST separation, double-checkpoint restore parity against independent committed history oracle | `FaultSkipFlush` |
