# Idempotency model check

Run from the repository root with `just`:

```sh
just test-formal -run TestTLA/Idempotency
```

The Go test in [formal_test.go](../formal_test.go) runs TLC three times in
isolated `t.TempDir()` workspaces:

1. **Positive**: satisfies `CorrectDecision`, `CurrentOutcome`, and
   `EvictedNeverResurrected`.
2. **`AllowStale=TRUE`**: drops `pending.createdAt >= bridge.createdAt` and
   must violate `CorrectDecision`.
3. **`FaultUseHLCForPreload=TRUE`**: checks `hlc` instead of `evictionCutoff`
   in `FinishPreload`; because wall-clock eviction advances `evictionCutoff`
   without advancing `hlc`, a stale preload resurrects an evicted outcome and
   must violate `EvictedNeverResurrected`.

## Scope

This is a bounded finite-state **design model** following the
[idempotency contract](../../../docs/technical/architecture/subsystems/admission/idempotency.md)
for one key, two payloads, success or definitive failure, separate `wallClock`,
`hlc`, and `evictionCutoff`, atomic `bridge` + `disk` eviction, and
`CrashRestart` rebuilding `bridge` from `disk` without a wall-clock filter.
Apply reads only `bridge` (never falls back to `disk`).

It models a single monotonic global wall clock (cross-leader wall-clock skew is
outside this finite model) and does not execute Go or verify Raft, partial
bounded-batch eviction, balance changes, or audit writes. See the
[Go regression tests](../../../internal/infra/state/idempotency_apply_test.go)
and [idempotency_rules.go](../../../internal/infra/state/idempotency_rules.go)
for implementation coverage.
