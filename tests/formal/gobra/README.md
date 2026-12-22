# Gobra Go proofs & composition models

Run from the repository root with `just`:

```sh
just test-formal -run TestGobra
```

See [tests/formal/README.md](../README.md) for the full scope and trust
boundaries of direct Gobra proofs on production Go files
(`internal/infra/state/idempotency_rules.go`,
`internal/domain/seqcheck/sequence_rules.go`,
`internal/domain/processing/revert_rules.go`,
`internal/domain/processing/deterministic_min_rules.go`), where every exported
function has a direct production caller.

## `uint64` soundness note

Gobra encodes Go `uint64` values as mathematical Viper integers without modular
wraparound and without automatically assuming `0 <= x <= 2^64 - 1` on function
parameters. Two safeguards keep the proofs sound with respect to Go's runtime:

1. Arithmetic is written without relying on unsigned wraparound, and Gobra runs
   with `--overflow` so no intermediate expression can wrap around.
2. Explicit `[0, maxUint64]` preconditions express the range statically
   guaranteed by Go's `uint64` type, and bidirectional compile-time assertions
   in Go tests verify exact equality with `math.MaxUint64` / `math.MaxUint32`.

## Negative controls

Every negative control in [formal_test.go](../formal_test.go) parses Go files
with `go/parser` and mutates strictly inside the target function's executable
body (asserting annotations remain byte-identical and matches are unique).

## Scope and boundaries

Gobra verifies only the files passed via `-i`; call-site preconditions outside
those files, protobuf aliasing (Invariant #10), Pebble persistence, and Raft
replication remain covered by Go tests, TLA+ models, and Antithesis.
