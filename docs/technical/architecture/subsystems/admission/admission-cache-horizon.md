# Admission Cache Horizon

**Status:** Implemented
**Scope:** admission-side rejection of proposals whose cache prediction cannot be honored at FSM apply
**Related:** [../fsm/cache-layers.md](../fsm/cache-layers.md), [../fsm/deterministic-fsm.md](../fsm/deterministic-fsm.md)

## What it is

When admission builds a proposal's preload plan, it queries the dual-generation
cache (`AttributeCache.CheckCache(at, key)`) to decide, per key, whether to
emit a coverage-only `AttributeCoverage` (value nil) or a seed
`AttributeCoverage` (value set). The decision compares the predicted
apply-time generation `Gen(at, threshold)` against the FSM's current applied
generation:

| `Gen(at) − currentGen` | `CheckCache` result | Plan emitted |
|---|---|---|
| 0 | `CacheHit` / `CacheMiss` | coverage-only (`value = nil`) / seed (`value` set) |
| 1 | `CacheHit` (Gen0-hit only) / `CacheMiss` | coverage-only / seed |
| **≥ 2** | **`CacheUnreachable`** | **proposal rejected at admission** |

The ≥ 2 case is the "cache horizon exceeded" condition this document is about.

## Why we reject instead of preload

In the ≥ 2 regime, the predicted apply generation is outside both generations
currently represented by the cache. Neither generation can certify a retained
value at that horizon, so the shared resolver refuses the plan. Seeds are
installed during apply, not when admission reads Pebble; the rejection is not
caused by two rotations occurring after admission has already seeded the cache.
See [preload](../fsm/preload.md) for generation-boundary and seed checks.

Returning `CacheUnreachable` and rejecting the proposal at admission keeps
the contract honest: the proposal never enters Raft, no audit trail is owed,
and the client retries against a fresh admission snapshot. By the time the
retry lands, the FSM has caught up and the predicted horizon is within reach.

## Why this is not a domain error

The rejection is **not** a business outcome — the user-submitted operation
might be perfectly valid. It is an *operational* signal that admission's
view is too far behind FSM apply for the system to safely admit any new
proposal whose preload would target keys this stale.

Consequently the error lives in `internal/infra/plan/` as
`plan.ErrCacheHorizonExceeded`, **not** in `internal/domain/`. The gRPC
adapter (`internal/adapter/grpc/server.go`) maps it to `codes.Unavailable`
so existing client-side retry interceptors handle it transparently. No
`AuditFailure` is recorded — the system explicitly declined to take
responsibility for this proposal.

## When can it fire?

The guard compares generation numbers, not a fixed in-flight request count.
With threshold `K`, reaching a generation two ahead can require between `K+1`
and `2K` index positions depending on the current position in its generation.
Configuration/empty entries also consume Raft indexes, so an index gap is not
an exact count of client proposals. The default threshold is 1000.

Recurring `ErrCacheHorizonExceeded` is therefore an *operational* signal:

- The rotation threshold is too low for the workload (raise it).
- FSM apply is falling behind admission (overload — check apply latency,
  disk, GC).
- A transient backlog after a leadership transfer, snapshot restore, or
  bloom rebuild (self-resolves; clients retry).

Use `lifecycle.SendEvent` / metric counters at the rejection site (TODO
follow-up) to make this observable to SREs.

## Implementation

- `internal/infra/cache/cache.go` — `CacheUnreachable` constant, the
  default branch of `CheckCache`.
- `internal/infra/plan/errors.go` — `ErrCacheHorizonExceeded` sentinel.
- `internal/infra/plan/resolve.go` — short-circuit on
  `CacheUnreachable`, return `ErrCacheHorizonExceeded`.
- `internal/adapter/grpc/server.go` — `convertToGRPCError` maps
  `ErrCacheHorizonExceeded` to `codes.Unavailable`.
- `internal/application/admission/admission.go` — already wraps the
  builder error and returns it to the gRPC layer (no new code).

## Tests

- `cache_test.go` / `TestAttributeCache_IsGuaranteedInCache_TwoGenerationsAhead`
  — `CheckCache` returns `CacheUnreachable` for the default case (both with
  and without a stored value).
- `builder_test.go` / `TestBuildPreloads_RejectsCacheHorizonExceeded` —
  end-to-end resolver short-circuits with `ErrCacheHorizonExceeded` when
  the tracker is pinned past the second generation boundary.
