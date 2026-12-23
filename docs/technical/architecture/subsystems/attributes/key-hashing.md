# In-Memory Attribute Storage via 128-bit Identifiers

## Context

In the ledger, accounts are identified by **user-defined addresses**.

Example:

```
users:<uuid>:products:<uuid>:sells:<id>
```

The ledger is generic:

- addresses may take any format
- accounts can have associated assets and metadata
- business-relevant elements are called **attributes**

The ledger runs on a custom **Raft** cluster implementation (based on the etcd library).

The goal is to store a large volume of attributes in RAM with minimal memory footprint.

## Attribute Concept

**Attributes** are a newly introduced concept in the ledger to support generic business logic.

An attribute represents any information associated with an account or address, such as:

- business metadata (category, status, labels...)
- dynamic properties used by rules
- association with assets or external identifiers

Attributes are intentionally **free-form**: their structure and semantics depend on application needs.

They provide a flexible layer to:

- enrich accounts without changing the core model
- support a wide range of use cases
- offer primitives for filtering, rules, and indexing

Given their potential volume, attributes must be stored in RAM in a compact way.

## Problem

Storing raw addresses in memory (`string` / `[]byte`) as map keys is expensive:

- many allocations
- string overhead
- higher GC pressure
- slower comparisons

A more efficient approach is to replace long keys with compact identifiers.

## Solution: 128-bit Identifier

Each address (and its context) is transformed into a compact **128-bit identifier**.

### Go Representation

Go does not provide a native `uint128`, so we use:

```go
type U128 [16]byte
```

This type can be used directly as a map key:

```go
map[U128]...
```

## Hash Function: XXH3

A deterministic 128-bit hash is computed from the canonical representation of the address.

The current `KeyHasher` uses unseeded **XXH3** from the `github.com/zeebo/xxh3` library:

- `xxh3.Hash128(data)` -> 128-bit ID
- `xxh3.Hash(data)` -> 64-bit collision tag

The pipeline:

```
address -> canonical bytes -> XXH3-128 -> U128
```

This is the **hot path** — every `Get`, `Put`, and `Delete` in the attribute cache calls `MakeKey()`.

### Why XXH3 over BLAKE3

| Property | XXH3-128 | BLAKE3 Keyed |
|---|---|---|
| Speed (43-byte input, M1 Pro) | ~13 ns/op | ~205 ns/op |
| Speedup | **16x** | 1x |
| State | Stateless (lock-free) | Stateful (requires mutex) |
| Output | 128-bit native | 256-bit, truncated |

XXH3 is used for compact in-memory addressing, not cryptographic identity.
Canonical keys include client-controlled addresses and metadata keys; validation
does not make those inputs non-adversarial. Hash outputs are deterministic and
publicly computable, so secrecy is not a defense. The implementation uses a
secondary tag to detect distinct keys with the same 128-bit identifier and
fails the operation instead of silently aliasing their state. The two XXH3
outputs are not a cryptographic proof of key identity.

Audit-chain hashing has a separate integrity purpose and retains its own
algorithm and key contract.

## Collision Detection

Even though collisions on 128 bits are extremely unlikely, we add a secondary 64-bit fingerprint.

### Principle

- `key128 = XXH3-128(address)`
- `tag64  = XXH3-64(address)`

We store:

```go
type Entry[T any] struct {
    Tag  uint64
    Data T
}

var attrs map[U128]Entry[T]
```

### Lookup

1. Recompute `key128` and `tag64`
2. Lookup `key128` in the map
3. Verify `tag64`

- absent -> attribute not present
- present + tag matches -> valid attribute
- present + tag mismatch -> collision detected locally

For `KeyStore.Get`, the tag check precedes tombstone handling. A tombstone
with another key's tag is a collision, while a matching tombstone is absent.
`KeyStore.Put` checks the currently visible Gen0 entry, or Gen1 when Gen0 is
empty, before writing. The FSM is the sole writer; admission may read in
parallel. It publishes to Gen0 only when the tags match or the key is absent.
A matching tombstone can be revived; a
different-tag tombstone cannot be claimed by another canonical key. A rejected
write leaves both generations unchanged, so concurrent admission cannot observe
a temporary colliding value between publication and rollback.

### Benefits

- no DB read required
- no need to store original keys
- minimal overhead (+8 bytes per entry)

## Implementation

The `KeyHasher` struct is lock-free:

```go
type KeyHasher struct{}

func (kh *KeyHasher) MakeKey(canonical []byte) (U128, uint64) {
    u := xxh3.Hash128(canonical)
    tag := xxh3.Hash(canonical)
    return NewU128(u.Hi, u.Lo), tag
}
```

No mutex, no Reset/Write/Sum cycle, no pre-allocated buffers — just two stateless function calls.

## Where BLAKE3 Is Still Used

BLAKE3 remains the correct choice for:

- **Log hash chaining** (`internal/domain/processing/hash.go`) — cryptographic integrity of the audit trail
- **Idempotency content hash** (`internal/domain/processing/processor.go`) — conflict detection for same-key-different-content
- **Hash chain verification** (`internal/application/check/checker.go`) — integrity checking

The Numscript parse/VM cache instead uses XXH3-128 through `HashScript` in
`internal/domain/processing/numscript/cache.go`; see
[the scripting cache contract](../scripting/numscript-library.md#execution--script-text-is-the-committed-input).

## Benchmark Results

Run benchmarks with:

```bash
bash scripts/agent-validation-env --ephemeral nix develop --command go test -bench=BenchmarkHashComparison ./internal/infra/attributes/
```
