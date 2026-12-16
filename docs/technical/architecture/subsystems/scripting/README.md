# Scripting

Numscript is the DSL used to express financial transactions as deterministic postings. Admission resolves a Numscript program against preloaded state, declares what it reads and writes, and compiles it to validate and predict effects. The committed order carries the script text or library reference with business variables. Each FSM replica compiles and executes the resolved script with its local VM to produce postings. A versioned per-ledger library lets clients reuse named programs across requests.

Balance reads and postings preserve the `(account, asset, color)` bucket; the
empty color is a separate uncolored bucket. Scope-qualified balance or account
metadata reads are rejected because Ledger does not model Numscript scopes. See
[`store.go`](../../../../../internal/domain/processing/numscript/store.go) and
[color of money](../../data-model/color-of-money.md).

## Runtime and metadata boundaries

Numscript runs in-process through the pinned Go library. Compiled programs and
warm VM instances are local cache entries, not a portable WASM artifact or a
serialized program committed in place of business intent. The committed script
text or submitted library selector remains the basis for audit and replay; see
[Numscript library execution](numscript-library.md#execution--script-text-is-the-committed-input).

The numeric boundary is different from Ledger's persisted volume representation.
Numscript consumes signed `*big.Int` balances and produces `*big.Int` posting
amounts. Ledger computes those balances from unsigned input/output volumes and
checks posting amounts and volume additions for uint256 overflow. Replacing
that boundary with an unsigned balance would lose overdraft semantics.

Metadata crosses the current scripting boundary as strings. `meta()` receives
the stored value's string representation and a separate presence bit; a present
empty string is not an absent key. Script-produced account and transaction
metadata is wrapped in `MetadataValue.string_value`. A declaration such as
`int64` affects index coercion and query matching, not that stored string.
For example, a script-written `"42"` remains a string in an entity read even
when an integer metadata index serves it as 42. Caller-supplied typed metadata
retains its protobuf variant. See [typed metadata](../read-path/typed-metadata.md).
Native typed script metadata requires an upstream library contract change;
it cannot be obtained by treating today's rendered strings as typed values.

Sources: `internal/domain/processing/numscript/store.go`,
`internal/domain/processing/processor_transaction_numscript.go`, and
`internal/application/admission/numscript_source.go`.

## Reusing admission and apply logic

Admission predicts dependencies and predecessor effects; the FSM remains the
business authority. The shared `numscript.Store` adapter has two value sources:
an admission snapshot and a coverage-gated FSM scope. Sharing the adapter does
not give apply a Pebble reader or permission to inspect the parent cache.

When reducing duplication, prefer pure calculations over values already fetched
through each caller's own reader. A universal simulator with a general reader
and streaming write sink would also need to preserve error precedence,
per-order rollback, typed metadata, audit identity, and coverage. Sharing its
body alone proves none of those properties. A net balance delta used by
admission also cannot replace posting-shaped FSM writes: input and output
volume changes and source balance checks must remain distinguishable.

A failed or skipped predecessor must not leave partial predicted effects for a
later order. Stage effects until an order succeeds or roll them back; preserve
caller metadata precedence and deletion tombstones. Keep accepted order bytes
and submitted library selectors unchanged. Any reuse needs differential evidence
for successful and failed batches, read coverage, effects, and audit identity,
plus separate admission/apply measurements before claiming a performance gain.
See [dependency resolution](../../../contributing/numscript.md#volume-preloading-dependency-resolution)
and [the coverage gate](../fsm/coverage-gate.md).

## Documents

| Document | Description |
|----------|-------------|
| [numscript-library.md](numscript-library.md) | Per-ledger repository for reusable numscript programs with semantic versioning. |

## Related

- [Admission](../admission/) — the consumer that executes numscript during request processing.
- [API](../api/) — the surface through which programs are published / referenced.
