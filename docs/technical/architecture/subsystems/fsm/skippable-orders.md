# Skippable orders (continue-on-failure batches)

By default a `LedgerApplyRequest` batch is atomic: if any order trips a business
error the whole proposal fails. Skippable orders let a caller opt an individual
order out of that all-or-nothing rule for a **whitelisted** set of idempotency-
style failures — the tripping order is dropped and the batch continues with
`Outcome=Success`, recording a `common.OrderSkippedLog` in its place. See
EN-1356.

## Opt-in surface

- **gRPC**: `LedgerApplyRequest.skippable_reasons` (`repeated common.ErrorReason`).
- **HTTP bulk**: per-entry `skippableReasons`; a skipped entry returns an
  `OrderSkippedResponse` (`skipped: true`, `reason`, `code`, and reason-specific `facts`).
- The unitary `POST` transaction endpoint intentionally does **not** expose it.

The set of reasons an action may skip is a **per-action whitelist declared
inline on the proto** via the `(allowed_skippable_reasons)` field option on each
`LedgerAction.data` oneof case (`misc/proto/bucket.proto`). A custom protoc
plugin (`tools/protoc-gen-skippable`) generates `SkippableReasonsForLedgerAction`
from those annotations, so the policy is co-located with the wire declaration and
cannot drift. Current whitelist:

| Action | Skippable reason |
|--------|------------------|
| `create_transaction` | `TRANSACTION_REFERENCE_CONFLICT` |
| `execute_numscript` | `TRANSACTION_REFERENCE_CONFLICT` |
| `revert_transaction` | `TRANSACTION_ALREADY_REVERTED` |
| `delete_metadata` | `METADATA_NOT_FOUND` |
| `add_account_type` | `ACCOUNT_TYPE_ALREADY_EXISTS` |
| `remove_account_type` | `ACCOUNT_TYPE_NOT_FOUND` |

**Admission** rejects `UNSPECIFIED` / out-of-whitelist reasons, and a non-empty
`skippable_reasons` on an action with no annotation, up front
(`ErrInvalidSkippableReason` → 4xx). Empty (default) preserves fail-fast.

For `execute_numscript`, a reference and this opt-in let a connector replay a
script that created a transaction after losing the Apply response. The first
execution creates the referenced transaction; the replay records an
`OrderSkipped` with the original transaction ID and lets subsequent orders in
the same atomic batch (such as a cursor update) commit. The reference check is
the processor's dry prologue, before script execution or state writes, so a
replay does not depend on current balances or script inputs. A metadata-only
script with a new reference still fails with `METADATA_ONLY_REFERENCE` and
creates no transaction. If the reference already exists, the conflict takes
precedence. A skipped conflict identifies an existing reference, not equality
of the original and replayed business payload.
Admission predicts this conflict before resolving a skipped script, so changed
inputs cannot abort the replay or contribute phantom effects to later orders.
The checker derives the reference from the audited execution order and removes
the speculative transaction slot and metadata writes when replay confirms an
`OrderSkipped` log.

## FSM mechanism: commit-or-discard overlay

For each order that opts in, `ProcessOrders` runs it against an
`orderOverlayScope` (`internal/domain/processing/overlay_scope.go`) wrapped in a
`skipSafeScope` (`skip_safe_scope.go`):

- **`orderOverlayScope`** buffers every mutation of the kinds a skip-tolerant
  order can touch (ledgers, boundaries, volumes, account/ledger metadata,
  transaction references/states, prepared queries, indexes) in a per-kind
  `stagedAccessor`; counter increments are buffered as deltas; `Reverted` stays a
  discrete staged map. The order sees its own writes (read-your-writes) while the
  parent `Scope` sees nothing yet.
  - On **success**: `Commit()` flushes the staged writes to the parent.
  - On a **whitelisted failure**: the overlay is dropped **without** `Commit()`,
    so the parent never observes any of the order's writes — the rollback is
    structural, not discipline-based.
- **`skipSafeScope`** makes that guarantee exhaustive at compile time: every
  `Scope` method must be explicitly classified as read-passthrough,
  buffered-write-passthrough, or non-buffered-write-trap. A sub-processor that
  mutates a non-buffered surface (signing keys, maintenance mode,
  numscript library, query-checkpoint state) routes through `trapUnbuffered`,
  which fires `assert.Unreachable` (a first-class Antithesis finding) and panics
  — a new skippable action that writes an unbuffered kind fails loudly instead of
  leaking past rollback.

On a matched skip the FSM emits an `OrderSkippedLog{reason, details}`. The
selected details arm determines the public code and facts; the facts carry
reason-specific correlators, e.g. `reference` /
`existingTransactionId` for a reference conflict).

## Observability

The `SKIPPED_ORDER` sink filter selects proposals containing an
`OrderSkippedLog`. The shipped audit envelope includes the corresponding log
with `skippedReason`, `skippedCode`, and `skippedFacts`. See [../events-mirror/events.md](../events-mirror/events.md).

## Checker verification (invariant #8)

The audit entry binds the persisted `LedgerLog` through the committed-effects
digest. The checker also re-derives the business result. `verifySkippedOrder`
(`internal/application/check/checker.go`) reverifies every persisted
`OrderSkipped` against the audit-bound `Order.skippable_reasons` whitelist and a
reason-specific correlator (reference, transaction id, metadata target/key,
account-type name), emitting `CHECK_STORE_ERROR_TYPE_INVALID_SKIP` on
divergence. A fail-loud `default:` forces the checker to be extended whenever a
new reason is annotated in `.proto`.

## Invariants

- **#2 Determinism** — the skip decision is `whitelist ∩ err.Reason()`, both
  pure functions of chain-bound state; no node-local input.
- **#3 No Pebble reads in the hot path** — the overlay reads only through the
  parent `Scope` (cache), never Pebble.
- **#7 Never silently skip a should-not-happen branch** — the unbuffered-write
  trap panics rather than leaking.
