# Validation — Admission vs FSM

## Principle

Generated `ValidateInput` errors carry a protobuf message identity, field path,
rule, and public message declared beside the rule in the schema. Admission
returns generated semantic error types from `internal/proto` directly, without a field lookup table.
The adapter retains the validation reason, public presentation, and existing
sentinel comparisons. A new generated field or oneof rule must declare its
public message explicitly.

For domain-owned structural checks, a message can declare
`common.custom_input_validator`. Domain and admission register their hooks in
`internal/proto` during package initialization. Generated `ValidateInput` uses
those hooks as it traverses annotated child messages. `QueryFilter` uses this
path for its bounded, admission-only shape walk. Prepared queries use it for
target-dependent filter checks; `LedgerApplyOrder` uses it for content-source
selection. Admission registers the create-ledger mirror configuration compiler
because that handler depends on adapter packages. The plugin generates a list
of all required hooks; admission checks it during package initialization and
fails before serving if any hook is missing. A package that imports only
generated protobuf types does not load domain or admission hooks: a direct
`ValidateInput` call that needs one returns `InputValidatorUnavailable`.
`Order` uses the same path for metadata key and value shape. The domain's
metadata walker remains shared with size accounting and FSM validation;
the generated root method invokes it at admission. Replicated metadata size
ceilings remain in `ValidateCommandMetadata` after policy lookup.
The FSM continues to validate target-specific filter conditions during apply.
The registry is sealed after the startup check. The
filter shape walk runs once through the root order validator, visits at most
the submitted tree, and rejects a path at the compiler's existing depth limit
of 100. Orders without a prepared-query filter do not run the custom walk;
this adds no storage reads, proposal bytes, or FSM work.

Every write request is validated **twice**: once at admission (before consensus), once at the FSM (after consensus). The two layers don't duplicate each other — they catch different things, on purpose.

| Layer | Validates | Why here |
|-------|-----------|----------|
| **Admission** | Structural correctness of the *request* — shapes, sizes, allowed character sets, well-formed identifiers, parsing of inline scripts. | UX — reject malformed input fast, give the client a clear error before paying for consensus. |
| **FSM** | Behavioural invariants of the *execution* — balance sufficiency, account-type rules, overflow, already-reverted transactions, script runtime errors. | Audit trail — once the proposal is in the chain, any rejection is itself hash-bound and replayable. |

The rule is in [`feedback_validation_defense_in_depth`](../../../../../AGENTS.md): **do not move validators out of the FSM "for replay determinism" — FSM rejects are a feature**. They are how the audit chain records the fact that some specific batch was attempted and refused, and how the checker can later re-derive the same conclusion from the audit alone.

The complementary rule is in [`feedback_admission_structural_fsm_invariant`](../../../../../AGENTS.md): **admission validates that the order is well-constructed (structural); FSM validates that execution respects invariants (behavioural, post-producer).** Where both layers could detect the same end-state, they share a single sentinel rather than minting two parallel error types.

### Replicated-policy refusals

For an authenticated, structurally valid client request, a definitive refusal
whose outcome depends on mutable, Raft-replicated state, such as cluster policy
or the Numscript library, belongs in the FSM. The FSM evaluates the policy committed before that proposal at its apply
index, after checking whether the idempotency key already has a recorded
outcome. A new policy-based refusal is an audited failure; a replay returns the
recorded outcome. An admission decision based on the currently observed policy
can become stale while the proposal is waiting for commit.

Admission remains responsible for authentication, signatures, request shape,
safe order construction and preload coverage, and operational readiness. A
limit needed to keep a request or proposal safe to construct is a separate
structural or operational constraint; it must not silently substitute for a
business refusal governed by replicated policy. Node-local settings must never
change the result of applying a committed entry. Internal producers need their
own retry and failure analysis before moving a gate into the FSM.

The [terminal-verdict criterion](admission-terminal-verdicts.md) generalizes
this rule to every refusal that admission returns before the idempotency dedup
gate: committed state, node-local configuration and checks a state-dependent
FSM branch can bypass.

This is the placement rule for new validators and for changes to existing
validators. The inventory below records current behavior, including existing
checks that need a separate migration to satisfy the rule; this document does
not move any validator or change client behavior.

## What each layer catches

| Rule | Admission | FSM | Notes |
|------|-----------|-----|-------|
| UTF-8 in the converted order | ✅ | — | The generated `Order.ValidateInputLocal` scans populated strings, map keys, and nested messages before other input rules. It returns `ORDER_INVALID_UTF8` with the existing safe public message. The scan is iterative to handle deeply nested orders. VT decoding may accept malformed strings, but admission rejects them before proposal; historical replay does not run input validation. |
| Ledger-scoped order payload selection | ✅ | ✅ | `LedgerScopedOrder.ValidateInput` rejects a missing `payload` oneof on new input with `ORDER_PAYLOAD_REQUIRED` before proposal. A selected arm passes this presence rule even if its message is empty. The FSM retains `ErrInvalidOrderType` for historical or replayed orders with no recognized payload. The new admission rejection has no audit entry or frozen idempotency result; clients submitting a malformed order now receive a validation error instead of the prior internal order-type failure. |
| Ledger apply action selection and nested input rules | ✅ | — | `LedgerApplyOrder.ValidateInputLocal` rejects an absent `data` oneof with `APPLY_ORDER_DATA_REQUIRED`. Its registered hook checks transaction content-source selection; `ValidateInput` then traverses annotated action messages and explicit postings. `Order.ValidateInput` follows ledger and system branches. Historical entries are never passed through the generated input validator during FSM apply or replay. |
| Explicit posting amount presence | ✅ | — | `Posting.ValidateInput` requires a non-nil `amount` on newly admitted orders. HTTP omission or `null` and an absent gRPC message return the existing `VALIDATION` error (HTTP 400 / gRPC `InvalidArgument`). Numeric zero, decimal string `"0"` and a present empty gRPC `Uint256` remain valid. The entire batch is rejected before proposal, without an audit log, transaction, or frozen idempotency result. Historical committed nil amounts retain their zero interpretation during apply and replay. |
| Explicit posting source, destination and asset | ✅ | ✅ | `Posting.ValidateInput` rejects empty addresses, overlong addresses, invalid characters and empty address segments, as well as invalid asset codes and precision, on new explicit postings. These malformed requests stop before Raft and do not create an audit entry. The FSM retains `validatePostings` for Numscript output and historical committed orders; its failures remain audited. Generated errors use the existing account-address and asset codes and public messages; their Go types are distinct from the domain sentinels. |
| Explicit posting color | ✅ | ✅ | `Posting.ValidateInput` checks the 32-byte maximum before the generated uppercase-only regex. Empty remains the uncolored bucket. The generated check runs with the other posting fields. The FSM retains its check for Numscript output and historical orders. |
| Executable Numscript version selector | ✅ | — | `NumscriptReference.ValidateInput` accepts `latest` or a canonical full semver with `uint32` components for a named reference. Admission calls it before script resolution, including for orders predicted to skip. The generated typed error retains the `NUMSCRIPT_INVALID_VERSION` reason and code; its public message no longer echoes the rejected selector. Unnamed references keep their existing content-source handling. Historical orders are not revalidated. |
| Transaction reference, account-type removal name and signing public-key byte lengths | ✅ | Varies | The `max_bytes` and `exact_bytes` constraints in `common.input_rules` run at the existing order-admission positions. Admission returns generated typed errors directly, with stable codes that match the existing public sentinels. The transaction and account-type bounds remain in the FSM for committed or replayed orders. Input-only annotations do not change persisted bytes or mixed-version apply behavior. |
| Prepared-query update target presence | ✅ | — | `UpdatePreparedQueryRequest.ValidateInput` requires an explicit target before conversion to an order. `QUERY_TARGET_ACCOUNTS = 0` is valid when present. A missing target retains the existing public validation error; historical orders are not passed to this input validator. |
| Prepared-query executable target | ✅ | ✅ | Generated `allowed_enum_values` rules accept ACCOUNTS, TRANSACTIONS, and LOGS on created queries and on present update targets; AUDIT and unknown values return the typed unsupported-target error. An absent target in a historical update order remains valid at admission and retains the stored target. FSM validation remains for committed or replayed orders. |
| Create-index identifier support | ✅ | — | The generated `IndexID.ValidateInput` requires a selected kind and accepts only named transaction builtins, the ASSET account builtin, the DATE log builtin, and ACCOUNT or TRANSACTION metadata targets. `CreateIndexOrder.id` requires a non-nil identifier and recursively checks it. Unsupported identifiers retain `INDEX_TARGET_UNSUPPORTED` before proposal; historical committed orders are not revalidated. |
| Prepared-query creation and sink configuration presence | ✅ | — | Generated checks on the converted orders reject a nil `query` or sink `config`. Prepared-query target checks run through registered hooks after local rules. They retain the existing public errors and do not run during apply or replay. |
| Prepared-query and sink names | ✅ | — | Generated scalar rules reject empty prepared-query names, non-printable ASCII, and names above 256 bytes on new input. Their public error codes and precedence remain unchanged. Sink names retain their presence rule. |
| Mirror IAM region | ✅ | — | Recursive `Order.ValidateInput` reaches the generated scalar rule and rejects an empty region only when IAM authentication is configured on a new mirror source. Existing committed mirror configurations are not revalidated. |
| Account address shape (length, allowed chars) | ✅ | ✅ | Generated `ValidateInput` checks explicit postings, account metadata map keys, and account metadata targets at admission. `ValidateAccountAddress` (`internal/domain/validation.go`) still checks resolved postings and merged metadata in the FSM. |
| Asset code shape and precision range | ✅ | ✅ | The generated `Posting.ValidateInput` checks explicit postings at admission; `ValidateAsset` checks resolved postings in the FSM. Precision is encoded as `uint8` in Pebble keys. |
| Metadata key shape (non-empty, charset `[a-zA-Z0-9._:/-]`) | ✅ | — | `ValidateMetadataKey`. Characters outside the set — a null byte above all — would break Pebble key boundaries. Shape only: the key's *size* is a separate rule, below. |
| Metadata value shape (no null byte) | ✅ | — | `ValidateMetadataValue`. |
| Metadata size: entry count, key bytes, value bytes, per-entity bytes, per-command bytes | — | ✅ | Existing handlers check the policy committed at apply after idempotency lookup. Fresh refusals are audited; retained outcomes replay. Public admission retains structural checks. Mirror workers keep their separate preflight and retry contract. See [metadata limits](metadata-limits.md). |
| Metadata size of the map Numscript merges into the caller's | — | ✅ | `processCreateTransaction` re-checks the *merged* transaction and per-account maps. Admission cannot: the union of caller metadata and `set_tx_meta` / `set_account_meta` output only exists after the script runs. |
| Event sink name and type | ✅ | — | `SinkConfig.ValidateInput` checks the nonempty name and required `type` oneof for HTTP input and new `AddEventsSink` orders. It returns the existing `SINK_CONFIG_INCOMPLETE` code and public message; the selected variant is accepted even when its message is empty. |
| Ledger mode and mirror source | ✅ | — | `MIRROR` creation requires a source configuration; `NORMAL` creation must omit it. |
| HTTP mirror base URL syntax, HTTP(S) scheme and nonempty hostname | ✅ | — | Recursive `Order.ValidateInput` reaches the declared URL rule after rewrite and asset mapping checks. It returns the same safe `VALIDATION` error before Raft or ledger creation. No connectivity probe or configuration rewrite; raw URL parser errors may contain credentials and must not be exposed. |
| Query-checkpoint cron time zone prefix is `UTC` | ✅ | — | Reject a `TZ=` or `CRON_TZ=` prefix other than `UTC` followed by a space before proposal with `INVALID_CRON_EXPRESSION`, because apply resolves other zones through node-local tzdata. The check ships with the RC.7 fresh-storage cutover, so no committed schedule bypassed it. |
| Query-checkpoint cron has a next occurrence | ✅ | — | The generated `cron_next_occurrence` rule rejects a parsed cron returning zero from `Next(time.Now())` with `INVALID_CRON_EXPRESSION` before proposal. Already committed schedules keep their existing apply semantics; the scheduler independently disarms a zero next occurrence. |
| Query-checkpoint `@every` interval is positive | ✅ | — | The same generated rule rejects zero and negative durations before proposal with `INVALID_CRON_EXPRESSION`. The scheduler disarms already stored nonpositive intervals. Raft apply retains its existing syntax-only validation for mixed-version replay. |
| Ledger name shape (identifier characters, ≤ `dal.LedgerNameFixedSize`) | ✅ | — | `LedgerScopedOrder.ValidateInputLocal` generates the required, character, and 64-byte length checks with the existing public errors. Exact reserved names remain a separate admission check. The fixed size matters because ledger names pad into Pebble keys. |
| Account type name ≤ 256 bytes and pattern ≤ 4096 bytes | ✅ | ✅ | Admission rejects oversized inputs before consensus. The FSM repeats the bounds for replay and directly proposed orders so error facts retain the original value rather than a digest. |
| Transaction reference ≤ 4096 bytes | ✅ | ✅ | The conflict fact contains the exact reference; both layers reject an oversized reference before a conflict can be audited. |
| Idempotency key (UTF-8, ≤ 256 bytes) | ✅ | — | The *uniqueness* of the key is checked at FSM time against `SubIdempKeys`; the *shape* is checked at admission. |
| Numscript library reference exists | — | ✅ | `processCreateTransaction` resolves the selector after idempotency lookup. Admission forwards an unresolved reference with its resolution coverage, so a fresh `NUMSCRIPT_NOT_FOUND` is audited and a retained outcome replays after the library changes. |
| Numscript parsing, compilation, and preparation | ✅ | ✅ for deferred planning | Admission can forward `REPLAN` for a keyed library reference or an order whose reference can skip execution. A storage read error can leave a retryable `PRELOAD_UNAVAILABLE` gap under a key or when admission predicts a reference skip. See [the preparation failure rules](idempotency.md#numscript-dependency-resolution-failures). |
| Numscript runtime verdict | — | ✅ | Admission forwards completed-read VM business failures as `EXECUTION_READY`. The FSM executes on current covered inputs, audits definitive refusals, and retains them under an idempotency key when present. |
| Account balance sufficient for posting | — | ✅ | Requires committed state — admission can't know. `processPosting`. |
| Account-type constraints (SOURCE_ONLY, DEST_ONLY) | — | ✅ | Per-ledger account-type schema. |
| Uint256 overflow on posting deltas | — | ✅ | `calculateAmountDelta`. |
| Already-reverted transaction | — | ✅ | Requires the reversion bitset. `processRevertTransaction`. |
| Existing-ledger / unknown-ledger checks | — | ✅ | The set of ledgers is committed state. |

### Transaction account metadata addresses

Caller `CreateTransaction.accountMetadata` addresses are validated structurally
before preload planning and Raft proposal. Competing invalid addresses select
the lexicographically smallest invalid address, including the empty string.
Clients receive the existing typed `VALIDATION` failure without creating an
audit entry or freezing an idempotency result. The processor repeats address
validation on merged caller and script metadata after the metadata limits; this
keeps committed entries deterministic even when they bypass admission.

The generated order validator checks string map keys on both
`CreateTransaction.accountMetadata` and `ExecuteNumscript.accountMetadata`.
It also traverses account metadata targets in add/delete orders and checks
`TargetAccount.addr`. Initial ledger account-type map keys have generated
nonempty and length checks, and their values receive the existing generated
pattern-length check. The generated nonempty check retains the `INVALID_PATTERN`
reason and public message. The FSM still validates directly proposed and replayed
orders and keeps its audited failure details.

## Shared sentinels

Where admission and the FSM can both reach the same **business** end-state, their errors retain the same validation code. Generated admission errors are distinct types from the FSM's `domain.ErrXxx` sentinels; `errors.Is` matches them through their `ValidationCode`. Both can be wrapped in a `domain.BusinessError`. The gRPC layer maps the business error to a stable gRPC status code, and existing posting annotations retain the domain error's public message.

Trust-boundary violations are an explicit exception: caller-attribution failures are internal `Classifiable` errors, not `domain.BusinessError` values. Admission and the FSM return the sentinel directly so malformed or forged provenance cannot acquire a public reason, `ErrorInfo`, HTTP failure facts, or an auditable business outcome. See [the admission pipeline](pipeline.md#validation-structural-vs-behavioural) for the rationale.

Example: an explicit posting with an empty source is rejected at admission by generated `Posting.ValidateInput`, which returns a `proto.AccountAddressEmpty` error. A Numscript program can produce an empty source at runtime; the FSM's `validatePostings` then calls `domain.ValidateAccountAddress` and returns `domain.ErrAccountAddressEmpty`. Both errors carry `ACCOUNT_ADDRESS_EMPTY` and the public message `account address empty`, and match with `errors.Is`. Only the FSM-side rejection appears in the audit chain.

## Why FSM rejections matter

A rejection at admission is invisible to the audit chain — the proposal never reached Raft, there is nothing to record. That is the right answer for malformed requests (clients shouldn't be able to fill the audit log with garbage), but it is the wrong answer for behavioural failures.

When a Raft proposal is committed and the FSM then rejects it, the rejection produces an `AuditEntry` with `outcome = Failure` carrying the order index, the reason, and the same signature the request was submitted with. That `AuditEntry` is hash-bound exactly like a successful one (see [audit-chain.md](../checker/audit-chain.md)). The checker re-derives expected outcomes from the audit chain and verifies the frozen idempotency outcomes match — meaning a behavioural failure is, in the long run, just as auditable as a success.

Moving a behavioural check out of the FSM into admission would silently delete that record. That's the trade-off the rule guards against.

## Mid-batch failure handling

The FSM applies orders in batch order. If order N fails behaviourally, the whole proposal returns `Failure` for that batch — orders N+1…M are not applied. The audit entry captures the failure at order N; the client sees per-request error reporting in the response.

An order may opt into its declared whitelist of skippable business reasons.
A matching failure discards that order’s overlay, emits `OrderSkippedLog`, and
continues; an unhandled failure rolls back the batch’s business effects. The
idempotency outcome still belongs to the whole proposal. See
[skippable orders](../fsm/skippable-orders.md).

## The domain package

`internal/domain/validation.go` is where the structural validators live and is the natural home for new ones today. The longer-term direction (see [`feedback_formance_domain_repo`](../../../../../AGENTS.md)) is to migrate cross-SDK rules — anything that needs to behave identically in Go, in client SDKs, and in offline tooling — into a shared `formancehq/invariants` repository, leaving Go-only rules under `internal/domain/validation.go`. That repository is **not currently consumed** by this codebase; new shared rules should still land in `internal/domain/validation.go` for now, with the understanding that they may move once the shared package exists.

## Reading the error in tests

The standard pattern in tests is to assert on the domain sentinel, not the gRPC status code:

```go
_, err := admission.Admit(ctx, batch)
require.ErrorIs(t, err, domain.ErrAccountAddressEmpty)
```

`require.ErrorIs` matches both admission-side wraps and FSM-side wraps because the sentinel is shared. If a future refactor moves a check between layers, the test does not have to change.

## Reserved ledger names

Admission rejects the exact names `_` (system API routes) and `_system`
(system events) on every ledger-scoped write, before proposing to Raft.
This applies equally to HTTP and gRPC. Other underscore-prefixed names,
including `_systemx` and `_System`, remain valid.

## Connector URL admission

New PostgreSQL mirror and NATS/ClickHouse sink requests must use explicit URL
forms. Restricting the accepted syntax keeps public credential projection
explainable without a second PostgreSQL keyword parser. The alternative of
retaining keyword DSNs requires maintaining two lexical grammars; fully masking
legacy non-URL values preserves confidentiality without that parser.

| Field | Accepted form |
| --- | --- |
| `mirrorSource.postgres.dsn` | Any hierarchical URL with an explicit scheme; no connector scheme allowlist. Socket/default-host URLs such as `postgresql:///ledger?host=%2Ftmp` and port-only authorities such as `postgres://:5433/db?host=/var/run/postgresql` remain valid |
| `sink.nats.url` | Comma-separated server URLs, each with `nats://`, `tls://`, `ws://` or `wss://`; empty/default hosts, including `nats://:4222`, and surrounding entry whitespace are allowed |
| `sink.clickhouse.dsn` | `clickhouse://`, `http://` or `https://` with a hostname; comma-separated hosts remain one URL authority |

The generated validators call the shared lexical parser and reject missing schemes, opaque URLs, invalid escapes
and invalid port syntax without returning parser errors that can echo credentials.
Explicit ports on named hosts, IPv6 hosts and port-only authorities must fit
in 16 bits (0–65535), including every host in a ClickHouse authority;
driver-specific default-port behavior remains unchanged.
For PostgreSQL mirrors this gate is deliberately generic: uppercase and unknown
schemes pass URL-shape validation. The PostgreSQL worker alone interprets supported
schemes (`postgres://` and `postgresql://`), options, connectivity and credentials.
Admission still requires an IAM region when IAM auth is configured. The worker
requires explicit TLS on every connection attempt before installing IAM
credentials; admission does not parse driver configuration or read libpq environment
variables. Invalid driver options or unsafe IAM TLS settings may therefore be
committed and then diagnosed during source construction, which starts no worker.
This keeps driver parsing and ambient settings out of the admission critical path
without weakening the runtime credential boundary.

Validation runs through `validateOrder` for HTTP, gRPC and bulk requests before
proposal, without rewriting the configuration. Rejections use generated typed
`VALIDATION` errors with safe messages and the stable codes
`MIRROR_POSTGRES_URL_INVALID`, `SINK_NATS_URL_INVALID` and
`SINK_CLICKHOUSE_URL_INVALID`. They produce no audited
failure fact. The three connector checks run regardless of optional build tags.

This is a request policy, not an FSM invariant. Existing committed configurations,
Raft entries, audit history, checkpoints and restores retain their prior runtime
semantics. Older and newer voters apply the same committed entries identically;
an older admitting leader may still accept non-URL input during a rolling
upgrade. No data migration or protocol revision change is needed. Before
submitting new configurations to upgraded servers, convert keyword DSNs to URL
form and add a scheme to every NATS server. Existing legacy values can appear
fully masked in public reads while workers continue using their original bytes.

Work is proportional to submitted connection-string bytes and NATS entry count.
It introduces no storage scans, network probes, locks, preload keys, proposal/WAL
amplification or FSM work. `connection_url_test.go` covers accepted and rejected
forms, immutable input, safe errors and rejection through `Admission.Admit` with
a proposer mock that permits no calls. The public error renderer is exercised
for each connector to pin safe validation messages and avoid audited-detail
serialization. Projection tests retain independent URL,
legacy keyword, malformed, list, proxy and detached-message observations.
