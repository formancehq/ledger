# Admission terminal verdicts: audit

This historical audit classifies the paths that returned an error to a client
for a write before its proposal reached Raft at the revision below. Each path is checked against the
[terminal-verdict criterion](admission-terminal-verdicts.md). It was done by
hand at `main` `c0fe3f548`; `scripts/ai-audit` needs `codex`, which the Nix
development environment does not provide. Line numbers refer to that revision.
Rows A25, A29, A30, A33 and A35 were brought up to date with
[#2508](https://github.com/formancehq/ledger/pull/2508), which also added A36.
Paths in the admission table are relative to `internal/application/admission/`.

## Current behavior that supersedes this inventory

The tables retain their revision-specific evidence and are not a complete
inventory of current admission:

- Query-checkpoint admission no longer consults the derived audit projection;
  A13 and A14 describe removed gates. See [checkpoint creation](../read-path/query-checkpoints.md#creation-flow).
- Prepared-query HTTP updates require an explicit target and filter and retain
  their batch idempotency key; P8 describes the former route. See
  [prepared-query validation](../read-path/prepared-queries.md#validation).
- Completed-read Numscript business failures are forwarded as `EXECUTION_READY`,
  including unkeyed requests. The current classification is in
  [dependency-resolution failures](idempotency.md#numscript-dependency-resolution-failures).

## Classifications

| Class | Meaning |
|---|---|
| **Q** | Qualifies. Request bytes only, evaluated on every attempt, and no FSM branch commits the batch without it. |
| **F** | Must forward to the FSM. |
| **R** | Must stay at admission (authentication or node-local) and needs a retained-outcome lookup or an explicit policy decision. |
| **D** | Needs a decision before a fix can be chosen. |
| **N** | Not a terminal verdict on the request: retryable, a storage I/O failure, an invariant failure, or caller cancellation. |

"Keyed replay?" answers: can a retry of a batch that already committed under
the same key and content reach this path and be refused?

## Before admission (transport, authentication, routing)

No interceptor, middleware or controller step reads maintenance, drain, cluster
policy, metadata limits or the idempotency key before admission. Maintenance and
drain are enforced in admission and again in the FSM and `node.Propose`. Leader
HTTP calls `DefaultController.Apply` directly, so the gRPC interceptors do not
run on that path. A follower-forwarded write runs the full gRPC chain again on
the leader.

| # | Location | Rejection | Depends on | Keyed replay? | Class |
|---|---|---|---|---|---|
| P1 | `internal/adapter/grpc/server.go:903,959`; codec `:67-77` | Message over 64 MiB, protobuf decode failure | Request bytes | No | Q |
| P2 | `internal/adapter/grpc/auth_interceptor.go:171-181` | Unsigned batch that cannot be peeked, or empty batch: `InvalidArgument` | Request bytes | No | Q |
| P3 | `internal/adapter/grpc/protocol_interceptor.go:19-35` | `ledger-protocol-version` missing or not `"40"`: `FailedPrecondition` | Request header against a constant frozen during the RC | No while the revision is frozen | Q |
| P4 | `internal/adapter/auth/grpc_auth.go:98-102,128-153`; `internal/adapter/auth/http_middleware.go:65-71,116-131`; `internal/adapter/http/handlers_bulk.go:78-105` | Invalid token or missing scope: `Unauthenticated` or `PermissionDenied` | Caller credentials, the JWKS, and the node's scope configuration | Yes, if the caller's scopes are reduced after the original commit | R |
| P5 | `internal/adapter/grpc/server_bucket.go:257-269` | Forwarded caller snapshot on a non-internal connection, or invalid | Cluster-secret configuration, peer bytes | Only under misconfiguration, and for every request alike | N |
| P6 | `internal/bootstrap/controller_routed.go:45-52`; `internal/adapter/grpcerr/conn.go:55-74` | No leader, no connection, forwarding transport failure: `Unavailable` | Node-local Raft soft state | Delayed, not denied | N |
| P7 | `internal/adapter/http/` middleware and handlers: route, path UTF-8, `X-Consistency`, query parameters, body size, JSON decoding, field shape, signed-envelope shape (`signed_request.go:44-85`, `server.go:57-60`), bulk size | 400, 404, 405, 413, 415, and 403 for a signed batch that does not match its route | Request bytes | No | Q |
| P8 | `internal/adapter/http/handlers_update_prepared_query.go:36-56` | Empty `filter` answered by a read (404 or 204) without calling `Apply` | Committed prepared queries | The route drops `Idempotency-Key`, so no key is ever frozen | N |

## Admission

| # | `file:line` | Rejection | Depends on | Keyed replay? | Class |
|---|---|---|---|---|---|
| A1 | `admission.go:553-561` | Caller attribution missing or malformed (`Internal`) | Trust boundary, not the request | Not with valid credentials | N |
| A2 | `admission.go:563-565` | Write gate: disk full, clock skew, gate not ready (`Unavailable`) | Node-local health | Delayed | N |
| A3 | `admission.go:570-572` | Leader readiness wait | Node-local Raft state | Delayed | N |
| A4 | `admission.go:1079-1082` | `UNKNOWN_KEY_ID` (`PermissionDenied`) | Committed signing-key set | Yes: key revoked after the original commit | R |
| A5 | `admission.go:1084-1086` | `INVALID_SIGNATURE` (`PermissionDenied`) | Request bytes and the committed public key for the id | Yes: the id was re-registered with another key (`processRegisterSigningKey` overwrites) | R |
| A6 | `admission.go:1088-1091` | Signed payload does not decode | Request bytes | No | Q |
| A7 | `admission.go:1093-1095`, `1108-1110` | Idempotency key over 256 bytes or not UTF-8 | Request bytes | No | Q |
| A8 | `admission.go:1100-1102`, `1113-1114` | No variant, or empty unsigned batch (`MISSING_SIGNATURE`) | Request bytes | No | Q |
| A9 | `admission.go:1145-1149` | Unsigned `RegisterSigningKey` after the first key (`MISSING_SIGNATURE`, `Unauthenticated`) | Committed `HasKeys`; node-local `HasUndecodableRows` | Yes: the bootstrap registration itself sets `HasKeys` | R |
| A10 | `admission.go:1145-1149` | Unsigned `RevokeSigningKey` or `SetSigningConfig` (`MISSING_SIGNATURE`) | Request bytes: refused in every state | No | Q |
| A11 | `admission.go:1152-1153` | Unsigned batch while `RequireSignatures` is on (`MISSING_SIGNATURE`) | Committed signing config | Yes: signatures required after the original commit | R |
| A12 | `admission.go:603`, `636-648` | Drain or maintenance: `MAINTENANCE_MODE` (`Unavailable`, retry pushback −1) | Committed shared state | Delayed. The FSM gate also precedes dedup ([retry contract](../../../audits/idempotency-retries-partial-failures.md#peer-closure-followed-by-maintenance-en-2212)) | N |
| A13 | `admission.go:607`, `977-980` | `CreateQueryCheckpoint` with the audit projection disabled: `AUDIT_DISABLED` (`FailedPrecondition`) | Node-local configuration | Yes: original committed on a leader with audit enabled | R |
| A14 | `admission.go:981-983` | Audit projection rebuilding: `INDEX_BUILDING` (`Unavailable`) | Node-local runtime state | Delayed | N |
| A15 | `admission.go:612-617`, `1257-1313` | Audit-key or cluster-policy readiness: store read failure or context end | Committed bootstrap state, I/O | Delayed | N |
| A16 | `admission.go:2221-2222`, `2679-2680` | Unsupported request or apply type | Request bytes and the binary's types | No within one release | Q |
| A17 | `admission.go:2226-2228` → `validate_order.go:23-75` | `validateOrder`: UTF-8, ledger name, metadata shape, addresses, transaction content (reference length, postings versus script, empty, version selector), prepared query, account type, index id, mirror source, sink URL, posting colors, signing-key length | Request bytes and compiled tables | No: runs on every order of every attempt, whatever state admission reads | Q |
| A18 | `admission.go:2240-2243` → `skippable.go:28-53` | `INVALID_SKIPPABLE_REASON` | Request bytes and the compiled whitelist | No | Q |
| A19 | `admission.go:2580-2583` | `SCRIPT_AND_REFERENCE_CONFLICT` | Request bytes | No | Q |
| A20 | `admission.go:2647-2650` → `2763-2765` | `TRANSACTION_TARGET_MISSING` (id 0) | Request bytes | No | Q |
| A21 | `admission.go:2665-2668` | Revert-target read failure. An absent target is forwarded, not refused | Storage I/O | Delayed | N |
| A22 | `admission.go:2257-2259` | Revert journal binding without an observation | Invariant failure, unreachable | No | N |
| A23 | `admission.go:2753-2755` | `CHECKPOINT_ORDER_NOT_LAST` | Request bytes | No | Q |
| A24 | `admission.go:1910-1918` | `predictOrderSkip` read failure. Keyed: forwarded with `PRELOAD_UNAVAILABLE`. Unkeyed: `DEPENDENCY_DISCOVERY_FAILED` reported as `KindValidation` | Storage I/O | Keyed: no | D (unkeyed I/O reported as a terminal validation error) |
| A25 | `admission.go:2038-2041` → `2713-2714`, `2733-2734` | `NUMSCRIPT_NOT_FOUND` for `latest` or an exact version | Committed Numscript library | Yes: library purged by ledger deletion | F (fixed by [#2508](https://github.com/formancehq/ledger/pull/2508)) |
| A26 | `admission.go:2691-2694`, `2704-2707`, `2728-2731` | Numscript library read failure | Storage I/O | Delayed | N |
| A27 | `admission.go:1769-1775` | Recovered Numscript panic | Request bytes and the library binary | Only when skip-gated (A33) | Q |
| A28 | `admission.go:1782-1784` | Context cancellation | Caller | No | N |
| A29 | `admission.go:1819-1821` | Freezable failure on an inline script, keyed, raised before any balance or metadata read: compile, parse, scaling, scoped balance, an execution error | Request bytes and the compiler | Only when skip-gated (A33) | Q |
| A30 | `admission.go:1855-1859` | Non-freezable failure on an inline script with no read attempted | Request bytes | Only when skip-gated (A33) | Q |
| A31 | `admission.go:1819-1821`, `1834-1836`, `1848-1850`, `1865-1867` | Unkeyed state-dependent failure: execution error after a read, a `latest` failure, discovery failure | Committed balances, metadata or library | No key, so no replay; refused without audit | D |
| A32 | `admission.go:747-753`, `792-831`, `861-868` | Preload build failure, guard or horizon rejection, full queue, proposal dropped | Node-local runtime state, I/O | Delayed. A drop after acceptance is ambiguous, and the client retries with the same key | N |
| A33 | `admission.go:1932-1933` (gate) → A25, A27, A29, A30 | Any Numscript verdict on a `CreateTransaction` that has a reference and whitelists `TRANSACTION_REFERENCE_CONFLICT`: admission resolves and compiles it only when `predictOrderSkip` finds the reference absent | Committed reference registry, which decides whether the check runs | **Yes**: the original was skipped and committed, then the ledger deletion purged the registry ([example](admission-terminal-verdicts.md#skip-predicted-uncompilable-script-does-not-qualify-forwarded)) | F (fixed) |
| A34 | `validate_order.go`, `skippable.go`, the request-type switches, the Numscript compiler | A release that tightens an admission-only rule | The binary version | Yes, within the TTL across an upgrade or a mixed-version leader change | D |
| A35 | Same sites as A29 and A30 | The A29 and A30 failures on a library reference, exact or `latest`, keyed | Committed Numscript library: the version can be missing on one attempt and saved before the next | **Yes**, once A25 is fixed: the first attempt froze `NUMSCRIPT_NOT_FOUND`, then the version was saved ([example](admission-terminal-verdicts.md#unplannable-library-script-does-not-qualify-forwarded-2508)) | F (fixed by [#2508](https://github.com/formancehq/ledger/pull/2508)) |
| A36 | Same sites as A29 | The A29 failures on an inline script when planning read a balance or metadata value first, keyed: a scoped write past a `balance()` or `meta()` origin | Committed balances and metadata, which decide whether planning reaches the failure | **Yes**: on the first attempt planning stopped on a missing metadata value, the order was forwarded and the FSM froze an earlier order's refusal; the value was then set ([example](admission-terminal-verdicts.md#deterministic-failure-behind-a-state-read-does-not-qualify-forwarded-2508)) | F (fixed by [#2508](https://github.com/formancehq/ledger/pull/2508)) |

`extractPreloadNeeds` (`admission.go:1685-1704`) never returns an error. No
other path in the package returns an error before propose. Admission reads
Pebble or replicated state only in A4, A5, A9, A11-A15, A21, A24, A25, A26,
A33, Numscript discovery (`numscript_source.go:164-234`, where a failure is
classified by `classifyResolutionFailure`) and the preload build.

## Cross-check of the earlier inventory

| Inventory row | Result |
|---|---|
| 1. Metadata limits | Confirmed fixed by [#2472](https://github.com/formancehq/ledger/pull/2472): no limit check remains in admission. The `validateOrderMetadata` comment (`validate_order.go:241-243`) still names the deleted `validateCommandMetadata`. |
| 2. Numscript reference not found | Confirmed: A25. It also affects `latest`. Fixed by [#2508](https://github.com/formancehq/ledger/pull/2508). The inventory called exact versions immutable and stopped there; A35 is what that missed. |
| 3. Unsigned bootstrap `RegisterSigningKey` | Confirmed: A9. Revoke and config requests are refused unsigned in every state (A10), so they qualify. |
| 4. Signed batch after revoke or rotation | Confirmed, with two variants: `UNKNOWN_KEY_ID` after a revoke (A4) and `INVALID_SIGNATURE` after an id is re-registered with another key (A5). |
| 5. Unsigned batch after `RequireSignatures` | Confirmed: A11. |
| 6. `AUDIT_DISABLED` | Confirmed: A13. It is terminal (`KindPrecondition`) and node-local. The `INDEX_BUILDING` sibling is retryable (A14). |
| Skip prediction | Confirmed and generalised: A33 covers every Numscript verdict behind the prediction, not only compile errors. `classifyResolutionFailure` is called after the gate, so it never sees skip-eligibility. Before [#2508](https://github.com/formancehq/ledger/pull/2508), A25 was reached through the same gate. |

New rows not in the inventory: P4 (scope reduction), A24 and A31 (unkeyed
terminal refusals of state-dependent or I/O failures), and A34 (release
changes to admission-only rules).

## Fix directions

These are follow-ups, except A25, A33, A35 and A36, which are implemented.

| Row | Direction |
|---|---|
| A25 | Fixed by [#2508](https://github.com/formancehq/ledger/pull/2508): admission forwards the order with coverage for the selector reads and a journal binding the observed absence; the FSM returns `NUMSCRIPT_NOT_FOUND`. |
| A35 | Fixed by [#2508](https://github.com/formancehq/ledger/pull/2508): under a key, admission forwards a library reference's planning failure with a `REPLAN` preparation journal when no state read caused it. The FSM replays a frozen key or re-plans the script. Inline scripts keep the refusal (A29, A30). See [the replay contract](idempotency.md#replay-after-a-referenced-script-is-removed). |
| A33 | Fixed. Admission plans the script of every order the FSM can skip on its reference, whatever `predictOrderSkip` answers, and forwards a planning failure with a `REPLAN` preparation journal, the keys planning read and the preparation journal. Past the reference prologue the FSM re-runs the same planning: the same failure over the same values is audited and frozen, anything else is the retryable `STALE_INPUTS_RESOLUTION`. Unkeyed inline parse, compile, and argument-binding failures are refused regardless of skip prediction. Other unkeyed failures keep the fail-fast when admission does not predict a skip (A31). See [the replay contract](idempotency.md#replay-after-a-skipped-scripted-transaction). |
| A4, A5, A9, A11 | Decide between two options. (a) A retained-outcome lookup at admission: a live key with a matching hash replays before the signature policy is applied. A miss cannot prove absence while the original is still in flight, so this needs a read barrier or accepts that race. (b) Document that revoking or rotating a key, enabling `RequireSignatures` or bootstrapping signing ends replay for keys still within their TTL. |
| P4 | Same decision as the signing rows, for scope changes. |
| A13 | Make `AUDIT_DISABLED` retryable for keyed requests so another leader can serve the retry, or add a retained-outcome lookup. It must not move into the FSM. |
| A24, A31 | Decide whether the unkeyed fail-fast stays. If it does, report storage I/O as `Unavailable` instead of `KindValidation`. Otherwise forward state-dependent unkeyed failures so the FSM audits them. |
| A34 | Require any change that tightens an admission-only rule to state its client impact on retained keys, or to place the new rule behind the dedup gate. |
| P8 | Out of scope for the criterion: no key reaches admission. Whether the HTTP routes that drop `Idempotency-Key` should honor it is a separate API question. |
| A36 | Fixed by [#2508](https://github.com/formancehq/ledger/pull/2508): under a key, admission forwards the failure with the re-plan marker when planning read a balance or metadata value before it. The FSM replays a frozen key or re-plans the script. A failure with no read before it keeps the refusal (A29). See [the replay contract](idempotency.md#failures-reached-through-a-state-read). |
