# API boundary audit evidence and ownership

## Maintenance rejection retry hints

Validated Ledger `MAINTENANCE_MODE` errors retain `Unavailable` and their full
status details while the unary and streaming error interceptors attach
`grpc-retry-pushback-ms: -1`. Native gRPC retries stop when this rejection arrives,
including through a forwarding node that reconstructs the hint. Verify both
local and decoded forwarded errors at the actual interceptor boundary with
`actions.GRPCRetryPolicy`; assert one attempt and exact status preservation.
Foreign details, bare statuses, and invalid reason/code pairs do not receive
the hint. Preserve a real fail-then-success control for ordinary unavailable
errors and a CLI regression for the clear maintenance message. The regressions
are in `internal/adapter/grpc/maintenance_retry_test.go` and
`cmd/ledgerctl/cmdutil/errors_test.go`.

This is a transport/presentation contract. It does not establish that an earlier
attempt did not commit or prohibit explicit application retry loops; keyed
recovery and the Antithesis retry-forever contract remain owned by
`idempotency-retries-partial-failures`.

The [manifest](api-boundary-contracts.json) scopes a reusable audit of how HTTP,
service gRPC and `ledgerctl` translate inputs and expose results. Existing domains
cover the correctness of the resulting business operations and durable state;
they do not provide a focused inventory of transport presence, codecs, limits,
schemas and stream framing. This domain adds that inventory to the native audit
workflow without adding a runner or changing product guarantees.

## REST and gRPC parity regressions

Use the `REST and gRPC business parity` specs in
`tests/e2e/business/api_parity_test.go`. The fixture exercises both
transports and checks ledger identity after URL decoding, exact aggregate
totals and typed filter results, and list results at fractional date bounds.
It rereads public state after malformed prepared-query writes and shared
admission refusals, including `MIRROR` creation without a source. Adapter
tests cover lexical round-tripping, complete-body
validation and the size boundary. The common admission rules affect new
requests only; do not replay historical records under the new validators.

## Prepared-query serialization admission

Every non-nil prepared-query definition accepted on create or update must encode
through the public QueryFilter JSON codec and decode with its supplied target
into the same protobuf definition. Shared admission enforces this before Raft
for dedicated HTTP routes, atomic HTTP Apply and gRPC Apply, including textual
HTTP filters. A serialization, decoding or equality failure returns
`FILTER_COMPILATION_ERROR` (`400` over HTTP, `InvalidArgument` over gRPC).
Nil remains the match-all definition. See the
[canonical contract](../architecture/subsystems/read-path/prepared-queries.md#validation).

Exercise explicit accepted and rejected controls for each target, with unchanged
caller-owned definitions. Include address/source/destination byte-level and
parameterised prefixes, exact addresses ending in `:`, nested conditions,
empty combinators and `not`, `includeNull`, empty metadata existence keys and
ranges without bounds. Require rejection before proposal for definitions that
the JSON codec cannot preserve. For accepted create/update definitions, check
query/log JSON and real HTTP JSON sink delivery followed by another event;
assert both payload preservation and cursor progress. Codec helper tests alone
do not establish shared admission reachability or sink delivery.

This domain owns the representability check and its observable refusal. Direct
read filters and canonical query-engine evaluation keep their current contracts.
The RC.7 fresh-storage scope does not require recovery of invalid logs from
earlier releases or development builds; general sink retry, cursor durability
and process recovery retain their existing subsystem owners.

Include large literals beneath deep combinators when assessing admission cost.
`TestPreparedQueryJSONAdmissionNestedLiteralMemory` and
`BenchmarkPreparedQueryJSONAdmissionNestedLiteral` guard against copying and
reparsing descendant JSON at every ancestor: memory and work must scale with
encoded bytes and tree nodes rather than depth multiplied by literal size.

## Evidence contract

For a new transaction, exercise the registered HTTP create route, atomic HTTP
Apply and service gRPC Apply. A missing posting amount must fail before Raft,
including when an earlier order in the batch is valid. On the transaction
route, JSON `null` reaches the same presence validation; atomic HTTP Apply's
strict decoder rejects `null` earlier. Check the resulting validation response,
no new transaction or audit log, and successful reuse of the unconsumed key
with a corrected posting. Numeric and decimal-string HTTP zero and a present
empty gRPC `Uint256` must produce a stored amount of zero. Use
`tests/e2e/business/posting_amount_required_test.go` as the routed oracle;
adapter helper tests alone do not establish the shared admission boundary.
Historical committed orders are outside this new-request check.

For a Numscript execution containing account metadata changes but no postings,
trace the `/numscripts/execute` HTTP route, service Apply response and `ledgerctl
numscripts execute` separately. The execution route returns 204 with no transaction
body; a posting-producing execution returns 201 with its transaction. The
create-transaction route requires postings and rejects a script without them
with `EMPTY_TRANSACTION`.
The CLI must present either result from the same execute command. In public
LedgerLog JSON, the `ACCOUNT_METADATA_UPDATED` data object is directly an
account-address-to-metadata map, without an `accountMetadata` wrapper. A
metadata-only execution cannot claim a transaction ID or accept a transaction reference.
Check the response discriminator rather than inferring a transaction from the
request's ExecuteNumscript action name.

For each hypothesis, identify a registered entry point, its middleware or
interceptors, the original input, the exact conversion chain, the downstream
request and the observable response. Cite the specific authoritative contract
and inspect guards and callers before asserting a violation. The API subsystem
README identifies gRPC as the primary service contract and HTTP as a compatibility
surface; that does not promise identical features, defaults or encodings.

Use `http-api.md` for response encoders and error presentation,
`protocol-compatibility.md` for the service gate, `api-comparison.md` and
`openapi.yml` for endpoint contracts, and the relevant section of `docs/ops/cli.md`
for CLI behavior. Reconcile these sources with registered routes, protobuf
presence, command flags, implementation comments and tests at the audited SHA.
A stale table is not proof of a missing route. Conflicting sources or unspecified
null/unknown-field/trailing-input policies become **questions**, not assumed bugs.

For query-name validation, enumerate actual `/v3` route registrations and each
operation's query parameters in `openapi.yml`. On every route, an unknown name
or malformed query encoding must return `400 INVALID_REQUEST` before reaching
the backend. Check the removed account `prefix` and transaction `reference`
names for the `filter` hint, and `checkpointId` for the gRPC-only pinned-read
hint. Preserve every declared query name at this boundary; value parsing has
its own route-specific contract. The unversioned ops routes are outside this
validation and retain their prior handling. Use the registered-router tests
`TestQueryParameters_RejectUnknownAtRouter`,
`TestQueryParameters_MatchOpenAPI`,
`TestQueryParameters_LeaveOpsProbesUnchanged`, and
`TestKnownQuery_AllowsDeclaredParameters` as the dynamic oracle, then inspect
the route registrations and error body when diagnosing a failure.

For Numscript source analysis, trace `POST /v3/numscripts/analyze` and
`BucketService.AnalyzeNumscript` through their query-read guards into the shared
analyser. The scope is `ledger:ReadQuery` when authentication is enabled;
configured anonymous scopes and disabled authentication remain valid. Compare
sorted external inputs and the version, syntax, feature and compile diagnostic
kind, code, message and available zero-based ranges across both transports.
Recognized source failures return diagnostics with no inputs; internal parser or
compiler failures return transport errors without an analysis payload. Prove
that neither adapter opens a ledger or mutates state.

Exercise the source budget before the Numscript parser: over 64 KiB, more than
32 `/*` openers nested deeply, and more than 32 openers in balanced pairs inside
one outer block comment. The upstream lexer retains recursive alternatives even
when pairs close, so a peak-depth-only probe is insufficient. The conservative
marker count also includes text in string literals. At HTTP, consume the entire
JSON body through the 4 MiB middleware limit; a second value or trailing junk
must reject, and an oversized body must return 413. Keep the parser's internal
grammar and runtime semantics with the scripting subsystem; this domain owns
the observable API boundary and its resource budget.

Prepared-query `LIST` page-size evidence must reach the registered HTTP execute
route and service gRPC handler. Capture downstream requests for 0, 1000, 1001
and uint32 maximum in both directions: zero selects 100, oversized values select
1000, and the response reports the effective size. Supplied HTTP query values
override the body, including empty/zero; overflowing uint32 values reject before
the backend. Preserve caller-owned inputs and unchanged `AGGREGATE_VOLUMES`
requests. This domain owns adapter normalization and response presentation;
`query-semantic-equivalence` owns executor enforcement before ID collection and
enrichment, with exact fixed-state windows and continuation. Neither claims
snapshot stability across live requests.

Establish which error tier a failure belongs to before asserting that its
presentation is wrong. The three contracts in `internal/domain` — `Classifiable`,
`Describable`, `SerializableError` — are described in the "Three Error Contract
Tiers" section of `http-api.md`. An error that declares only a kind owns no wire
reason by design: the absence of an `ErrorInfo` on gRPC, and a coarse
`errorCode` such as `INVALID_REQUEST` on HTTP, are the contract rather than a
lost identifier. A reason that is declared and then dropped, changed or
renamed across the boundary remains a defect.

A reproduction plan must name the input, entry path, guard crossed, failure point
and distinguishing observation: exact outgoing value, status, header, body,
terminal stream error or trailer. Reject helper-only states that production
validation cannot admit. For severity, use the native P0–P3 standard and actual
impact: a cosmetic schema difference cannot establish corruption or authorization
bypass. P0/P1/P2 need a concrete failure path. Every first-pass finding remains a
hypothesis until an independent challenge tries to disprove it.

The output projection need not round-trip internal types. In particular,
Default scalar LedgerLog metadata loses some protobuf type distinctions by
design; the explicit typed-metadata opt-in preserves those variants. Neither
public output is a backup/replay representation. Shared HTTP writers use the
request-scoped JSON encoder and must propagate nested options; dedicated
protojson sub-projections retain only their owning field contracts. JSON number precision must be assessed using exact
values, not a test oracle that has already rounded through `float64`.

For generated SDK evidence (EN-2685, EN-2781), bind the specification, generator and
dependency versions. Exercise actual LedgerLog and nested SystemLog decoders
with nonempty operation payloads; explicit additional properties must prevent
empty-object stripping. Reconcile the SystemLog variant fixtures with the live
LogPayload descriptor and JSON codec. Verify the actual built SDK externally:
single-log, list-log and prepared-query LOGS response decoders
must retain representative nested non-apply payloads, every current variant and
an unknown future sibling. SystemLog.payload is open while apply.log stays typed
and LedgerLog.data remains complete. Credential-safe projections remain EN-1634;
SDK field stripping is not a security boundary. The repository Go regression
and its `testdata/` inventory guard the schema and actual JSON codec. Exercise
actual prepared-query create/update serializers
with structured, nested, textual, null and omitted filters. A standalone helper
or OpenAPI lint result alone cannot establish request corruption or preservation.
For update, include an explicit `target` with an `id` filter for both LOGS and
TRANSACTIONS, an explicit ACCOUNTS zero enum, a targetless request rejected at
admission, and the HTTP target-only and filter-only errors. Check that the
adapter preserves target presence through the service request, including the
zero enum. The internal order carries the validated value. The FSM updates
target and filter together in one mutation.
The OpenAPI 3.0 filter union uses a QueryFilter reference and an inline nullable
string, without a dummy null-only object or ignored nullable `$ref` sibling.
Check `TestOpenAPISpec_NoBareObjects` for inline and component schema coverage:
opaque ledger metadata, transaction account metadata, audit/signature fields,
event sinks/statuses, signing keys and index responses explicitly allow
additional properties. Only the intentionally empty `DropAction` is exempt.
SDK metadata keys are raw inputs; direct HTTP clients encode a single segment.

For bulk SDK evidence, preserve both processing envelopes and early
errors at every rolled-up status. `BulkErrorResponse` uses non-exclusive `anyOf`
because its optional bulk error properties overlap ordinary ErrorResponse.
JWT rejection can be plain-text 401, while missing/insufficient element scopes
produce JSON 401/403. `TestHandleBulk_*Contract` validates real router responses
and can export them for `tests/sdk/bulk-contract.mjs`; the generated operation
must retain every successful, failed and aborted element's fields, 503 headers,
and default retry behavior. Typecheck `tests/sdk/bulk-idempotency.ts` and prove
the typed key emits the real header (including omission). Sequential elements
retain wire field `ik`; the batch header applies only to atomic HTTP batches
for the URL ledger. Bind the exact schema, generator configuration/version and
dependency lock. These boundary probes do not prove durable keyed replay,
atomic rollback or safe unkeyed retry; those belong to the neighboring
idempotency domain.

For Speakeasy's mixed JSON/text error limitation, apply
`tests/sdk/bulk-generation-overlay.yml` only to generation input. Keep both 401
media types in the canonical schema and verify typed JSON plus raw invalid-token
text through the generated operation, as described in `tests/sdk/README.md`.

Compare documented write scopes with both the granular route guard and default
aggregate mapping. Creation metadata remains EN-2686's separate server contract.

HTTP large-integer negotiation preserves the v2 monetary default and extends it
by type: every response `Uint256`, `BigUint` and `SignedBigInt` uses exact decimal
JSON number tokens by default and canonical strings with case-insensitive
`true`, `yes`, `y` or `1` in `Formance-Bigint-As-String`, without trimming.
Include standalone values and nonmonetary fields inside structs, maps, slices
and custom public projections. Trace shared streaming, checked, paged and bulk
writers from the request through option-aware nested codecs; dedicated protojson
projections must contain none of these types, including in nested descriptors.
Preserve null/zero/omission shapes, escaping, streaming newlines and checked
failure buffering. Concurrent mixed-header requests must remain isolated.
Ordinary integer IDs/counts, metadata and mirror counters retain their current
numeric JSON representation. CLI, protobuf, event and storage codecs
also keep their existing representations; response negotiation does not expand
request decoding. Posting input still accepts canonical unsigned decimal strings
or integer tokens within uint256; volumes retain arbitrary precision and signed
balances.

Use exact raw-token assertions at zero, 2^53 boundaries, Uint256 maximum,
arbitrary precision beyond 256 bits and negative signed values. Preserve
validation failures for invalid magnitudes and negative zero. The generated SDK
integration in `tests/sdk` exercises the 12 operations currently exposing these
types; future fields inherit the same type-based rule without a new business
classification. Bind the actual schema/generator/dependencies and prove exact
opt-in strings through generated operations. A number/string schema union or a
helper-only probe cannot prove routed SDK preservation.

## Protobuf tooling at the API boundary

The scope includes `tools/protoc-gen-reader/**`,
`tools/protoc-gen-queryfilter-validity/**` and `tools/buf-plugin-ledger/**`,
including their module inputs and fixtures. `misc/proto/buf.yaml`,
`scripts/lintproto/**` and `scripts/checkprotocolversion/**` establish the actual
lint and wire-gate wiring. Read [the protobuf tooling contract](../contributing/protobuf.md).
Tooling inclusion covers its effect on these boundary contracts; it does not
turn this domain into a general build/release audit.

For reader-backed public projections, compare the concrete input message with
the actual emitted response using descriptor-selected nested messages, bytes,
scalar lists, maps, nil entries, explicit oneofs and optional values. Establish
value/presence fidelity and whether projection changes its input independently
of the generated getter implementation. A reader is a live view rather than a
snapshot. Route general alias exposure and accepted-order mutation to
`fsm-determinism-cache-coverage`; a oneof wrapper's apparent read-only interface
alone is not proof of immutability.

For QueryFilter validity, independently enumerate descriptor arms and target
enum values and inspect raw annotations. Combine
`TestConditionKindsCoverEveryOneofArm`,
`TestTargetConditionValidityIsComplete`,
`TestConditionValidityMatchesExpectedMatrix` and
`TestNilFilterIsUnknownAndNeverValid` with routed allowed/denied target controls.
Generated enumeration completeness and agreement between two consumers of the
same table do not prove annotation fidelity. In allowed disposable generator
fixtures, remove annotations, declare both markers, reference unknown target
numbers, and add an arm/target. Observe explicit rejection or a complete
regenerated mapping. These negative generator probes are proposed evidence,
not a claim that existing tests execute them. Canonical compiler acceptance and
fixed-state result semantics remain owned by `query-semantic-equivalence`;
temporal visibility and projection alignment remain owned by
`read-consistency-projections`.

For the buf plugin, use valid/invalid fixtures and
`TestExistingTypesRetainNumbersAndReservations` to distinguish new types from
published types. Include new nested types inside an exempt parent, map entries,
imports, enum aliases and reserved numbers/names. Require exact rule IDs and
source locations through the actual plugin. Compare `existing-types.txt`
membership with its documented source revision; never expand that baseline to
silence a diagnostic. Layout lint must not force renumbering a published type.
Verify its registration independently through the scripts and buf configuration.
A passing lint result establishes initial layout only: the service wire-freeze
gate, its listed wire exceptions with their mandatory stopped upgrades, and
persisted/mixed-version compatibility have independent evidence and owners. No source proto, baseline or generated production file is changed by
this contract preparation.

## Boundaries

For index creation, verify that HTTP and gRPC preserve the optional controller
ID on ledger-scoped requests and that omission creates an ownerless index. A
bucket audit index with a non-empty controller ID must fail before proposal.
Exercise scoped index names on index routes. Check that create returns the
scoped name and that routing decodes a metadata key containing a slash
or colon exactly once. Compare point and aggregate audit index status with
local state, including a previous incarnation with a nonzero certificate.
Audit rows expose that incarnation and leave business versions at zero.

For index inspection (EN-2905), HTTP omission selects summary and preserves
the backend's page-size default of 100 for paginated modes. Accept `summary`,
`distinctValues`, its `distinct-values` alias, and `facets`. Reject explicitly
empty or unsupported modes with `400`/`INVALID_REQUEST`; reject supplied page
sizes outside 1..10000, empty/malformed values and uint32 overflow with
`400`/`INVALID_PAGE_SIZE`, including for summary. The routed
`TestHandleInspectIndex_InvalidModeRouting`, `InvalidPageSizeRouting`, and
`QueryOptionsRouting` cases use a valid metadata canonical, prove rejection
without backend invocation, and capture exact accepted modes, sizes, identity
and cursor, including omission and boundary controls. Retain canonical-ID and
builtin rejection coverage. The HTTP range alone is not evidence of a service
gRPC cap; proto3 zero is unspecified and the omitted enum selects distinct
values. Service scan policy and query correctness belong to the read path.

EN-2783 pins HTTP auth response media types and reachable write-exhaustion
declarations. Use `TestOpenAPI_NumscriptAuthentication` and
`TestOpenAPI_WriteResourceExhaustion` as registered-router oracles, including
anonymous/disabled authentication, local and reconstructed domain errors, and
the 24 non-bulk Apply paths. Require actual regenerated SDK operation fixtures
for bearer transmission and preserved failure details. Primitive plain-text
auth bodies and JSON controller bodies are different media types; a generator
limitation must be disclosed rather than hidden with an inaccurate schema.
Disk gating can clear; sequence exhaustion is permanent. Neither 429 supplies
`Retry-After`. Reads, prepared-query execution and terminal audit-sequence
failure do not establish ordinary request-level 429 reachability. Bulk envelope
corrections remain EN-2782's separate scope; authentication internals remain
excluded from this audit.

For unary peer-connection interruption (EN-2212), the observable contract is
specific: `grpcerr.Conn.Invoke` converts the exact bare grpc-go close status
only when the local connection is shut down and the caller context is live.
Check actual pool removal/replacement, caller cancellation, a peer-authored
lookalike on a live connection, and structured/unknown statuses separately.
The wrapped connection must expose the state of the connection used for
`Invoke` through `GetState()`; the production call site passes a raw
`*grpc.ClientConn`. A wrapper without that state receives reconstruction only.
The post-invocation shutdown check is
not atomic with status delivery: an identical bare peer-authored close status
received just before local closure is also normalized. Preserve the deterministic
`TestConn_ServerStatusBeforeLocalShutdown` control for this attribution limit;
do not interpret shutdown as proof of status origin.
`internal/adapter/grpcerr/conn_cancellation_test.go` provides these controls.
`tests/antithesis/workload/internal/client_transport_test.go` adds a real Ledger
commit before response loss, preserving the native retry control and separately
testing the current `NewGRPCConn` factory. Its maintenance case, a retry-forever
client, retries through the window rather than reporting the rejection, so the committed write surfaces
as the success it earned once the gate reopens. The actual
forwarded close error must satisfy the workload's ambiguity predicate, pinning
both boundaries without deriving the expected wire text from production code. The companion
`client_transport_controls_test.go` checks terminal statuses and cancellation
through that factory. These checks establish keyed recovery, not non-commit or
safe unkeyed replay; those identities remain owned by
`idempotency-retries-partial-failures`.

A service handler that ends with `Canceled` after its incoming deadline has
passed is reported as `DeadlineExceeded`; `Canceled` before that deadline, or
without one, is unchanged. grpc-go's own deadline timer cancels the handler
context and can fire before the context's deadline timer, so a forwarded call
otherwise fails with `Canceled` that no caller issued. A caller usually stops
waiting first, so check the written status with the caller stalled, as
`TestForwardedCallEndedByIncomingDeadlineIsDeadlineExceeded` does.

The broad adapter and CLI globs locate request builders, shared encoders and
existing tests. They do not authorize auditing every subsystem reachable from
those directories. Bucket, Cluster and Restore service request/response adapters
are in scope; snapshot/file transfer, restore execution, membership algorithms,
CLI self-upgrade, local credential stores and deployment orchestration are not.
Follow an outside caller only far enough to establish boundary reachability or
disprove a hypothesis, loading its routed documentation when needed.

| Neighbor or workstream | Ownership and deduplication |
| --- | --- |
| `accounting-invariants` | Owns amounts, balancing and business outcomes. This domain owns faithful conversion of supported values, without re-proving the accounting rules. |
| `idempotency-retries-partial-failures` | Owns keys, attempt identity, commit/acknowledgement ambiguity, bulk atomicity and retry safety. This domain owns error/status presentation, including the shape of bulk errors. Cancellation never proves noncommit. |
| `read-consistency-projections` | Owns consistency-mode propagation, barriers and temporal visibility under concurrent writes. This domain owns syntactic list options, stream completion and the page-token trailers (`x-next-cursor`, `x-previous-cursor`) a paged stream publishes from its page, including those a follower relays from the leader; route a lost consistency mode to the read domain. |
| `query-semantic-equivalence` | Owns predicate meaning, entity selection and pagination windows at a fixed state. This domain owns their transport input and output representation. |
| `concurrency-lifecycle-shutdown` | Owns goroutine/resource ownership and shutdown. This domain owns propagation of an existing request context and the observable stream terminal contract. |
| `raft-membership-leadership`, `process-boundary-recovery`, `persistence-restore-replay` | Own consensus, process recovery and persisted formats/restore. A Cluster/Restore RPC conversion may be in scope; the operation's safety, file transfer and recovery are excluded. |
| `operator-reconciliation-durability` | Owns operator parsing of CLI output and reconciliation consequences. Trace a CLI representation change to establish its consumer contract, but deduplicate the resulting controller failure with that domain. |
| `test-reachability-enforcement` | Owns repository-wide test wiring and vacuity. This domain must still show its own probes reach the intended adapter. |
| Proposed `configuration-startup-contracts` ([PR #1972](https://github.com/formancehq/ledger/pull/1972)) | Owns server parameter sources, defaults, startup validation and consumer wiring. This domain owns request/response behavior under the installed adapter limits, not how startup selects those limits. |
| Authentication and credentials | Authentication internals, JWT trust/audience, credential storage, rotation and redaction are excluded. Use route/interceptor guards to establish reachability without re-auditing them. The protocol-revision declaration is independently in scope. |

## Existing work to check before reporting

This is a discovery snapshot from 2026-09-10 at base
`50dc4dcdca24a61d000294e7664c4172df721d81`, not a permanent claim about PR status.
Refresh the target, open PRs and available prior audit results in the trusted
outer preparation before a later run. Pass relevant deduplication context to
the read-only worker; a provider must not launch orchestration or publish Jira.

- [EN-1980 / PR #1953](https://github.com/formancehq/ledger/pull/1953): active
  forwarded error boundary work, including lazy cursor/status behavior. Do not
  restate that implementation as a new defect.
- [EN-1790 / PR #1947](https://github.com/formancehq/ledger/pull/1947): already
  merged LedgerLog JSON alignment. Use the merged output contract, not the old
  wrapper shape; any later finding needs a distinct remaining mechanism.
- [EN-1926 / PR #1962](https://github.com/formancehq/ledger/pull/1962): active JWT
  audience validation, excluded with authentication internals.
- [PR #1963](https://github.com/formancehq/ledger/pull/1963) and
  [PR #1970](https://github.com/formancehq/ledger/pull/1970): active credential
  redaction/typed projection work, excluded from this audit campaign.
- [EN-1829 / PR #1957](https://github.com/formancehq/ledger/pull/1957) and
  [EN-1954 / PR #1952](https://github.com/formancehq/ledger/pull/1952): active
  metadata limits and mutation-RPC reshaping. Check their current scope before
  reporting a boundary-limit or endpoint mismatch.

The historical duplicate `400` mapping under `/v3/{ledgerName}/promote` is a
requalification question. Inspect raw YAML, the actual loader's behavior and
client/schema consequences, then history and active work. Do not label it a
confirmed runtime defect or fix it as part of preparing this manifest.

Use stable ids `api-boundary-contracts/<root-cause-name>` and deduplicate by the
mechanism and required correction, not by transport or symptom. Where ownership
belongs elsewhere, record the handoff/overlap without publishing a second
finding. If backlog/history is unavailable, state that deduplication limitation;
do not claim it was checked.

## Validation and later execution

`TestAPIBoundaryManifestContract` uses the actual launcher's manifest validation
in a deliberately dirty disposable fixture. It must reach the clean-HEAD gate,
then stop before any provider runs; a malformed manifest must fail earlier.
The same test checks that scope globs match files and related documents exist.
It validates the manifest contract, not product correctness.

A later authorized campaign runs `bash scripts/ai-audit api-boundary-contracts`
at a clean exact HEAD, followed separately by
`bash scripts/ai-audit-challenge <audit-result>` at that same HEAD. Jira handling
and reproducer/product changes remain separate authorized work. Dynamic checks
in this manifest are proposals: record which actually ran and their limitations.
Use existing disposable fixtures and the pinned validation/cache workflow, with
no live user services or cleanup of another task's artifacts.

## Atomic creation metadata (EN-2686)

Initial creation metadata is one CreateLedger operation, returned by default in the HTTP 201 ledger envelope; supported scalar values retain exact integer precision, HTTP null entries are omitted, and schema declarations govern query indexing rather than write acceptance.

Does initial metadata survive HTTP decoding, the service request and order unchanged, including integers beyond JSON float precision, omitted/null inputs and a schema type mismatch? Do malformed keys/scalars reject before any ledger is created?

See [the creation contract](../architecture/subsystems/api/atomic-ledger-creation.md) for the authorized semantics and regression evidence. Treat HTTP response/forwarding, actual FSM readback, keyed replay, second complete checkpoint after a meaningful mutation, and primary-projection tampering as separate evidence oracles; a helper-only test does not prove every boundary.

## HTTP event sink mutations

Trace POST and DELETE under `/v3/_/events-sinks` through the registered
`ledger:WriteOps` route guards and unsigned Apply requests. POST accepts a
direct protobuf JSON configuration with a name and one sink variant; verify
full-body limits, strict JSON decoding and field preservation for all five
variants. Its default acknowledgement includes only the committed name; compact mode
returns only the global sequence. GET retains
its existing envelope and config/status shape. DELETE decodes the path segment
once and forwards optional `controllerId` exactly as a gRPC removal
precondition. An omitted identity remains unconditional removal. Check
not-found, duplicate-name, batch-size and controller-mismatch status/reason
presentation with local and forwarded errors. Handler tests and the route-scope
exhaustiveness probes establish conversion and authorization; HTTP sink E2E
tests establish committed lifecycle outcomes. Retained-key replay belongs to
`idempotency-retries-partial-failures`; verify header transmission here without
inventing a new retry identity or an external-delivery guarantee.

## LedgerInfo wire and SDK oracle (EN-2780)

Require camelCase keys, short explicit enum defaults, typed metadata/schema, REST
segment discriminators and unconstrained null, RFC3339 timestamps, and populated
mirror state/counters at zero. Counter wire values are unsigned JSON numbers
with OpenAPI integer/uint64, covering `0..18446744073709551615`; clients must
use lossless integer parsing above 2^53. Exercise actual generated list/get
operations with >2^53 and uint64 maximum, alongside schema validation and the
codec/routed HTTP fixtures. Read mirror schemas are nested, while flat create
fixtures must still be accepted. Rewrite-rule read models must expose CEL
`valueExpr` on transaction and account metadata actions across all supported
scopes, accept protojson's omitted empty replacements (both rewrite-address and
account-metadata replacement entries), and preserve explicit empty literal
oneofs. Get/list fixtures in `internal/adapter/http/testdata/ledger_info_rewrite_*`
are shared routed-response and generated SDK operation inputs. Marshal failure must return sanitized 500 before
headers. The confidentiality oracle belongs to sensitive-data-exposure-boundaries.
See [LedgerInfo](../architecture/subsystems/api/ledger-info.md).

## Cluster node identities

Cluster state projections, targeted peer requests, per-node enrichment,
leadership transfer and primary/secondary store-metrics targets must preserve
uint64 IDs, including colliding low 32 bits
(`1` and `4294967297`). Verify the real Node.GetClusterState projection against
nested Raft status and capture actual adapter and Cobra RPC targets. Include
small-ID controls, uint64 maximum, and pre-dial rejection of invalid, zero or
overflowing transfer arguments. Metrics target zero remains local; unknown
targets must not fall back to a colliding low-ID peer. Capture both metrics RPCs
through Cobra and the forwarding adapter, including uint64 maximum. The six
original cluster fields and two metrics target fields retain names,
numbers and unsigned-varint encoding without a parallel compatibility field.
This domain owns projection, parsing and routing fidelity; election correctness
and member persistence remain in raft-membership-leadership. Varint decoding
alone does not establish full-range support in old uint32 readers. Require the
client/server rollout limitation documented in the service protocol contract.

## CLI posting amount boundaries

`TestTransactionsCreatePostingAmounts` exercises the registered transaction
creation command against a local gRPC Apply fixture. Cover colored and uncolored
postings with negative one, zero, a positive control, uint256 maximum and 2^256.
Invalid amounts must return ordinary errors without constructor panic or Apply,
even after an earlier valid posting; accepted amounts must reach Apply exactly.
The zero flag value remains accepted by the CLI parser.

On Linux and macOS, `TestTransactionsCreateInteractiveAmount` drives the actual
command through a pseudoterminal and checks overflowing input is rejected before
Apply, alongside the existing negative and zero rejection. Terminal readiness
is observed rather than inferred from a delay. These are CLI input-contract
oracles; they do not claim server accounting or committed-state coverage.

## Opaque page-token boundary

Include `pkg/pagecursor/**` for token parsing and wire representation. Derive
base64url JSON fixtures independently of `Encode`, covering absent tokens,
explicit first-page links, string keys, uint64 maximum/overflow, malformed
base64/JSON, unknown fields, null/wrong field types and trailing data. Round-trip
agreement alone cannot detect a shared encoding/decoding mistake. Trace invalid
tokens through the real query and adapter validation boundary and assert its
established error/status contract. Empty links and an encoded first-page token
have different meanings. Fixed-state windows and link traversal belong to
`query-semantic-equivalence`; temporal consistency belongs to
`read-consistency-projections`. Do not invent a token authenticity or retained
snapshot guarantee.

## HTTP signed transaction boundary

Trace the supported signed operations through their actual route registrations,
wrapper middleware, ordinary HTTP conversion and backend Apply. The media type
is `application/json`, including MIME parameters; presence of any key ID,
signature or algorithm header (even empty) activates the wrapper with required fields `request` and
standard-base64 `payload`. Without any signing header, retain ordinary unsigned REST
decoding. OpenAPI uses anyOf for overlapping ordinary and signed schemas; runtime
headers choose the representation. DELETE transaction metadata uses request:null.
The adapter assembles the existing `SignedApplyBatch` from that payload and the
`Formance-Signing-Key-Id` / `Formance-Signature` headers. Require both headers
exactly once, nonempty. The optional `Formance-Signature-Algorithm` header is
absent or `0` for Ed25519; its malformed, repeated or unsupported values reject
400. Validate signature length for the selected algorithm (64 bytes for Ed25519).
Unsupported business routes reject any signing header with 415; any signing header
with a non-JSON or missing content type also rejects with 415. No signing
attempt may silently become unsigned. Compare the complete decoded protobuf batch with the
URL/body/header-derived batch, including order/count, oneofs, typed values,
skippable reasons and batch identity, before forwarding the original bytes.
Noncanonical but equivalent protobuf encodings must not require reserialization.
Follow the same `SignedApplyBatch` through `ApplyRequest.signed`, admission's
`resolveBatch`, `Proposal.signature` and `AuditEntry.signature` as gRPC. Require
no alternate HTTP proof type, admission verifier or persisted field.
Signed bulk is nonempty and atomic-only; its header key wins over ignored `ik`.

Require distinct routed controls for malformed envelopes, missing/empty/repeated
required signing headers, malformed/repeated/unsupported algorithm headers,
invalid base64 or signature length 400, mismatch 403,
missing mandatory signatures 401, invalid/unknown/revoked keys 403 and preserved
legacy optional unsigned JSON. Check the 4 MiB limit over the entire wrapper,
including base64 and duplicate command data. Processing 401/403 must survive
continueOnFailure while retaining every element result. Dedicated forwarded
signing ErrorInfo uses domain `ledger.signing` and reason/status pairs
MISSING_SIGNATURE/Unauthenticated or INVALID_SIGNATURE and
UNKNOWN_KEY_ID/PermissionDenied; preserve original gRPC status/message. Only
validated pairs gain classifiable 401/403 handling, and the public HTTP
`errorCode` is that reason, identical for local and forwarded refusals and in
bulk elements. Bare/foreign auth errors retain 500. Probe wrong
domains, reasons and statuses separately from a real signature rejection.

This domain owns conversion, exact-byte forwarding, media/schema/error
presentation and wrapper budget. The authentication domain owns unchanged JWT
scopes and caller attribution; admission owns Ed25519 verification and key
lifecycle, and persistence/replay domains retain their existing boundaries.
Request signing adds no HTTP response authenticity. See
[the HTTP contract](../architecture/subsystems/api/http-api.md#signed-mutation-requests)
and [client recipe](../../ops/signing.md#http-request-signing). No audit execution
is authorized by this contract update.

## Atomic HTTP Apply

POST /v3/_/apply decodes a nonempty requests object using strict canonical camelCase protobuf command fields, exact HTTP bigint/timestamp scalars and typed metadata; it rejects unknown/duplicate/null fields and body keys. All current Request and LedgerAction arms must have accurate OpenAPI input schemas. In RC.7, a nested Script accepts plain and vars and rejects the removed contentHash as an unknown field before backend dispatch. One Idempotency-Key header and signed full-batch equality preserve ordered intent. The adapter invokes the service Apply handler once, retaining checkpoint readiness and response signing, then emits checked public logs with bigint options and created-ledger identity/metadata. An addEventsSink log or a created-ledger log with a mirror source uses a detached credential-redacted configuration and omits its original signature envelope, whose payload contains credentials; the committed log remains unchanged. Existing bulk contracts remain unchanged.

Can any atomic HTTP request arm or nested action lose a field/type, accept an alias/duplicate/null or body key, bypass the byte/depth/count limits, split dispatch, bypass service readiness, expose sink or mirror credentials, strip configuration logs or response signatures outside the sink and mirror-ledger creation exceptions, or silently round bigint values? Does OpenAPI enumerate the actual command graph instead of reusing incompatible public JSON projections?

Exercise every Request and LedgerAction variant against the strict codec, then registered-router and real service fixtures for mixed cross-ledger/configuration commands, signed equality, header identity, exact scalar values, all bounds and checked response failures. Reconcile descriptor fields/unions with OpenAPI; compare actual full public logs including ledger creation id/metadata and nested bigint options. For addEventsSink and mirror-ledger creation, assert detached redaction, no signature payload, and unchanged original log. Distinguish helper decoding, routed dispatch and durable rollback evidence.

See [the HTTP contract](../architecture/subsystems/api/http-api.md#atomic-http-apply).
API boundary owns conversion/output fidelity; authentication owns scopes and
caller capture; idempotency owns durable atomicity and retry identity; signed
response integrity owns the returned cryptographic proof. Deduplicate by the
mechanism that must change, not by the number of affected operations.


## Compact HTTP write acknowledgements

Trace `skipResponse` through the eight registered routes listed in the
[HTTP contract](../architecture/subsystems/api/http-api.md#compact-write-acknowledgements).
Require a single exact lowercase `true` or `false`; empty, repeated or other
values reject with 400 before Apply. Omission/false keeps existing bodies and
all auth, no-content and error paths. Single compact success stays 201 with
only `data.sequence`: the global uint64 JSON number, distinct from transaction
and ledger-local IDs, unaffected by bigint negotiation and without a signature
or signed-log receipt. Bulk compact success retains `responseType`/`logID`, adds
sequence and omits ordinary data; skips retain complete diagnostics. Errors and
aborts have no success sequence. Preserve sequential/atomic status rollup,
processing-error envelopes, `Retry-After` and empty `{}`.

Use actual NewHandler/ServeHTTP responses and operation schemas for all modes,
invalid options and auth controls. Capture unchanged downstream Apply arguments
and verify full source logs are unmodified, including missing/wrong-kind result
guards and local/forwarded boundaries. Preserve signed gRPC controls. Compare
global/local IDs and exact uint64-max wire tokens with an integer-aware oracle.
Generated SDK operation probes must preserve the compact shape and every
skip/error field, independently compare decoded sequence with the raw token,
and detect and disclose any consumer numeric precision limit. The pinned
TypeScript number decoder is not lossless above 2^53; full-range consumers
require lossless JSON decoding or the raw token.
Bind schema, generator and dependencies. Schema/helper-only success is not SDK
evidence. Test retained-key mode toggles at a real replay seam where available;
mocked responses establish presentation only, not durable identity or rollback.
Retry correctness remains owned by `idempotency-retries-partial-failures`.

Older nodes reject the new name; rollout must finish on HTTP-serving nodes
before clients opt in. Savings are limited to final HTTP bytes/serialization;
full internal logs, forwarded gRPC signing and Raft/audit work remain. No
persisted migration or protocol revision change follows from this projection.

## Account balance filters

Balance field parity covers `balance[USD/2]` and `balance[USD/2,BLUE]`, exact signed bounds outside int64, parameter discovery, complementary-bound formatting roundtrips and rejection on non-account targets. A missing cell does not match a range; inequality desugars to two ranges rather than logical complement. Preserve the distinction from NOT equality. Evidence starts in `internal/pkg/filterexpr/balance_test.go`, `parity_test.go` and `internal/proto/commonpb/query_filter_balance_test.go`.

## Ledger list filter boundary

Trace optional `filter` on registered `GET /v3/` through the shared dual-format
decoder and LEDGERS target gate into `ListLedgers.options.filter`. Capture the
same structured filter through the service client, server and forwarding path.
Omission preserves existing listing defaults. The boundary accepts textual
`name == "customer"` / `name contains "customer"` and structured `$match` /
`$contains` with string operands; `%`, `_` and `:` stay literal and matching is
case-sensitive. Preserve supported raw metadata operand types and boolean trees.
Reject unsupported operators, targets and parameters through the established
filter error boundary, before backend invocation when decoding rejects them.
See [ledger list filters](../architecture/subsystems/read-path/query-filter.md#8-ledger-list-filters).

Use real router and service adapter fixtures with exact captured downstream
requests. Reconcile OpenAPI's declared query name and filter shape with actual
parsing. Include omitted/text/JSON/protobuf controls, quoted type distinctions,
empty substrings, malformed forms and forward/backward pagination controls.
Clients resend the same filter and reverse option with page tokens, which carry
position and direction only. Engine acceptance and exact selection before
pagination belong to query-semantic-equivalence. Snapshot selection and metadata
read-error propagation belong to read-consistency-projections. This maintenance
adds proposed evidence, not a claim that those checks ran.
