# HTTP API

## Overview

Ledger v3 exposes two types of APIs:

1. **HTTP REST API**: Public API for clients (documented here)
2. **gRPC API**: Inter-node communication and programmatic API (see [gRPC API](grpc-api.md))

## HTTP server lifecycle

The run command registers SIGINT and SIGTERM handling before starting the service
lifecycle. Termination requests shutdown through Fx, which retains the request
until startup finishes and the service runner enters its bounded shutdown path.
The startup context remains live when a signal arrives immediately after readiness,
so an in-flight startup hook completes before graceful draining begins.

Normal and restore mode supervise the HTTP endpoint through the bootstrap
lifecycle. Listener bind errors fail startup synchronously. An unexpected
`http.Server.Serve` error requests application shutdown and is returned during
cleanup, causing the service runner to exit unsuccessfully. Normal shutdown
ignores `http.ErrServerClosed` and drains active requests within the stop context.
If that context expires, the endpoint cancels every active request, force-closes
its connections to interrupt network I/O, and joins the request handlers before
returning the context error. Handlers must honor request cancellation; endpoint
shutdown does not return while an owned handler is still running.
Temporary accept errors remain subject to the standard HTTP server retry policy.
The endpoint retains its 10-second header read timeout and 120-second idle timeout.

## HTTP REST API

### Explicit metadata values

HTTP metadata writes accept the existing scalar JSON values by default. A
client that needs to retain the gRPC `MetadataValue` variant can supply an
object for each value using the protobuf JSON oneof shape shared with atomic
Apply: `{"stringValue":"42"}`, `{"intValue":"42"}`,
`{"uintValue":"42"}`, `{"datetimeValue":"1577836800000000"}`,
`{"boolValue":true}`, or `{"nullValue":{"original":"unparseable"}}`.
Integer and datetime variants use decimal strings so clients retain all 64
bits; datetime values are microseconds since the Unix epoch. The empty object
`{}` is a present protobuf value with no oneof variant, distinct from a typed
null, an omitted key, and deletion. Unknown or malformed variants return 400.

The same input form applies to ledger, account and transaction metadata saves,
ledger creation, transaction creation and revert, and bulk actions. A plain
JSON `null` retains the existing omission behavior on writes; an absent key is
also omitted. A typed null is an actual metadata value carrying its `original`
string. Explicit deletion still uses the dedicated DELETE operation.

Responses remain scalar JSON unless the caller sends
`Accept: application/vnd.formance.typed-metadata+json`. The media type may
appear in an Accept list with parameters and positive quality. When ordinary
JSON has a higher quality, it remains selected.
Wildcard ranges contribute to ordinary JSON's effective quality, with an exact
range taking precedence over `application/*` and `*/*`; a wildcard alone does
not opt in to typed metadata. Metadata values in account, transaction, ledger,
log and mutation responses use the explicit objects above. Other response
fields retain their existing JSON shape. The response Content-Type echoes the
selected media type.
This changes only the HTTP adapter's JSON projection; gRPC, Raft, audit and
persisted representations are unchanged, and the service protocol revision
remains 40.

`POST /v3/numscripts/analyze` accepts JSON `{ "source": "...", "version": "v1" }`
under query-read authorization. A valid source returns its sorted external
inputs; invalid source or version returns typed diagnostics in a 200 response.
The operation is independent of ledger state. See the
[scripting contract](../scripting/numscript-library.md#read-only-source-analysis).

`POST /v3/{ledgerName}/transactions` accepts explicit postings or a Numscript
that produces postings. `POST /v3/{ledgerName}/numscripts/execute` accepts an
inline or saved Numscript with an optional transaction reference. A reference
requires postings. A metadata-only result returns `METADATA_ONLY_REFERENCE` if
the reference passes length and uniqueness checks first. The endpoint returns 201 with
the created transaction when the script produces postings, or 204 when it only
updates account metadata. Both routes use the same Apply admission and audit
path; the Numscript execution is a distinct `LedgerAction` on the gRPC Apply RPC.

### Base URL

By default: `http://localhost:9000`

### API Versioning

All business routes are served under the `/v3/` prefix. Ops routes (`/health`, `/livez`, `/readyz`, `/clusterz`, `/_info`, `/debug/pprof/`) are unversioned and served at the root.

### Query parameter validation

Each `/v3` route accepts only the query parameter names declared for that
operation in `openapi.yml`. An unknown name, including a misspelling or a
retired option, returns HTTP 400 with `errorCode: "INVALID_REQUEST"` before
the operation executes. The error names the rejected parameter. Malformed
query encoding also returns 400. Unversioned ops routes retain their existing
query handling; this validation applies to business routes under `/v3`.

For migration from older APIs, use `filter` instead of the removed `prefix`
parameter on account lists or `reference` parameter on transaction lists.
Checkpoint-pinned reads are available through gRPC `ReadOptions.checkpoint_id`;
`checkpointId` is not an HTTP query parameter, including on account, stats and
audit reads. Sending it returns 400 rather than silently reading live data.

This changes the response for requests that previously included ignored query
parameters. Clients must remove unsupported parameters or use the documented
replacement before upgrading to a server with this validation.

### Encoded metadata keys

Metadata DELETE routes (account, transaction and ledger) and metadata-schema
PUT/DELETE routes accept a metadata key as one URL path segment. Encode a slash
inside the key as `%2F`: a key saved through JSON as `formance.com/reviewed` is
addressed as `formance.com%2Freviewed`. JSON keys are not URL-decoded.

Path parameters are decoded exactly once overall. Chi uses `URL.RawPath` when
present, so the adapter unescapes that captured segment; otherwise Chi uses
`URL.Path`, already decoded by Go. The same extraction rule applies to canonical
index IDs. Double encoding (`formance.com%252Freviewed`) retains a literal
`%2F` in the key and cannot select `formance.com/reviewed`. Metadata admission
rejects percent-containing keys, including literal malformed escape sequences,
with HTTP 400. A raw malformed URL escape is rejected by Go's HTTP parser.

SDK callers supply the raw key, for example `formance.com/reviewed`, and let
the SDK encode the path segment. Passing a pre-encoded key to an SDK produces
double encoding and is rejected. Direct HTTP clients encode the raw key as one
path segment themselves.

### Encoded path identifiers

The single-decoding rule also applies to every free-form identifier carried in
a path segment: ledger names, account addresses (`GET /accounts/{address}` and the account
metadata POST/DELETE routes), numscript names, prepared-query names,
account-type names and events sink names. The adapter extracts them with
`requirePathParameter`, never with a raw `chi.URLParam`. For example,
`users%3Aa` and `%75sers:a` both select the account `users:a`. Without this
decoding, an encoded address would read an empty account with HTTP 200, or be
rejected by admission on metadata writes. A double-encoded `users%253Aa`
selects the literal `users%3Aa`, which is not a valid account address.
Similarly, `test%3Aledger` selects the ledger named `test:ledger`, while
`test%253Aledger` is rejected because the decoded name still contains `%`.

### Prepared-query bodies and parameters

Create, update, and execute consume the complete HTTP body before making a
backend call. A supplied body must contain one JSON value followed only by
whitespace. An empty execute body is allowed. The entire body counts toward the
4 MiB limit, including trailing whitespace or invalid trailing data.

Execute parameters accept strings, booleans and exact JSON integers within the signed 64-bit minimum to
unsigned 64-bit maximum range; the filter type can further narrow that range.
Use a decimal string if the client cannot represent the integer exactly.
Supplying `null` yields `400 INVALID_PARAMETERS`; use an explicit empty string
when the filter is intended to match one.

### Ledger information

See [LedgerInfo read contract](ledger-info.md) for camelCase properties, explicit
defaults, numeric mirror counters, separate creation/read configuration
schemas and credential-safe responses.

### Authentication

Saving or deleting ledger, account or transaction metadata, and setting or
removing metadata field types, requires the granular `ledger:WriteMetadata`
scope. The aggregate `ledger:write` grants it under the default mapping;
custom mappings can differ.

The server supports optional JWT/OIDC authentication with scope-based authorization.
When enabled via `--auth-enabled`, a supplied Bearer token is validated. Requests
without a token use configured anonymous scopes and can succeed when those scopes
permit the operation. Authentication-disabled mode bypasses credential and scope
checks. See [Authentication Guide](../../../../ops/authentication.md) for configuration details.

Numscript library reads require `ledger:ReadLedger`; saving a version requires
`ledger:WriteLedger`. All five operations declare optional `BearerAuth` and their
401/403 responses. Missing credentials with insufficient anonymous scopes and
invalid tokens return 401; a valid token lacking the required scope returns 403.
These middleware failures use `text/plain; charset=utf-8`. The response wrapper
preserves explicitly selected media types; it must not relabel plain-text denials
as JSON. Controller/domain authorization failures can instead use JSON
`ErrorResponse`, so the reusable auth responses describe both media types.

#### The route-to-scope contract is pinned by a test

`NewHandler` (`internal/adapter/http/handler.go`) expresses the scope a route requires **only** by
which `RequireScope(...)` `Group`/`Route` block lexically encloses the route's line. Nothing in the
router records that decision, so moving a route between two adjacent groups is a one-line diff that
silently changes its authorization.

`internal/adapter/http/route_scope_exhaustiveness_test.go` is what makes that binding a checked
contract. It holds a declared table of every `(method, pattern)` the router registers and the granular
scope each one requires, and it enforces the table two ways:

- **Reconciliation** against `chi.Walk`, in both directions — a route with no table row fails ("no
  scope decision"), and a table row matching no route fails ("stale row"). This is what stops a new
  route under the `/v3/_/…` subtree from silently inheriting `ledger:ReadOps`.
- **End-to-end probes** — for each guarded route, a token carrying the declared scope must be
  admitted, and a token carrying **every** other granular scope must be refused with 403. That proves
  exactly one scope opens each route.

Bulk and atomic Apply are explicit dynamic-scope entries: they check every
operation with `RequiredScopeForRequest` rather than declaring one fixed route
scope. Their routed tests must prove mixed-batch denial before dispatch and
per-operation authorized controls.

**When you add a route, add its table row.** The test names the route and tells you what to add.

Two properties of this test are load-bearing and easy to break by "simplifying" it:

- **The middleware chain is not a usable oracle for the scope.** `chi.Walk` hands you the middleware
  slice, but `With(mw).Route(prefix, …)` attaches the middleware to the sub-mux's *handler* rather
  than to `Middlewares()`, so `GET /v3/_/signing-keys` reports no `RequireScope` while returning 401 to a
  tokenless request. All `RequireScope` closures also share one code pointer, so reflection cannot
  tell them apart. Only a real request through `ServeHTTP` reveals the scope.
- **Probes use granular scopes only, never the aggregate `ledger:read`.** The aggregate expands to
  both `ledger:ReadLedger` and `ledger:ReadOps`, which is precisely what hid the EN-1508 drift from
  every caller not using granular scopes.

The same asymmetry noted above has a second consequence worth knowing: because a `Route` sub-mux
refuses before routing the remainder of the path, `chi.Context.RoutePattern()` is only complete once
the request reaches the endpoint — so the test asserts the matched pattern on admitted probes only.

The gRPC analogue is `internal/adapter/auth/request_scope_exhaustiveness_test.go`, which gives the
same guarantee for the `Request` oneof.

### Read consistency

Every `/v3` route accepts an optional `X-Consistency` request header, the HTTP
twin of the gRPC `x-consistency` metadata. Both transports store the selector
in the request context (`internal/query/consistency.go`), and
`RoutedController.readCtrl` is the single place that routes on it:

- absent, empty or `linearizable` (the default): ReadIndex barrier plus local
  `WaitForApplied`, with the usual leader fallback for a syncing follower;
- `stale`: read the receiving node's local store directly. No ReadIndex, no
  `WaitForApplied` and **no forwarding**, so the answer reflects that node's own
  state and may lag the leader. Projection alignment still applies: a read that
  consults an index or the audit projection waits for that local projection to
  reach the fixed main-store horizon (`AlignedIndexSnapshot`), up to the
  caller's deadline. A caller that addresses a specific node directly (not
  through a load balancer, since no response header names the serving node)
  can gate on that node's `last_persisted_index` (gRPC
  `ClusterService.GetClusterState{node_id}`) to know how far it has caught up.

Matching ignores case and surrounding whitespace. A valid level has no effect
on writes. The transports differ on invalid input on purpose. HTTP rejects an
unknown value (including the `leader` selector EN-1946 removed), a repeated
header, or a comma-joined value with `400 INVALID_REQUEST` on every `/v3` route,
writes included, and never calls the backend. gRPC keeps its existing
contract: it silently ignores an unknown value and uses only the first metadata
value. Ops routes (`/health`, `/readyz`, `/clusterz`, …) do not parse the
header. `TestReadConsistency_InstalledOnEveryBusinessRoute` requires the
middleware on every `/v3` route and forbids it on ops routes.

### Signed mutation requests

The transaction create, Numscript execute, revert, metadata-save,
metadata-delete, atomic bulk and atomic Apply routes use `application/json`
for signed and ordinary unsigned bodies;
MIME parameters are accepted. The presence of either `Formance-Signing-Key-Id`
or `Formance-Signature`, even if empty, selects the signed wrapper. When
neither header is present, the ordinary unsigned REST body is used.
The JSON envelope has required `request` (the ordinary
body, or explicit null for transaction metadata DELETE) and `payload`
(standard-base64 exact serialized protobuf batch). The `Formance-Signing-Key-Id`
and `Formance-Signature` headers supply the key ID and standard-base64 Ed25519
signature; the adapter assembles the existing `SignedApplyBatch`. Both headers
are required exactly once with nonempty values, and the decoded signature must
be 64 bytes. Other business routes reject either signing header with 415;
signing headers with a non-JSON or missing content type also return 415,
preventing unsigned fallback. The supporting route registrations install
wrapper decoding before their ordinary query-name validation; unsupported routes
reject signing headers in that validation boundary. Header presence cannot grant
signing support to other operations. OpenAPI uses `anyOf` for the ordinary body
and signed wrapper under `application/json`: generic object schemas can overlap,
while runtime header presence determines which decoder applies. Unsigned metadata
DELETE remains bodyless; the optional JSON body describes the wrapper required
when either signing header is supplied.

The adapter constructs the ordinary `ApplyBatch` from the URL, decoded request
and `Idempotency-Key`, decodes the supplied payload as untrusted protobuf, and
requires `proto.Equal` over the full batch. Count, order, nested oneofs, typed
metadata, all command fields, skippable reasons and the batch key must match.
It then passes the original signed envelope unchanged into backend Apply and
admission, which verifies the registered Ed25519 key over the original bytes.
Equivalent protobuf encodings are valid; the server does not regenerate the
signed bytes. Both transports use `SignedApplyBatch` through `ApplyRequest.signed`,
`resolveBatch`, `Proposal.signature` and `AuditEntry.signature`; there is no
HTTP-specific persisted proof. This preserves ordinary decoding/defaults and JWT
scope checks.
Ignored JSON, response presentation and JWT claims are outside the batch proof.

Malformed envelopes, missing/empty/repeated signing headers, invalid base64 and
invalid signature length are 400; semantic mismatch is 403 `INVALID_SIGNATURE`.
Ordinary unsigned requests with mandatory signing produce 401
`MISSING_SIGNATURE`; invalid signatures produce 403 `INVALID_SIGNATURE` and
unknown/revoked keys 403 `UNKNOWN_KEY_ID`. The `errorMessage` stays the generic
`unauthenticated` or `permission denied`. Local signature sentinels and
reconstructed typed signing failures share this mapping through
`grpcerr.SigningReason`, in single responses and bulk elements alike. Forwarded
signature errors retain their existing gRPC status/message and add
`google.rpc.ErrorInfo` in domain `ledger.signing`, with reason
`MISSING_SIGNATURE`, `INVALID_SIGNATURE` or `UNKNOWN_KEY_ID`. Only correctly
paired signing domain/reason/status details reconstruct a classifiable signing
failure, which keeps that reason as its HTTP `errorCode` and the original
`GRPCStatus`. Bare or foreign gRPC auth errors retain the
existing 500 cluster-secret failure contract. Signing does not broaden generic
Unauthenticated/PermissionDenied handling or weaken JWT/peer trust boundaries.

Signed bulk requires a nonempty array and `atomic=true`; otherwise it returns
400. Its batch identity is the header key, and per-element `ik` remains ignored.
`continueOnFailure` never suppresses 401/403, including missing/invalid signing;
processing responses preserve every element result. Legacy unsigned sequential
and empty-bulk behavior remains available with ordinary JSON.

The existing 4 MiB body budget includes all wrapper bytes, base64 expansion,
duplicated command data and trailing whitespace. Decode/compare/copy costs are
O(request bytes) transient work; no new store reads, proposal effects, persisted
formats or migrations are introduced. Protocol revision stays 40. Upgrade
receiving HTTP nodes before clients send signing headers. Retained, empty
and expired idempotency keys keep their existing replay behavior. HTTP request
signing does not authenticate responses. See the
[operational client recipe](../../../../ops/signing.md#http-request-signing) and
[admission signing contract](../admission/signing.md#http-transaction-signing-boundary).

### Optional transaction revert body

`POST /v3/{ledgerName}/transactions/{transactionId}/revert` accepts an absent
or empty body. When supplied, the JSON body carries `force`, `atEffectiveDate`
and `metadata`, independently of HTTP framing: a chunked request is decoded
even though its content length is unknown. The complete body is read through
the 4 MiB limit before decoding a single JSON document. Only a zero-byte body
uses default options. Malformed or truncated JSON, extra JSON values and
trailing non-whitespace return `400 INVALID_REQUEST` before submitting Apply.
Trailing JSON whitespace is allowed, but counts towards the limit; exceeding
it returns `413 BODY_TOO_LARGE`, including when only the suffix is oversized.

### Response Format

Prepared-query execution decodes each JSON parameter before calling the read
backend. Strings and booleans retain their types. Negative integral values map
to signed 64-bit values; zero and positive integral values map to unsigned 64-bit values.
The adapter parses the decimal lexeme exactly, including values above 2^53.
Integral decimal and exponent spellings are accepted; fractions, overflow,
and null values return `400 INVALID_PARAMETERS`. Clients must serialize large
integers without losing precision before sending the request. No persisted or
Raft format changes.

#### Large integers and the string opt-in

Every HTTP response value represented by `commonpb.Uint256`, `commonpb.BigUint`
or `commonpb.SignedBigInt` uses decimal JSON number tokens by default, regardless
of its business meaning. This includes posting amounts, volume input/output and
signed balances and preserves their Ledger v2 defaults. JSON has no separate
bigint scalar type. Clients needing exact values above JavaScript's safe-integer range should send:

```http
Formance-Bigint-As-String: true
```

Case-insensitive `true`, `yes`, `y` and `1` enable canonical decimal strings;
omission and every other value retain numbers. Whitespace is not trimmed, as
in v2. The choice belongs to one response and never changes shared messages or
process-global state. It applies to transaction create/get/list/revert, account
get/list, aggregate volumes (including groups), transaction-analysis volume
statistics (total, integer average, minimum and maximum), bulk results (including successful
entries beside failures), ledger-log lists, system-log get, and prepared-query
account/transaction/log cursors and aggregate results. Nested post-commit volumes
follow the same choice. The contract is type-based: future nonmonetary fields
using these three types inherit it, including inside structs, maps, slices and
custom public projections. Ordinary integer IDs/counts, typed metadata and
timestamps retain their existing representation. Mirror counters are JSON
numbers and require lossless integer parsing above JavaScript's safe-integer
range.

Posting request amounts accept integer tokens and canonical unsigned decimal
strings independently of the response header. Both forms are bounded by
`0..2^256-1`; negatives, fractions, exponents, hexadecimal, overflow and
noncanonical quoted forms (including leading zeros) are rejected. Volume
input/output use arbitrary-precision non-negative integers; balances may be
negative. The opt-in does not narrow these existing volume bounds.

Shared HTTP response writers select scoped `encoding/json/v2` marshalers for
Uint256, BigUint and SignedBigInt from the request. Handler authors do not select
a monetary writer. Option-aware nested codecs share existing public projections
with legacy MarshalJSON callers and forward the options to nested values; opaque
custom serializers must not hide negotiated values behind pre-encoded JSON.
Dedicated protojson projections retain protobuf JSON conventions and must not
contain these three types. Input decoding retains Sonic. CLI/event JSON,
protobuf wire/storage formats, signatures and audit/idempotency semantics are
unchanged. Checked responses still buffer before success headers; streaming
responses retain their trailing newline and existing failure boundary.

The generated TypeScript SDK exposes the header as `formanceBigintAsString`
on every affected operation and large-integer fields as number-or-string unions:

```typescript
const response = await sdk.transactions.createTransaction({
  ledgerName: "ledger1",
  formanceBigintAsString: "true",
  body: {
    postings: [{ source: "world", destination: "bank", asset: "USD",
      amount: "123456789012345678901234567890" }],
  },
});
// Keep the returned string, or convert it directly with BigInt(amount).
// Do not pass it through Number(). Set the header on each affected operation.
```

Run `nix develop .#sdk --command just test-sdk-bigint` for regenerated SDK integration against the real HTTP
router; see `tests/sdk/README.md`. Generation requires Speakeasy authentication.

#### Success

```json
{
  "data": { ... }
}
```

#### Compact write acknowledgements

HTTP ingestion clients can select `skipResponse=true` on these operations:

| Method | Path |
| --- | --- |
| POST | `/v3/{ledgerName}/transactions` |
| POST | `/v3/{ledgerName}/transactions/{transactionId}/revert` |
| POST | `/v3/{ledgerName}/bulk` |
| POST | `/v3/{ledgerName}` |
| POST | `/v3/{ledgerName}/promote` |
| PUT | `/v3/{ledgerName}/numscripts/{name}` |
| POST | `/v3/_/events-sinks` |
| POST | `/v3/{ledgerName}/indexes` |

Supply exactly one lowercase `true` or `false`. Omission and `false` preserve
existing bodies. Empty, repeated, uppercase, whitespace-padded and other values
return `400 INVALID_REQUEST` before backend execution. Other routes retain
their query-name contract and existing no-content success responses.

Each single operation retains HTTP 201 and returns only:

```json
{"data":{"sequence":123}}
```

`sequence` is the outer global committed log sequence, not a transaction ID or
ledger-local log ID. It is a JSON uint64 number and is unaffected by
`Formance-Bigint-As-String`. Decoders must preserve its full range, including
values above 2^53. Speakeasy CLI 1.762.0 / generator 2.882.0 maps this
`integer/uint64` schema to a TypeScript `number`; its ordinary JSON decoding
rounds 2^53+1 and uint64 maximum. Clients requiring that range must use a
lossless JSON decoder or retain the raw sequence token, rather than converting
an already rounded number to bigint. The acknowledgement is unsigned and contains no signed-log
receipt. Full internal logs remain available until outcome validation and
response projection complete; the projection does not modify those logs.
The OpenAPI links for created ledgers and saved numscripts use request path
parameters and work in either response mode. Created-transaction links require
the generated transaction ID in the full response, so they apply only when
`skipResponse` is omitted or false.

gRPC requests, signatures, accepted business payloads, audit, persistence and
idempotency identity are unchanged. A retained keyed retry can change the HTTP
response mode and still receives the original outcome and sequence.

For bulk, compact successful elements retain `responseType` and ledger-local
`logID`, add global `sequence`, and omit ordinary successful operation `data`.
Skipped elements retain complete `data.skipped`, reason, code and facts
alongside their sequence. Errors and aborted elements retain their existing
fields without a success sequence. Atomicity, `continueOnFailure`, status
rollup, `Retry-After` and both batch and element identity rules are unchanged.
Processing-error responses retain their per-element outcomes. Empty bulk still
returns `{}`. Default/false retains existing data, including existing nulls.

Savings cover final HTTP business bytes and JSON serialization. Controller
result construction, Raft/WAL/audit work and forwarded gRPC signing and
serialization still use full logs. Bulk projection remains linear in the
number of outcomes plus retained skip/error detail; no throughput improvement
is guaranteed by this contract.

Older HTTP nodes reject the query name. Upgrade every HTTP-serving node before
clients enable the option, or route opted-in clients exclusively to upgraded
nodes. Existing callers need no change. This HTTP presentation addition does
not change the service protocol revision or persisted formats.

#### Paged list

The paged lists (`GET /v3/` for ledgers, `/v3/{ledgerName}/accounts`,
`/transactions`, `/logs`, `/numscripts`, `/v3/_/audit-entries`,
`/v3/_/signing-keys`) accept `pageSize` (default 100, clamped to 1000),
`cursor` and `reverse=true`, and answer:

```json
{
  "data": [ ... ],
  "next": "<page token>",
  "previous": "<page token>",
  "hasMore": true
}
```

`next` and `previous` are omitted when there is no such page; `hasMore` is
always present and set iff `next` is. Pass either token back as `cursor`, with
the same `reverse` and `filter`. A token is base64url of
`{"key": <string>, "back": <bool>}` (`pkg/pagecursor`); the format, the key of
each endpoint and the link rules are documented on the `PageToken` schema in
`openapi.yml` and in
[the query pipeline](../read-path/query-pipeline.md#pagination). A malformed
token, or a key that is not a valid position for the endpoint, is
`400 INVALID_REQUEST`.

#### Error

```json
{
  "errorCode": "ERROR_CODE",
  "errorMessage": "Human readable error message"
}
```

### HTTP Status Codes

- `200 OK`: Request successful
- `201 Created`: Resource created
- `204 No Content`: Resource deleted successfully
- `400 Bad Request`: Invalid request
- `401 Unauthorized`: Invalid credentials, or insufficient anonymous scopes
- `403 Forbidden`: Authenticated caller lacks the required scope
- `404 Not Found`: Resource not found
- `409 Conflict`: Conflict (ex: resource already exists)
- `429 Too Many Requests`: Write admission or authoritative allocator exhaustion;
  inspect `errorCode` before deciding whether retrying can help (see below)
- `503 Service Unavailable`: the server cannot serve the request right now but a retry can succeed — no leader elected, admission cache horizon exceeded, any `KindUnavailable` domain error (index still building, writes blocked on clock skew, node syncing), or an internal forwarding failure surfaced as gRPC `Unavailable` (always with `Retry-After` header)
- `500 Internal Server Error`: Server error

### Resource-exhaustion response matrix

Non-bulk writes return JSON `ErrorResponse` on 429, preserving `errorCode` and
`errorMessage` for both local and reconstructed leader failures. Disk gating uses
`WRITES_BLOCKED_DISK_FULL` (`writes blocked disk full`),
including a missing or obsolete gate verdict. Authoritative identifier allocation
uses `SEQUENCE_EXHAUSTED` (`sequence exhausted: counter="<counter>"`).
Disk blocking can clear; allocator exhaustion is permanent for that allocator.
Neither branch supplies `Retry-After`, and clients must not retry unconditionally.

The following routes, relative to `/v3`, all enter the Apply admission path and
`RoutedController.Apply`, reaching admission's disk gate and the business-log
sequence allocator. The registered HTTP handler fixtures in
`openapi_resource_exhaustion_test.go` prove the 429 status/body/media-type contract
for every row with local and reconstructed gRPC domain errors. Admission and
processing evidence is in `internal/application/admission/admission.go` (`Admit`)
and `internal/domain/processing/processor.go` (`IncrementNextSequenceID`).

| Method | Path | 429 body |
| --- | --- | --- |
| POST | `/_/apply` | `ErrorResponse` |
| POST | `/_/events-sinks` | `ErrorResponse` |
| DELETE | `/_/events-sinks/{sinkName}` | `ErrorResponse` |
| POST, DELETE | `/{ledgerName}` | `ErrorResponse` |
| POST | `/{ledgerName}/promote` | `ErrorResponse` |
| PUT | `/{ledgerName}/numscripts/{name}` | `ErrorResponse` |
| POST | `/{ledgerName}/numscripts/execute` | `ErrorResponse` |
| POST | `/{ledgerName}/indexes` | `ErrorResponse` |
| DELETE | `/{ledgerName}/indexes/{canonicalId}` | `ErrorResponse` |
| POST | `/{ledgerName}/transactions` | `ErrorResponse` |
| POST | `/{ledgerName}/transactions/{transactionId}/revert` | `ErrorResponse` |
| POST | `/{ledgerName}/transactions/{transactionId}/metadata` | `ErrorResponse` |
| DELETE | `/{ledgerName}/transactions/{transactionId}/metadata/{key}` | `ErrorResponse` |
| POST | `/{ledgerName}/accounts/{address}/metadata` | `ErrorResponse` |
| DELETE | `/{ledgerName}/accounts/{address}/metadata/{key}` | `ErrorResponse` |
| POST | `/{ledgerName}/metadata` | `ErrorResponse` |
| DELETE | `/{ledgerName}/metadata/{key}` | `ErrorResponse` |
| PUT, DELETE | `/{ledgerName}/metadata-schema/{targetType}/{key}` | `ErrorResponse` |
| POST | `/{ledgerName}/account-types` | `ErrorResponse` |
| DELETE | `/{ledgerName}/account-types/{typeName}` | `ErrorResponse` |
| PUT | `/{ledgerName}/account-types/default-enforcement-mode` | `ErrorResponse` |
| POST | `/{ledgerName}/prepared-queries` | `ErrorResponse` |
| PUT, DELETE | `/{ledgerName}/prepared-queries/{queryName}` | `ErrorResponse` |

Reads and prepared-query execution use `ReadIndex`, not the gated write barrier;
no concrete resource-exhaustion branch justifies a 429 declaration there. A bare
gRPC `ResourceExhausted` without recognized Ledger error details is not a decoded
domain rejection and is sanitized as an internal failure. Terminal audit-sequence
exhaustion is also not an ordinary per-request 429 branch. Bulk retains its own
processing `BulkResponse` envelope and response contract.

### Internal Errors and Sanitization

Business errors (validation, not-found, conflict, etc.) map to specific status codes and carry a machine-readable `errorCode` and a descriptive `errorMessage`, mirroring the gRPC adapter's `Describable` contract.

Three paths need correlated server-side diagnostics because the raw value can contain filesystem paths, wrapped Pebble/storage errors, or internal invariant strings:

1. **Panic recovery** (`jsonRecoverer`) — a panic in any handler.
2. **Unmapped errors** (`handleError` fallthrough → `writeInternalServerError`) — any error that is not a domain `Classifiable` or a known sentinel.
3. **`KindInternal` domain errors** — recognized internal failures whose status and reason are preserved. `INDEX_INCONSISTENT` and `COVERAGE_MISS` supply generic public messages (`index is inconsistent` and `preload coverage miss`). Other recognized errors render from stable facts; diagnostic text and outer prefixes are omitted.

The caller-attribution trust-boundary guard is the exception within
`KindInternal`: it has no public reason or facts. Admission rejects it before a
proposal, and the FSM rejects malformed committed entries before audit or
business-state mutation. Both adapters therefore return only the generic
internal error while retaining the detail in server diagnostics.

Type-owned public details are selected through `domain.PublicErrorDetails` at the response boundary. The authoritative audit chain records a structured failure reason, code and source-validated facts for freezable business failures. Diagnostic `Error()` text is used for server logs and is not hashed into that outcome.

Every path logs the raw cause **server-side** with a `correlation_id` field. When the request span is recording, the log also carries `trace_id` and `span_id`, and the span records both the correlation ID and the error. Panic spans additionally carry the panic value and stack. Unmapped errors and panics remain sanitized identically to the gRPC adapter, so the client receives only a generic body:

```json
{
  "errorCode": "INTERNAL_ERROR",
  "errorMessage": "internal server error (correlation ID: <id>)"
}
```

The correlation ID reuses the request's `X-Request-Id` (Chi `RequestID`) when it is valid, so operators can grep the server logs for the exact ID a caller reports. Empty IDs, values longer than 128 bytes, invalid UTF-8, and values containing control characters are replaced with a generated token before they reach logs or responses. Adding a new persisted error path that reaches `handleError`'s fallthrough inherits this sanitization automatically; do not add a branch that serializes a raw non-domain error into the response body.

### Forwarded Writes and the Transport Seam

Every REST write is routed to the Raft leader. When the node serving the HTTP
request is not the leader, `RoutedController.getLeaderCtrl`
(`internal/bootstrap/controller_routed.go`) forwards it over gRPC, so the FSM
that produces the business error runs on a different process from the handler
that must map it to a status code.

The leader serialises the error faithfully — the kind selects the gRPC status
code and the reason plus metadata ride in an `errdetails.ErrorInfo` — but a
`*status.Error` carries no semantic classification of its own. Without a
decoding step, `handleError` and the bulk per-element mapper, which both
dispatch on the error boundary contract described below, fall through to the
sanitizer: the caller receives `500 INTERNAL_ERROR` with a correlation ID for
what is a plain 4xx, and the stable `errorCode` and the human-readable message
are both lost (EN-1636).

`grpcerr.NewConn` (`internal/adapter/grpcerr`) decorates the leader connection
so that decoding happens once, at the transport seam. It reconstructs three
shapes:

- a signing rejection carrying a validated `ledger.signing` `ErrorInfo`:
  `MISSING_SIGNATURE` with `Unauthenticated`, or `INVALID_SIGNATURE` /
  `UNKNOWN_KEY_ID` with `PermissionDenied`. It retains the coarse authentication
  class, the signing reason and the original `GRPCStatus`, without exposing the
  peer's message;
- a status carrying a ledger-domain `ErrorInfo` — **whatever its code** —
  becomes an `*apierr.Remote`;
- a **bare** `codes.NotFound` — one carrying no `ErrorInfo` at all — becomes a
  `*commonpb.NotFoundError`, which the handler already maps to `404`. A
  `NotFound` stamped with another service's `ErrorInfo` is not bare: it is that
  service's typed failure and is left untouched, since rewriting it as a ledger
  `NotFoundError` would answer a foreign contract as this one.

For error reconstruction, read the rest of the rule as the complement of those
three rather than as a list of excluded codes: **everything else passes through
unchanged**. Before reconstruction, unary `Conn.Invoke` also applies the narrow
[peer-close normalization](grpc-api.md#grpc-status-codes), with its raw-connection
requirement and post-invocation attribution limit. Pass-through behavior covers
three groups.

- A **bare** `codes.Canceled`, because the cursor layer keys end-of-stream
  detection off it: caller cancellation becomes `io.EOF`, while a live caller
  sees `Unavailable` for a failed transfer. The ledger `ErrorInfo` is
  still decoded first: no `ErrorKind` maps to `codes.Canceled`, so a reason
  this build knows arriving under it is a contradiction, and answering the
  status before the decode would exempt the one code with no legitimate reason
  from the mismatch policy below and hand the peer's message to the client.
  A decoded unknown reason carried by `Canceled` retains its full status through
  both cursor implementations, even after caller teardown. `grpcerr.OriginalStatus`
  identifies that decoded failure before the raw cancellation policy runs.
- A **bare** status of any code — no ledger `ErrorInfo`, so no reason to
  recover. A bare `codes.Unavailable` already reaches the right outcome
  (`handleError` answers that code with `503` + `Retry-After` on its own);
  bare `Internal`, `Unknown` and `DeadlineExceeded` are server faults or
  transport conditions; and a bare `codes.Unauthenticated` or
  `codes.PermissionDenied` from the leader denotes a cluster-secret failure
  *between nodes*, not a caller credential problem, so it correctly stays a
  `500` rather than telling the caller to fix something it does not control.
- An `ErrorInfo` outside the Ledger business and validated signing contracts,
  left for its originating service's client. Unknown or mismatched
  `ledger.signing` pairs are not reconstructed.

Note the qualifier on the second group. `codes.Unavailable` and
`codes.Internal` are exactly the codes a `KindUnavailable` or `KindInternal`
`Describable` is *sent* under, so those arrive **with** an `ErrorInfo` and are
reconstructed like any other: `INDEX_BUILDING`, `BALANCE_NOT_PRELOADED` and
`COVERAGE_MISS` all keep their reason across the hop. Only the bare form passes
through.

The HTTP layer needs no status-code branch of its own: both mappers read the
failure through `apierr.Describe`, which answers identically for a locally
raised error and a decoded one, so a follower answers with the same status and
`errorCode` as the leader and the bulk path is repaired by the same change.
Signing refusals are the exception: a decoded signing failure is not
`Describable`, so both mappers check `grpcerr.SigningReason` first, which
matches the local `signing.Err*` sentinels and the decoded failure alike.

At a subsequent gRPC hop, the server uses `grpcerr.OriginalStatus` before generic
status conversion. This preserves the sender's message and all status details
even when routing has wrapped the error with diagnostic context. The helper
recognizes only this decoder's reconstructed errors; invalid pairs and foreign
or raw transport statuses retain their existing handling. The originating
server's `PublicErrorDetails` selection is preserved rather than re-created.

The decorator wraps the connection rather than the generated client's 37
methods (11 of them server-streaming), because six of the `BucketGrpcClient`
list methods return a lazy cursor — `ListLedgers`, `ListTransactions`,
`ListAccounts`, `ListLogs`, `ListAuditEntries`, `ListIndexes` — and surface the
leader's error from a later `Recv()`, after the method itself already returned
`nil`; and because every method generated in future routes through `Invoke` or
`NewStream` regardless.

Forwarded **reads** cross the same seam, but only while a node is syncing
(`readCtrl` falls back to the leader on `ErrNodeSyncing`/`ErrNotLeader`), so
they are not reachable deterministically from a healthy cluster.

### The Three Error Contract Tiers

`internal/domain` splits what an error promises into three nested interfaces,
so a layer commits only to what it can actually honour (EN-2081):

| Interface | Adds | Who implements it | What an adapter does with it |
|---|---|---|---|
| `Classifiable` | `Kind() ErrorKind` | anything that names no business outcome — the gRPC envelope guard, the admission idempotency-key and checkpoint-order guards, the read path's prepared-query argument checks | selects the status code; sends no `ErrorInfo` and no `errorCode` beyond the coarse kind-level one (a bulk element answers the generic `ERROR`) |
| `Describable` | `Reason() string` | every domain business error | adds the `ErrorInfo` / `errorCode` clients pattern-match on |
| `SerializableError` | `FailureDetails()` | audited FSM rejections | supplies the typed details persisted in the audit chain and idempotency registry |

The tiers are enforced by the type system rather than by convention. Order
processing (`internal/domain/processing`) returns `Describable`. The FSM apply
path (`internal/infra/state`) tests `UncommittedFailure` first and returns before
`buildAuditFailure` and before the idempotency outcome is frozen, so a technical
failure need not implement `SerializableError`. Every other failure reaches the
audited branch, which requires `SerializableError` and fails the apply loudly
otherwise. A separate
`PublicFailureFacts()` implementation may provide a
public code and facts without admitting the error to the audit chain. This is
used for admission and read failures such as plan size.
The FSM can also reject a committed proposal before audit capture for
maintenance mode or malformed caller attribution. Maintenance mode remains a
public operational error; malformed caller attribution is internal-only and
has no public reason. Neither implements `SerializableError`. The write gate's
`WRITES_BLOCKED_*` sentinels and `AUDIT_DISABLED` likewise have no audited
details.

A `Reason` is a versioned wire contract: once shipped, clients match on it and
it can never be renamed. `Classifiable` exists so a layer can classify a
failure correctly without minting one — and a guard whose only candidate reason
would be the generic `VALIDATION` is precisely such a layer, since that reason
restates the kind rather than adding to it. A `Describable` declares its own
`Kind()`, but that kind must equal `KindForReason(ReasonCode(Reason()))` — the
switch stays the single source of reason→kind truth, because a frozen failure
replays from the persisted reason alone and must re-derive the same
classification. `TestEveryDomainErrorImplementsDescribable` and the
`buildAuditFailure` table both pin that agreement.

### The Error Boundary Contract

`internal/adapter/apierr` is the contract every business-facing surface reads a
failure through: `handleError`, the bulk per-element mapper and `ledgerctl`.
`apierr.Describe(err)` returns a `Descriptor` — semantic `Kind`, stable
`Reason`, client-safe `Message`, structured `Facts` — and normalises the two
provenances a failure can have:

| Provenance | Classification |
|---|---|
| Raised locally (a `domain.Describable` from admission, the FSM, a read path) | `d.Kind()`, which the type declares and `KindForReason` pins to its reason |
| Decoded from a peer (`*apierr.Remote`, produced only by `grpcerr`) | the kind the wire carried |

The order matters. An `*apierr.Remote` is checked first, because a reason from a
newer server is absent from this build's `ErrorReason` enum: re-deriving its
kind would yield `KindInternal` and answer `500` for what the sender classified
as a caller error. `Remote.Kind()` returns that carried classification too, so
a consumer reading it as a plain `Describable` no longer loses it either.

A failure that is only `Classifiable` has no `Reason` for `Describe` to
normalise, so `handleError` answers it from its kind directly, with the coarse
error code it already uses for a reason-less classified status
(`INVALID_REQUEST`, `UNAVAILABLE`, …). `KindInternal` still goes to the
sanitizer. A bulk element takes its status and message from the same
`classifyError` dispatch. Its `errorCode` is the generic `ERROR` for failures
without a reason, except capability refusals: local and forwarded refusals
use `CAPABILITY_UNAVAILABLE` so clients can recognize the retryable upgrade
condition within a bulk response.

Client signing refusals sit outside this contract. They carry no domain
`Reason`; their public code is the `ledger.signing` reason, which
`grpcerr.SigningReason` returns for a local sentinel and for a decoded
forwarded refusal alike. `handleError` and the bulk mapper both read it before
`apierr.Describe`.

`Message` and `Metadata` are the client-safe presentation, not the diagnostic
identity. A locally raised serializable failure renders them from its stable
reason, code, and facts. A decoded failure already contains the sender's selection.
Both unitary and bulk HTTP responses render the descriptor's message rather
than outer routing or Raft context, so local and forwarded failures have the
same public text. `Descriptor.PublicOverride` still identifies a separate
type-owned public presentation. Recognized internal failures retain their
status and reason; unmapped errors, invalid wire pairs and panics retain the
generic correlation-ID response.

`apierr` imports `internal/domain` and nothing else, so HTTP reads a decoded
failure without linking any gRPC detail. The reverse direction is a layering
violation: no package under `internal/domain`, `internal/application/admission`,
`internal/infra/state`, `internal/infra/plan` or `internal/infra/preload` may
import it, which `scripts/check-repo-invariants` enforces. A decoded failure
must never be raised by admission, the FSM or order processing, nor persisted,
frozen, audited or hashed. The chain hashes the structured failure reason,
code and facts; a decoded peer message has no place in that identity.

### Two Classification Axes

A failure crossing a gRPC hop carries two independent axes.

| Axis | What it answers | Where it lives |
|---|---|---|
| Semantic `ErrorKind` | the client: an HTTP status, a CLI message | `apierr.Descriptor.Kind` |
| gRPC status code | transport behaviour: retry and hop semantics | the original `*status.Status`, kept by the decoder's carrier through `GRPCStatus()` |

The mapping between them is lossy in both directions, which is why the decoder
preserves the received status verbatim instead of rebuilding it from the kind.
`grpcerr.CodeForKind` sends both `KindConflict` and `KindPrecondition` as
`codes.FailedPrecondition`, so a code cannot name a kind; and a reason from a
newer build carries a kind this enum cannot derive at all. The axes may also
disagree deliberately: the removed `READ_INDEX_NOT_CAUGHT_UP` was semantically
`KindUnavailable` but travelled as `codes.FailedPrecondition`, because
`actions.GRPCRetryPolicy` makes five total attempts on `codes.Unavailable`
with four exponential backoffs totaling 3.75s before jitter. The semantic
code would have turned a read-index lag into a multi-second client-side delay. No reason needs that treatment today.

**Kind derivation is reason-first.** `grpcerr` derives the `ErrorKind` from the
reason when this build's `ErrorReason` enum knows it, and falls back to the
status code otherwise. Neither source suffices alone: `grpcerr.CodeForKind`
sends both `KindConflict` and `KindPrecondition` as
`codes.FailedPrecondition`, so code-only derivation answers `400` for a
`KindConflict` reason (such as `LEDGER_DELETED`) where the leader answers
`409`; and reason-only derivation collapses a reason from a newer server to
`KindInternal`, turning a caller mistake into a `500`.

For an unknown reason the exact upstream code is preserved across a second hop,
and the code still supplies the classification where it has one — an unknown
reason carried by `codes.AlreadyExists` stays `KindAlreadyExists` and `409`,
rather than collapsing to `500`.

### Reason/Wire-Code Mismatch Policy

A reason this build knows is a reason whose legitimate wire codes it knows too.
The allowed set is `grpcerr.CodeForKind(KindForReason(reason))` — today exactly
one code, because every enum reason reaches the wire through
`describableToGRPCStatus`, which derives the status from `CodeForKind` and
nothing else. The check stays reason-keyed rather than kind-keyed so a reason
that must travel under a second code can be widened on its own, as the removed
`READ_INDEX_NOT_CAUGHT_UP` did, without relaxing the kind mapping the encoder
shares. The three reasons the server hand-builds an `ErrorInfo` for
(`EXTERNAL_SERVICE_ERROR`, `RAFT_NODE_NOT_IN_CLUSTER`,
`RAFT_NODE_REMOVAL_COMMITTED`) are not enum members, so they take the
unknown-reason path and are never validated here.

A reason arriving under a code outside its allowed set is a **protocol fault**,
not a business outcome — the peer is not speaking this contract. The decoder
returns an `*apierr.InvalidWireError`. It implements neither the boundary
contract nor `GRPCStatus()`, so a surface that forgets the case still degrades
to its internal-error path rather than answering the pair as a business
outcome — but each consumer branches on `apierr.InvalidWire` explicitly so the
guarantee does not rest on that method set:

| Surface | Client-visible answer |
|---|---|
| REST, unitary (`handleError`) | `500 INTERNAL_ERROR` + correlation ID, logged server-side |
| REST, bulk element (`writeBulkResponse`) | element `errorCode: INTERNAL_ERROR` + correlation ID, logged server-side |
| gRPC | `codes.Unknown` + correlation ID |
| `ledgerctl` (`FormatGRPCError`) | the invalid-pair message: the reason and codes, which are this build's own enum values |

The received message and metadata are dropped on every surface rather than
answered — without that, a contradicting `codes.InvalidArgument` pair would be
echoed to the caller as a trusted `400`, and the peer's free-form message would
be presented as though this build had produced it. The bulk element carries the
same generic correlated description as the unitary path, so the claimed reason
never reaches `errorCode` or `errorDescription`.

An **unknown** reason cannot be validated — this build has no policy for it —
so its reason, message, metadata and exact status are preserved verbatim.

"Unknown" means the `ErrorReason` enum does not declare the name, which the
decoder reads from `domain.LookupReasonCode`'s second result rather than from
the `ERROR_REASON_UNSPECIFIED` zero value `domain.ReasonCode` returns for it.
The two are not the same condition: `UNSPECIFIED` is a name this build *does*
declare, and one no ledger error emits — every `Describable`'s `Reason()` names
a real reason, so `describableToGRPCStatus` cannot stamp it. Its allowed set is
therefore empty and the pair is rejected under **every** code, including the
`codes.Internal` that `CodeForKind(KindForReason(UNSPECIFIED))` would otherwise
license. Keying the passthrough on the zero value instead let the sentinel take
the forward-compatibility path, which answered a client `400` with
`errorCode: "UNSPECIFIED"` and the peer's own message.

### Retry-After Header

The `Retry-After` header is used to indicate when a client should retry a request after receiving a `503 Service Unavailable` response. Every `503` the adapter emits carries it — `503` is by definition the retry-now class.

#### When It's Returned

`handleError` (`internal/adapter/http/error_handler.go`) maps five error families to `503` + `Retry-After`:

1. **No leader** (`errorCode: NO_LEADER`) — the Raft cluster has no elected leader: an election is in progress, a partition or insufficient nodes prevent a quorum, or the cluster is still starting up.

2. **Admission cache horizon exceeded** (`errorCode: CACHE_HORIZON_EXCEEDED`) — admission predicted the proposal would outlive its preload (2+ cache rotations between propose and apply); retry against a fresher admission snapshot.

3. **`KindUnavailable` domain errors** (`errorCode` = the error's `Reason()`) — the whole kind shares the contract: an index still building, writes blocked on clock skew, a node syncing. Anything `kindToHTTPStatus` maps to `503` gets the header.

4. **gRPC `Unavailable` statuses** (`errorCode: UNAVAILABLE`) — an internal forwarding failure surfaced by the read path: a forwarded stream torn down mid-transfer (peer connection churn during a syncing follower's leader fallback), or a peer connection missing from the pool. `errorMessage` uses a generic public message.

5. **Capability unavailable during upgrade** (`errorCode: CAPABILITY_UNAVAILABLE`) — a newly prepared revert requires `RevertReversePostingOrder` while an older member still lacks it. Once every member advertises it, admission waits for activation; the request may instead reach its deadline. Retry the same request and idempotency key after activation.

#### Response Format

- **HTTP Status Code**: `503 Service Unavailable`
- **Header**: `Retry-After: 1` (seconds)
- **Response Body** (the `errorCode` discriminates the family, e.g. no leader):
```json
{
  "errorCode": "NO_LEADER",
  "errorMessage": "No Leader"
}
```

#### Header Value

The `Retry-After` header value is set to `1` second, indicating that clients should wait at least 1 second before retrying the request.

**Note**: This is a conservative value. In practice, leader elections typically complete within a few hundred milliseconds, but the 1-second delay ensures the cluster has time to stabilize.

#### Client Behavior

Clients should:

1. **Respect the header**: Wait at least the specified duration before retrying
2. **Implement exponential backoff**: Increase wait time between retries to avoid overwhelming the cluster
3. **Set a maximum retry limit**: Avoid infinite retry loops
4. **Handle gracefully**: Show appropriate error messages to users during leader elections

#### Best Practices

- **Read operations**: Can be served by any node (if implemented), avoiding leader dependency
- **Write operations**: Must go through the leader, so will fail during leader elections
- **Idempotency**: Ensure write operations are idempotent to safely retry after leader election
- **Monitoring**: Track `503` responses to monitor cluster health and leader election frequency

## Atomic HTTP Apply

`POST /v3/_/apply` exposes the existing `BucketService.Apply` atomic batch to
HTTP clients that need ordered cross-ledger or configuration writes. The
ledger-scoped bulk route cannot express that composition. The new adapter
constructs one service request and invokes the existing service handler once,
preserving admission, checkpoint readiness, forwarding, signing and replay.
It does not split the batch or add a second transaction mechanism.

Send `Content-Type: application/json` and an object with a nonempty `requests`
array. Each element has exactly one canonical camelCase `Request` variant from
`misc/proto/bucket.proto`; `apply` contains `ledger`, `action` (one
`LedgerAction` variant), and optional `skippableReasons`. All 27 current request
variants and seven ledger actions are represented in `openapi.yml`. For example:

```http
POST /v3/_/apply
Content-Type: application/json
Idempotency-Key: transfer-pair-1

{
  "requests": [
    {"apply": {"ledger": "source", "action": {"createTransaction": {
      "postings": [{"source": "bank", "destination": "world", "asset": "USD", "amount": "100"}]
    }}}},
    {"apply": {"ledger": "destination", "action": {"createTransaction": {
      "postings": [{"source": "world", "destination": "bank", "asset": "USD", "amount": "100"}],
      "metadata": {"transfer": {"stringValue": "transfer-pair-1"}}
    }}}}
  ]
}
```

The ledgers in this example must already exist and source funds must be
available. Different ledger names share the same atomic batch. Business
validation remains owned by the existing service/admission/FSM path, including
which request compositions are valid; exposing every request variant does not
make every combination admissible.

### Input and identity

This is a protobuf-shaped command input, not the legacy bulk `action/data/ik`
array or a public log projection. Fields use only canonical camelCase names.
Protobuf enums accept their full symbolic names or defined numeric values;
undefined numbers are rejected before admission. Protobuf 64-bit scalars accept
decimal strings or exact JSON integer numbers. Bytes use base64. Metadata retains its
explicit protobuf type, for example `{ "intValue": "9007199254740993" }` or
`{ "uintValue": "18446744073709551615" }`; plain REST metadata strings are
not substituted for these tagged values. Nested maps such as `accountMetadata`
retain their protobuf `MetadataMap.values` wrapper.

The typed input normalizer uses protojson to preserve protobuf field semantics;
responses always use the option-aware public JSON writer.

The HTTP exceptions are posting amounts and other big-integer message types,
which accept exact decimal tokens/strings through the existing HTTP codecs,
and timestamps, which use RFC3339 strings with microsecond precision. Posting
amounts remain bounded by uint256; no float conversion is introduced.

Unknown fields, snake_case aliases, duplicate object keys, explicit nulls,
missing/multiple operation variants and malformed/trailing JSON reject with
`400 INVALID_REQUEST`. The full body, including whitespace and a signed
wrapper, is bounded at 4 MiB (`413 BODY_TOO_LARGE`); nesting is limited to 64.
The configured bulk element limit applies to `requests` (`413
BULK_SIZE_EXCEEDED`). No query parameters are accepted: `atomic`,
`continueOnFailure`, `parallel`, `dryRun` and transport-only options cannot
alter this endpoint's semantics.

One optional `Idempotency-Key` header identifies the complete ordered batch.
Repeated headers reject; a body `idempotencyKey` and per-operation keys reject
even when empty. Preserve the header and identical content on retries.
Retained matching outcomes replay, changed content conflicts, and absent or
expired keys provide no deduplication guarantee. HTTP exposes neither
`forwardedCallerSnapshot` nor `skipResponse`.

### Authorization and signing

Authentication runs normally, then every operation's existing
`RequiredScopeForRequest` decision is checked before the single service call.
The `/_` path does not impose an unrelated read-ops or universal write scope.

| Operations | Required scope |
| --- | --- |
| Ledger create/delete/promote, numscripts | `ledger:WriteLedger` |
| Index create/drop | `ledger:WriteIndexes` |
| Transaction create/revert | `ledger:WriteTransaction` |
| Metadata/schema and account-type changes | `ledger:WriteMetadata` |
| Prepared-query changes | `ledger:WriteQuery` |
| Signing keys/config, event sinks, maintenance | `ledger:WriteOps` |
| Query checkpoints and their schedule | `ledger:WriteCluster` |

Initial metadata on ledger creation remains part of `ledger:WriteLedger`.
Configured anonymous scopes and authentication-disabled mode retain their
existing behavior. Any denied element prevents dispatch of the whole batch.
A signing key does not replace JWT scopes or the authenticated caller.

Either signing header selects the existing JSON `{request, payload}` wrapper;
`request` is the complete object above, and `payload` is standard-base64 exact
serialized protobuf `ApplyBatch`. Both signing headers must occur exactly once
and be nonempty. The adapter requires full decoded-message equality, including
all operation fields, count/order, typed metadata, skip reasons and the header
key, before forwarding original signed bytes unchanged to admission. Admission
owns key lookup, Ed25519 verification and mandatory-signing policy. See
[HTTP request signing](../../../../ops/signing.md#http-request-signing).

### Atomicity and returned logs

Success is `200` with `{ "data": { "logs": [...] } }`, in service log order.
Logs retain their named system payload variants, public ledger-log projections,
optional `responseSignature`. Ledger creation includes
all nine committed fields: `name`, `createdAt`, `metadataSchema`, `mode`,
`mirrorSource`, `accountTypes`, `defaultEnforcementMode`, `id` and `metadata`,
subject to normal omission rules. Mirror-source credentials are redacted in the
creation log, and its `responseSignature` is omitted because the signed payload
contains the original credentials. `Formance-Bigint-As-String` applies throughout
nested log payloads. Response encoding is checked before sending success headers.
For `addEventsSink`, the HTTP response uses the same detached credential-redacted
configuration as the sink GET endpoint and omits `responseSignature` for that
log. The service signature contains the original protobuf log bytes, including
credentials, so it cannot be returned with the public projection. Other logs
in the batch retain their service signatures.
Response signature bytes authenticate the protobuf log; clients must verify
those exact bytes and bind their decoded public projection to the visible log.
The JSON projection is not a lossless protobuf reconstruction format.

An unskipped business failure discards all staged business mutations in this
batch. Explicit allowed `skippableReasons` retain the existing gRPC semantics:
a matching failure becomes an audited skipped-order log and the batch succeeds.
There is no `continueOnFailure` mode. Definitive failed outcomes may still be
audited/frozen by the existing pipeline; all-or-nothing business mutation does
not mean that a failed request leaves no audit record.

Errors use the ordinary top-level `ErrorResponse`, not per-element bulk
outcomes. A post-commit checkpoint readiness, response-signing, encoding or
transport failure cannot roll back a committed batch. Preserve its identity
and retry according to the existing retention contract when the outcome is
ambiguous. The service call retains checkpoint readiness and historical-replay
behavior; calling a controller directly would skip these guarantees.

Adapter input space is O(request bytes), bounded by the body/depth/count
limits. The input normalizer sorts JSON object keys when re-encoding, so its
time is O(request bytes + sum(k log k)) for the object key counts k. Response
work scales with returned log bytes. Signed requests additionally decode and
compare the complete batch; base64 and duplicated JSON/protobuf content share
the body budget. Existing admission/preload costs depend on the same operations and
script dependencies as gRPC. No new store scan, persistence format, Raft apply
behavior or consensus-spanning lock is introduced. Service revision stays 40;
no migration is required. Roll out receiving HTTP nodes before using the new
route. Existing `/v3/{ledgerName}/bulk` modes and response contracts are unchanged.

## Bulk identity and response contract

The optional `Idempotency-Key` header is also forwarded unchanged as the
batch identity for seven single-request mutations: add/remove account type,
set/remove metadata field type, set default enforcement mode, and
update/delete prepared query. A retry with the same key therefore reaches
the existing Apply idempotency mechanism. Requests without the header retain
the previous empty-key behavior. The gRPC and durable record formats are
unchanged, and no migration is required. A keyed request now populates the
existing proposal idempotency field, retained outcome, and audit header; the
durable contents therefore differ from an unkeyed request. FSM apply still
uses the existing keyed-batch semantics. Where old and new HTTP servers may
coexist, an older server can omit the key for these routes; clients requiring
retry deduplication should use upgraded servers. This change does not relax
the mandatory stopped-upgrade boundaries from rc.3 to rc.4 and rc.4 to rc.5
in the [upgrade procedure](../../../../ops/upgrades.md).

`POST /v3/{ledgerName}/bulk` accepts a JSON array. All elements target the
ledger named in the URL. With `atomic=true`, admission receives one batch under
the optional `Idempotency-Key` header; per-element `ik` values are ignored.
With `atomic=false` (default), each element is submitted separately under its
own `ik`, and the header is ignored. `continueOnFailure` does not change atomicity:
an atomic batch failure is reported for every element. In sequential mode,
`continueOnFailure=false` stops submission after the first failure and later
elements report `ERROR` with `errorDescription: context canceled`.

SDK clients must send the typed batch identity and retain complete
outcomes when the overall request fails. OpenAPI therefore declares the reusable
header parameter and a bulk-specific `BulkErrorResponse` union. The union uses
`anyOf`: `BulkResponse` has optional top-level error fields, so ordinary
`ErrorResponse` bodies overlap it and cannot be modeled with exclusive `oneOf`.
The generated decoder must preserve `data`, `responseType`, `logID`, operation
data and element errors rather than treating a valid processing response as an
ordinary error that requires top-level errorCode/errorMessage.

| Trigger | Overall status | Body |
| --- | --- | --- |
| Success, including an empty batch | 200 | BulkResponse; empty batches currently emit `{}` |
| Malformed JSON, invalid ledger name, or byte-limit failure during decoding | 400 | Top-level errorCode/errorMessage, no element outcomes |
| Missing credentials for a write element | 401 | JSON top-level errorCode/errorMessage |
| Invalid JWT rejected by middleware | 401 | `text/plain`, starting with `invalid token:` |
| Valid credentials missing an element's scope | 403 | JSON top-level errorCode/errorMessage |
| More than the configured maximum element count | 413 | JSON top-level errorCode/errorMessage |
| Processing-time authentication/permission failure | 401/403 | BulkResponse with every element outcome, regardless of continueOnFailure |
| Other processing-time business failure | 400/404/409 | BulkResponse with every element outcome; 200 instead when continueOnFailure=true |
| Processing-time resource exhaustion | 429 | BulkResponse, regardless of continueOnFailure |
| Leader loss, cache horizon exceeded, or a classified unavailable error | 503 | BulkResponse and `Retry-After: 1`, regardless of continueOnFailure |
| Processing-time internal/unclassified failure | 500 | BulkResponse, regardless of continueOnFailure |
| Panic recovery | 500 | Ordinary ErrorResponse with a sanitized correlation ID |

The byte limit is implemented by `MaxBytesReader`, but `serveBulk` maps its read
error to `400 VALIDATION`; the separate element-count guard maps to
`413 BULK_SIZE_EXCEEDED`. These are distinct current paths. Request-level
rejections always surface, independently of continueOnFailure. During processing,
the highest infrastructure status wins; otherwise the highest business status
wins unless continueOnFailure suppresses it; 401/403 cannot be suppressed. Aborted elements contribute no
status. Returned statuses do not prove that preceding or ambiguous work did not
commit: non-atomic batches can contain committed successes before a failure.
Callers must inspect all outcomes and preserve the original batch/element
identities when retrying. The schema correction does not enable SDK retries.

`TestHandleBulk_*Contract` exercises the real router and validates its bytes
against the declared responses. It can export those exact responses for
`tests/sdk/bulk-contract.mjs`, which exercises the regenerated consumer operation,
including plain-text JWT failures, header omission and 503 retry hints. See
[the SDK probe instructions](../../../../../tests/sdk/README.md).

## Metadata number decoding

HTTP metadata numbers retain their exact decimal value before conversion to
protobuf metadata. This applies to account, transaction and ledger metadata
updates, transaction creation (including `accountMetadata`), and unitary and
bulk reversals. For example, `9007199254740993` and `-9007199254740993` reach
`Apply` unchanged, including beyond the exact-integer range of IEEE-754 doubles.

Nonnegative values use unsigned 64-bit metadata; negative values use signed
64-bit metadata. The accepted range is `-9223372036854775808` through
`18446744073709551615`. OpenAPI declares an integer with these explicit bounds
and no `int64` format, which would exclude the upper unsigned range. Integral
decimal and exponent spellings (`1.0`, `1e3`, `10e-1`) are accepted, while
fractions and out-of-range values return `400 INVALID_REQUEST` before `Apply`. Fractions are
checked exactly, including values that a floating-point decoder would round to
an integer or underflow to zero. Numeric strings remain strings; null and other
metadata types retain their existing handling.

The JSON adapter exposes explicit number-preserving decode helpers for these
metadata consumers. Unitary reversals validate the complete body with the standard
JSON decoder and enable `UseNumber`, preserving strict document validation for
both known-length and chunked bodies. Ordinary shared decoders retain their existing behavior.
Custom metadata JSON decoders opt in themselves, since an outer decoder's
configuration does not propagate into a custom `UnmarshalJSON` method. This
changes input conversion only; protobuf contracts, stored representations,
FSM behavior and audit replay formats are unchanged.

## Main Endpoints

### Ledgers

#### Create a Ledger

```http
POST /v3/{ledgerName}
Content-Type: application/json

{
  "metadata": {
    "key": "value"
  }
}
```

**Response**:
```json
{
  "data": {
    "name": "my-ledger",
    "id": 1,
    "metadata": {
      "key": "value"
    },
    "createdAt": "2024-01-01T00:00:00Z"
  }
}
```

#### Get a Ledger

```http
GET /v3/{ledgerName}
```

**Response**:
```json
{
  "data": {
    "name": "my-ledger",
    "id": 1,
    "metadata": {},
    "createdAt": "2024-01-01T00:00:00Z"
  }
}
```

#### List All Ledgers

```http
GET /v3/?pageSize=100
```

Paged by name, ascending unless `reverse=true` (see [Paged list](#paged-list)).

**Response**:
```json
{
  "hasMore": false,
  "data": [
    {
      "name": "ledger1",
      "id": 1,
      "metadata": {},
      "createdAt": "2024-01-01T00:00:00Z"
    },
    {
      "name": "ledger2",
      "id": 2,
      "metadata": {},
      "createdAt": "2024-01-01T00:00:00Z"
    }
  ]
}
```

#### Delete a Ledger

```http
DELETE /v3/{ledgerName}
```

**Response**: `204 No Content`

### Transactions

#### Create a Transaction

```http
POST /v3/{ledgerName}/transactions
Content-Type: application/json
Idempotency-Key: optional-key

{
  "postings": [
    {
      "source": "world",
      "destination": "bank",
      "amount": 100,
      "asset": "USD"
    }
  ],
  "metadata": {
    "description": "Payment"
  },
  "reference": "optional-reference"
}
```

**Query Parameters**:
- `dryRun=true`: Validate without applying

**Response**:
```json
{
  "data": {
    "transaction": {
      "id": 1,
      "postings": [...],
      "timestamp": "2024-01-01T00:00:00Z",
      "metadata": {...},
      "reference": "optional-reference"
    },
    "accountMetadata": {...}
  }
}
```

#### Save Transaction Metadata

```http
POST /v3/{ledgerName}/transactions/{transactionId}/metadata
Content-Type: application/json

{
  "key1": "value1",
  "key2": "value2"
}
```

**Response**: `204 No Content`

#### Delete Transaction Metadata

```http
DELETE /v3/{ledgerName}/transactions/{transactionId}/metadata/{key}
```

**Response**: `204 No Content`

#### Bulk Operations

```http
POST /v3/{ledgerName}/bulk
Content-Type: application/json

[
  {
    "action": "CREATE_TRANSACTION",
    "ik": "idempotency-key",
    "data": {
      "postings": [...]
    }
  },
  {
    "action": "ADD_METADATA",
    "data": {
      "targetType": "TRANSACTION",
      "targetId": 1,
      "metadata": {...}
    }
  }
]
```

**Query Parameters**:
- `continueOnFailure=true`: When the request is accepted, keep processing subsequent elements after a per-element **business** failure (validation / not-found / conflict / precondition) instead of aborting. Business failures surface as `errorCode` on each element and the overall status stays `200`. Request-level failures (malformed body, missing scope, oversized), processing-time authentication/permission failures (`401`/`403`), and processing-time infra/retryable failures (`ErrNoLeader`, cache-horizon exceeded, `KindInternal`, `KindResourceExhausted`, `KindUnavailable`) still surface as non-2xx (`4xx`, `429`, `503`, `500`) regardless of this flag — see the `POST /v3/{ledgerName}/bulk` operation in `openapi.yml` for the full status matrix.

Bulk internal failures are logged and stamped on the recording request span
with a validated correlation ID, including sequential and atomic apply failures.
Unknown errors expose only `internal server error (correlation ID: <id>)` in
`errorDescription`; the existing `ERROR` code and bulk envelope stay unchanged.
Typed internal failures keep their reason and use stable public facts. Numscript
diagnostic text remains available only in server logs.
The `continueOnFailure` rollup and retry semantics are unaffected.

- `atomic=true`: Execute the batch atomically (all or nothing). Signed bulk requires this mode and a nonempty array; see [Signed transaction requests](#signed-transaction-requests).

### Account Metadata

#### Save Account Metadata

```http
POST /v3/{ledgerName}/accounts/{address}/metadata
Content-Type: application/json

{
  "key1": "value1",
  "key2": "value2"
}
```

**Response**:
```json
{
  "data": {
    "address": "account-address",
    "metadata": {
      "key1": "value1",
      "key2": "value2"
    }
  }
}
```

#### Delete Account Metadata

```http
DELETE /v3/{ledgerName}/accounts/{address}/metadata/{key}
```

**Response**: `204 No Content`

### Audit

Audit reads expose the tamper-evident audit trail over HTTP (mirroring the gRPC
`BucketService.ListAuditEntries` / `GetAuditEntry`). Audit reads are
**bucket-wide, not ledger-scoped** — a single proposal can touch several ledgers
— so these routes sit at the top level (no `{ledgerName}`) and ledger scope is
expressed as a filter condition. Both require the `ledger:ReadAudit` scope.

#### List Audit Entries

```http
GET /v3/_/audit-entries?pageSize=100&cursor=eyJrZXkiOiI0MiJ9&reverse=false&filter=outcome%20%3D%3D%20failure
```

Query parameters:
- `pageSize`: max entries (default 100, capped at 1000)
- `cursor`: page token from a previous response's `next` or `previous`; its
  key is the decimal audit sequence (`eyJrZXkiOiI0MiJ9` is `{"key":"42"}`: the
  entries after sequence 42). See [Paged list](#paged-list)
- `reverse`: `true` iterates newest-first
- `filter`: a filter expression restricted to bare audit fields (`outcome`,
  `ledger`, `seq`, `proposal_id`, `timestamp`, `log_seq`, `caller_subject`,
  `order_type`, `idempotency_key`), using the same grammar as `ledgerctl audit list --filter` (e.g.
  `outcome == failure`, `ledger == main`,
  `idempotency_key == retry_123`, `idempotency_key ^= retry_`). String audit
  fields support equality and `in`; `idempotency_key` additionally supports
  prefix matching with `^=`. The fields are
  written without any prefix and resolved against the audit query target
  (EN-1549 — this replaced the old `audit[...]` namespaced syntax, a breaking
  change with no backward compatibility); bare `timestamp` and `ledger` resolve
  to the audit condition only on the audit target, which is why audit fields are
  valid on this endpoint alone. This is the shared `filterexpr` DSL — **not** the
  JSON `QueryFilter` DSL used by prepared queries, which cannot represent audit
  conditions. Filters that need indexed fields are compiled from an audit-index
  snapshot whose Raft certificate covers the fixed main-store snapshot horizon;
  matching `AuditEntry` values are loaded from that same main snapshot.
  Unfiltered reads and sequence-only bounds scan the authoritative audit zone
  directly and do not wait for the asynchronous audit index. A disabled,
  rebuilding, cancelled, or deadline-bound required index fails explicitly
  rather than returning a partial page. The consistency guarantee matches the
  gRPC surface.

**Response**: `{ "data": [ AuditEntry, ... ], "next": …, "previous": …, "hasMore": … }` (list omits per-order `items`).

#### Get Audit Entry

```http
GET /v3/_/audit-entries/{sequence}
```

Returns a single `AuditEntry` by its global sequence, with per-order `items`
populated. Missing sequences return `404`.
### Indexes

Per-ledger and bucket-wide index management. See `openapi.yml` for the exhaustive schema; the flow below covers the create → observe → drop cycle.

**Canonical form**: index identifiers are exchanged as opaque strings produced by `indexes.Canonical` (`internal/domain/indexes/id.go`) — e.g. `metadata:TARGET_TYPE_ACCOUNT:color`, `tx_builtin:TX_BUILTIN_INDEX_TIMESTAMP`, `log_builtin:LOG_BUILTIN_INDEX_DATE`. Only metadata indexes carry a target + key; builtin indexes name a proto enum value.

#### Create an index

```http
POST /v3/{ledgerName}/indexes
Content-Type: application/json

{
  "id": "metadata:TARGET_TYPE_ACCOUNT:color"
}
```

Returns `201 Created` once the FSM has accepted creation. If the canonical index already exists on the ledger, returns `409 Conflict` with `errorCode: "INDEX_ALREADY_EXISTS"`, including while building or retyping. The existing index remains unchanged. An identical batch replay using its retained `Idempotency-Key` returns the original result. Poll `GET /v3/{ledgerName}/indexes/{canonicalId}/status` and wait for `currentVersion > 0` with `pendingVersion == 0` before running queries that need it. After a *retype*, the pre-retype keyspace stays live, so capture `currentVersion` before issuing the change and wait until it has advanced past that value with `pendingVersion == 0` (per-replica version numbers are local and not comparable to `forwardEncodingVersion`).

#### List indexes on a ledger

```http
GET /v3/{ledgerName}/indexes
```

Returns the `Index` registry entries owned by the ledger.

#### Get a single index

```http
GET /v3/{ledgerName}/indexes/{canonicalId}
```

Returns the `Index` registry entry (id, ledger, created_at, forward_encoding_version).

#### Get per-replica index status

```http
GET /v3/{ledgerName}/indexes/{canonicalId}/status
```

Returns the `IndexEntry` — the registry entry joined with the backfill cursor and the per-replica `IndexVersionState` (current + pending version). Use this to poll for backfill completion.

#### Inspect a metadata index

```http
GET /v3/{ledgerName}/indexes/{canonicalId}/inspect?mode=summary
```

Scans the index and returns distinct values, facets, or a summary (`mode=distinctValues|distinct-values|facets|summary`). This route retains `ledger:ReadLedger` because it exposes indexed metadata values; `ReadIndexes` alone cannot call it. Only metadata indexes are inspectable; builtin canonicals return `400`. The `distinctValues` and `facets` modes page in ascending value order with `pageSize` and `cursor`, and return `nextCursor` / `previousCursor` page tokens whose key is the base64url of the encoded value (see [Paged list](#paged-list)).

The deprecated `distinct-values` alias remains accepted, but OpenAPI lists only
the canonical `distinctValues` spelling in its enum to avoid generated SDK enum
collisions.

Omitting `mode` selects `summary`. An explicitly empty or unsupported mode returns
`400` with `errorCode: INVALID_REQUEST`. Omitting `pageSize` preserves the
backend default of 100 for paginated modes. Every supplied `pageSize` must be
an integer in 1..10000, including for summary, which ignores pagination;
empty, malformed, zero, overflowed, and oversized values return `400` with
`errorCode: INVALID_PAGE_SIZE`. These checks happen before backend invocation
so malformed queries cannot silently change meaning or exceed the HTTP page
bound (EN-2905). This HTTP bound does not define a service gRPC inspection
limit; its proto3 page size zero remains unspecified and its omitted enum
selects distinct values.

#### Drop an index

```http
DELETE /v3/{ledgerName}/indexes/{canonicalId}
```

Returns `204 No Content` once the FSM has committed the drop. The drop is
idempotent: an index id with no registry entry on the ledger (never created,
or already dropped) also returns `204` and appends a `DROP_INDEX` log entry.
Only an unknown ledger returns `404`.

#### Bucket-wide index reads

All index registry and status reads require `ledger:ReadIndexes`, for both
ledger-targeted and bucket-wide routes. `ReadLedger` and `ReadOps` alone do not
open these routes. Create and drop require `ledger:WriteIndexes`.

Cluster-wide observability (registry entries whose owning ledger is empty, aggregated indexer progress):

```http
GET /v3/_/indexes                        # ?scope=all (default) | bucket
GET /v3/_/indexes/status?ledger=         # aggregate: LastIndexedSequence, Lag, IndexFileSize
GET /v3/_/indexes/{canonicalId}          # single bucket-scoped Index entry
GET /v3/_/indexes/{canonicalId}/status   # single bucket-scoped IndexEntry
```

The bucket-scoped single-index routes are a hook — no production write hits `SubAttrIndex` with an empty ledger today. The audit index (cross-ledger by nature) lives in a dedicated read-store keyspace and will be exposed on `GET /v3/audit-entries` per EN-1481, not through this hook.

### Signing policy

| Method and path | Scope | Success |
|---|---|---|
| `GET /v3/_/signing-config` | `ledger:ReadOps` | `200`, `{data: {requireSignatures}}` |

The body always carries `requireSignatures`, including `false` when no signed
`SetSigningConfig` order has enabled it. Like `GET /v3/_/signing-keys`, it is a
live read that honors `X-Consistency: stale`. It is a read-only parity route for
the gRPC `GetSigningConfig` RPC; writes still go through `Apply`.

### Event sinks

Event sinks are instance/bucket-wide. No ledger name or ledger selection is
required. All mutations use the same unsigned `Apply` operations as gRPC;
there is no HTTP-specific storage or controller path.

| Method and path | Scope | Success |
|---|---|---|
| `GET /v3/_/events-sinks` | `ledger:ReadOps` | `200`, existing `{data: {sinks, sinkStatuses}}` envelope |
| `POST /v3/_/events-sinks` | `ledger:WriteOps` | `201`, `{data: {name}}` |
| `DELETE /v3/_/events-sinks/{sinkName}` | `ledger:WriteOps` | `204`, no body |

Under the default scope mapping, `ledger:write` grants `ledger:WriteOps`.
Custom mappings can differ. Route guards apply before request decoding or
backend execution. Authentication failures use the standard `401`/`403` errors.

#### Create

The request body is a configuration object directly, without a `data` or
`config` wrapper. `name` and exactly one of `nats`, `clickhouse`, `kafka`, `http`
or `databricks` are required. Shared admission also validates that each new
`Apply(AddEventsSink)` has a name and a type. This applies to native gRPC and
bucket-wide REST Apply. Old committed entries remain replayable.
Configuration fields use protobuf JSON camelCase,
as in the existing GET response. Unknown fields, duplicate fields, multiple
sink types and malformed JSON return `400 INVALID_REQUEST`. The complete
request, including trailing whitespace, is subject to the 4 MiB HTTP body
limit (`413 BODY_TOO_LARGE`). Chunked bodies follow the same rule.

```bash
curl -i -X POST "$LEDGER_URL/v3/_/events-sinks" \
  -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: create-primary-v1' \
  --data '{"name":"primary","nats":{"url":"nats://nats:4222","topic":"ledger.events"},"format":"json","batchSize":64,"batchDelayMs":"10","eventTypes":["COMMITTED_TRANSACTION"]}'
```

```http
HTTP/1.1 201 Created
Content-Type: application/json

{"data":{"name":"primary"}}
```

By default the acknowledgement contains the committed sink name and does not
echo credentials. With `skipResponse=true`, it contains only the global
sequence described in [compact write acknowledgements](#compact-write-acknowledgements). This means the configuration was committed, not that the external
sink has connected or delivered events. Use GET to inspect delivery status.
The GET envelope and protobuf JSON representation follow the current read
contract: annotated sensitive fields and credentials in annotated URL/DSN
fields are redacted on a copy before serialization. The stored configuration
remains unchanged.

The [OpenAPI contract](../../../../../openapi.yml) describes all fields. These
examples are directly usable as POST bodies for the other supported types:

```json
{"name":"analytics","clickhouse":{"dsn":"clickhouse://clickhouse:9000/default","table":"ledger_events"}}
```

```json
{"name":"broker","kafka":{"brokers":["kafka:9092"],"topic":"ledger.events","tls":true,"saslMechanism":"PLAIN","saslUsername":"user","saslPassword":"<password>"}}
```

```json
{"name":"webhook","http":{"endpoint":"https://example.com/events","secret":"<hmac-secret>"}}
```

```json
{"name":"warehouse","databricks":{"serverHostname":"adb-example.azuredatabricks.net","httpPath":"/sql/1.0/warehouses/example","catalog":"main","schema":"default","table":"ledger_events","token":"<pat>"}}
```

For Databricks OAuth M2M, replace `token` with
`"oauthM2m":{"clientId":"<id>","clientSecret":"<secret>"}`. These two
authentication fields are mutually exclusive. Sink implementations other than
HTTP require their corresponding server build tags; HTTP accepts the same
configuration variants as gRPC, without probing the external sink at creation.
Configuration acceptance does not guarantee external connectivity.

Optional common fields are `format`, `batchSize`, `batchDelayMs`, `eventTypes`
and `controllerId`. Omitted or zero batching values use emitter defaults
(64 events, 10 ms). Omitted format uses JSON. `batchDelayMs` is a protobuf
64-bit integer: clients should send a decimal string; a JSON integer is also
accepted. `eventTypes` accepts protobuf enum names; an omitted or empty array
selects all events. The current event names are `COMMITTED_TRANSACTION`,
`REVERTED_TRANSACTION`, `SAVED_METADATA`, `ACCOUNT_METADATA_UPDATED`,
`DELETED_METADATA`, `CREATED_LEDGER`,
`DELETED_LEDGER` and `SKIPPED_ORDER`. Business validation remains owned by Apply:
for example, `batchSize > 100000` returns `400 SINK_BATCH_SIZE_TOO_LARGE`.
This adapter does not introduce new validation of external URLs or credentials.

An existing name returns `409 SINK_ALREADY_EXISTS`, even for the same
configuration. It never replaces a sink or changes its controller identity.

#### List

```bash
curl "$LEDGER_URL/v3/_/events-sinks" -H "Authorization: Bearer $TOKEN"
```

For example, a configured sink may return:

```json
{"data":{"sinks":[{"name":"primary","nats":{"url":"nats://nats:4222","topic":"ledger.events"},"format":"json","batchSize":64,"batchDelayMs":"10","eventTypes":["COMMITTED_TRANSACTION"]}],"sinkStatuses":[{"sinkName":"primary","cursor":"42"}]}}
```

Status entries depend on emission progress; a just-created sink need not have
one yet. Empty/default protobuf fields can be omitted.

#### Delete and controller ownership

```bash
curl -i -X DELETE "$LEDGER_URL/v3/_/events-sinks/primary" \
  -H "Authorization: Bearer $TOKEN" \
  -H 'Idempotency-Key: remove-primary-v1'
```

Successful deletion returns `204 No Content`. An unknown name returns
`404 SINK_NOT_FOUND`. Encode the raw sink name as one URL path segment;
encoded slashes are decoded once.

Controllers can store their opaque identity in POST's `controllerId`, then
pass it as a DELETE query parameter:

```http
DELETE /v3/_/events-sinks/controlled?controllerId=event-sink-cr-uid
```

Apply compares that nonempty identity with the current configuration atomically.
A mismatch returns `409 SINK_CONTROLLER_MISMATCH` and keeps the sink intact.
Omitting `controllerId`, or passing an empty value, retains the existing gRPC
unconditional removal semantics. The identity is a concurrency precondition,
not an additional authorization scope or an authenticated owner claim.
Malformed query encoding or repeated `controllerId` parameters return
`400 INVALID_REQUEST` before Apply; they cannot become unconditional removal.

#### Retry identity and errors

Both mutations forward the optional `Idempotency-Key` header to the existing
bucket-wide Apply idempotency mechanism. Retry an ambiguous outcome with the
same key and identical operation. While the record is retained, an identical
retry returns the original success (`201` for creation, `204` for deletion),
without reapplying the mutation. Reusing a key for a different operation returns
`409 IDEMPOTENCY_KEY_CONFLICT`. Without a retained key, duplicate creation is a
conflict and repeated deletion is not-found. Use distinct keys for distinct
operations, including recreation after deletion.

All errors use `{errorCode, errorMessage}`. For example:

```json
{"errorCode":"SINK_ALREADY_EXISTS","errorMessage":"event sink already exists: primary"}
```

Both mutations can return `429 WRITES_BLOCKED_DISK_FULL` or
`429 SEQUENCE_EXHAUSTED` with the JSON error envelope and no `Retry-After`.
See the [resource-exhaustion response matrix](#resource-exhaustion-response-matrix)
before deciding whether a retry can help.

Leader unavailability follows the standard `503` and `Retry-After` contract;
internal failures retain the existing sanitized `500` response. Neither failure
proves that a submitted operation did not commit.

### Cluster

Cluster operations are available via the `ClusterService` gRPC API (port 8888) and the `ledgerctl cluster` CLI commands.

**Available RPCs**:
- `GetClusterState`: Current Raft cluster state (leader, voters, learners)
- `GetDiskUsage`: Local node disk usage
- `GetNodeTime`: Node's physical clock time
- `TransferLeadership`: Transfer Raft leadership to another node
- `Backup`: Point-in-time backup as tar archive
- `AddLearner`: Add a non-voting node to the cluster
- `PromoteLearner`: Promote a learner to full voter

### Health

#### Health Check

```http
GET /health
```

**Response**: `200 OK` (no body)

### Debug Endpoints

The API exposes pprof endpoints for debugging and profiling:

- `GET /debug/pprof/` - Index page
- `GET /debug/pprof/profile` - CPU profile
- `GET /debug/pprof/heap` - Heap profile
- `GET /debug/pprof/goroutine` - Goroutine dump
- `GET /debug/pprof/trace` - Execution trace

## gRPC API

The gRPC API provides a programmatic interface for interacting with the ledger cluster. It uses a unified `BucketService` with the `Apply` method for all write operations.

**Key features:**
- Unified `Apply` method for all write operations (create ledger, transactions, metadata)
- Batch operations support
- Automatic request forwarding from followers to leader
- Idempotency key support

For detailed documentation, examples, and client code, see [gRPC API](grpc-api.md).

## Service Interfaces

### Controller

The main interface for read and write operations:

```go
// internal/application/ctrl/controller.go
type Controller interface {
    Apply(ctx context.Context, requests ...*servicepb.Request) ([]*commonpb.Log, error)
    GetAccount(ctx context.Context, ledger string, address string) (*commonpb.Account, error)
    GetTransaction(ctx context.Context, ledger string, txID uint64) (*commonpb.Transaction, error)
    GetLedgerByName(ctx context.Context, name string) (*commonpb.LedgerInfo, error)
    ListLedgers(ctx context.Context) (data.Cursor[*commonpb.LedgerInfo], error)
    ListTransactions(ctx context.Context, ledger string, pageSize uint32, afterTxID uint64) (data.Cursor[*commonpb.Transaction], error)
}
```

### Routed Controller

The `RoutedController` wraps the `Controller` to handle leader forwarding:
- **Write operations** (`Apply`): Forwarded to the leader via gRPC if the node is a follower
- **Read operations** (`GetAccount`, `GetTransaction`, etc.): Served locally from the Pebble store

## Request Forwarding

### Principle

When a node receives a write request but is not the leader:

1. The node checks if it is leader
2. If not leader, it identifies the leader
3. It forwards the request to the leader via gRPC
4. The leader processes and returns the response

### Implementation

The `RoutedController` checks if the node is the leader. If not, it forwards the request to the leader's service port via gRPC:

```go
// Simplified from internal/bootstrap/controller_routed.go
func (r *RoutedController) Apply(ctx context.Context, requests ...*servicepb.Request) ([]*commonpb.Log, error) {
    if r.isLeader() {
        return r.localController.Apply(ctx, requests...)
    }
    // Forward to leader via ServiceConnectionPool
    leaderClient := r.getLeaderClient()
    resp, err := leaderClient.Apply(ctx, &servicepb.ApplyRequest{Envelopes: servicepb.UnsignedEnvelopes(requests...)})
    return resp.Logs, err
}
```

## Response serialization

The response writer selects the encoder from its payload contract:

| Writer | Encoder | Use for |
|---|---|---|
| `writeOK` / `writeCreated` / `writeOKChecked` / `writePageOK` | request-scoped `encoding/json/v2` (`internal/adapter/json`) | Public custom JSON projections and hand-written DTOs, including nested large integers |
| `writeOK` / `writeCreated` / `writeOKChecked` / `writePageOK` | `encoding/json/v2` | Public DTOs and protobuf messages with generated or hand-written JSON projections |

**The rule: custom JSON projections define the public shape.** Shared writers
receive the request and apply large-integer negotiation automatically. Use
`writeOKChecked` for fallible custom projections. Generated protobuf projections
and hand-written DTOs are both encoded through the same `encoding/json/v2`
path.

The camelCase convention cannot arbitrate between the two — both encoders
satisfy it. Custom projections and nested negotiated types determine which
encoder preserves the public contract.
`internal/adapter/http/encoder_contract_test.go` enforces the split.

Prefer `writeOKChecked` over `writeOK` when the marshaller can fail (e.g. it marshals a metadata map): `writeOK` streams, so a mid-encode failure appends an error object to an already-committed 200.

This was EN-1622: the transactions list and single-log routes sent marshaller-carrying types through `protojson` and shipped `amount: {"v0":"12345"}`, `timestamp: {"data":"1786540255458491"}`, base64 hashes where the contract is hex, and quoted numeric ids.

**Before adding a `MarshalJSON` to a proto type, check the blast radius.** `cmd/ledgerctl/cmdutil/output.go` also prefers a custom marshaller when one exists, so adding one changes CLI output too — and `misc/operator` parses `ledgerctl indexes list --json` with a struct that hard-codes the protojson shape, in a separate Go module that a root `go build ./...` never compiles. For types that need a clean HTTP shape without moving the CLI, use an HTTP-local response DTO instead.

### Ledger-log JSON output

Single-log responses, ledger-log lists, prepared-query `logData`, JSON event
sinks, and `ledgerctl` JSON/YAML output share the same nested `LedgerLog`
encoding: `type`, `data`, and optional `date` and `id`. As in Ledger v2, `data`
contains the payload directly, without a protobuf oneof field-name wrapper.
For example, a created transaction has
`{"type":"NEW_TRANSACTION","data":{"transaction":{...}}}`. The unique `type`
identifies the payload, so clients need only one discriminator dispatch.

The OpenAPI `LedgerLog.data` object explicitly permits additional properties
so generated SDK decoders retain the complete operation payload, including
fields nested under `SystemLog.payload.apply.log`. Without that explicit
declaration, Speakeasy can generate an empty-object decoder that strips every
payload field. The payload remains open rather than an exhaustive union of
typed operation variants (EN-2685).

`SystemLog.payload` separately permits additional properties (EN-2781).
Its typed `apply.log` branch coexists with open-ended sibling variants such as
`createLedger`, `deleteLedger`, `promoteLedger` and `savedLedgerMetadata`.
Generated SDK response decoders must retain these siblings and their complete
nested JSON, including future variant names, in single-log responses,
ledger-log lists and prepared-query `cursor.logData`. JSON events use the same
system envelope. This schema correction changes neither server serialization
nor authoritative audit bytes. Credential-safe read projections remain the
separate EN-1634 contract; SDK field stripping is not a security boundary.
The Go schema regression and codec-reconciled fixture inventory live in
`internal/adapter/http/openapi_spec_test.go` and its `testdata/` directory.

Other opaque object schemas also explicitly allow additional properties:
ledger metadata schemas, transaction account-metadata maps, protobuf JSON
audit/signature fields, event sinks and their statuses, signing keys, and
index responses. `TestOpenAPISpec_NoBareObjects` checks both inline and
component schemas; `DropAction` is the sole intentionally empty object.

| `type` | Payload in `data` |
|--------|-------------------|
| `NEW_TRANSACTION` | Created transaction and optional account metadata |
| `REVERTED_TRANSACTION` | Original transaction ID and compensating transaction |
| `SET_METADATA` | Metadata target and values |
| `DELETE_METADATA` | Metadata target and key |
| `SET_METADATA_FIELD_TYPE` | Metadata field type assignment |
| `REMOVED_METADATA_FIELD_TYPE` | Metadata field type removal |
| `ORDER_SKIPPED` | Reason and optional context |
| `FILL_GAP` | `originalId`: uint64 encoded as a JSON number |
| `CREATE_INDEX` | Index creation payload |
| `DROP_INDEX` | Index removal payload |
| `ADDED_ACCOUNT_TYPE` | Account type addition payload |
| `REMOVED_ACCOUNT_TYPE` | Account type removal payload |
| `UPDATED_DEFAULT_ENFORCEMENT_MODE` | Default enforcement mode update payload |

Metadata logs use `targetType` (`ACCOUNT` or `TRANSACTION`) and `targetId`: a
string account address or an unsigned integer transaction ID, including zero.
EN-1790 replaces the earlier unreleased v3 wrappers and shared
`SET_METADATA` fallback discriminator.

The alignment with v2 is limited to the ledger-log envelope and metadata target
shape. V3 retains typed metadata, colored volumes, and
`revertedTransactionId` plus `revertTransaction` for reversals. System logs and
events retain their enclosing global-log structure. These JSON changes do not
change protobuf messages, persisted data, or audit hashes.

All protobuf signed and unsigned 64-bit scalar fields are emitted as decimal
JSON numbers (for example, `18446744073709551615`), including
`FILL_GAP.originalId`, transaction IDs and metadata integer values. Clients
must preserve full integer precision when reading these numbers; JavaScript
clients should use a lossless JSON-number parser when values can exceed 2^53.

This contract defines an output projection. The internal ledger-log type has
no custom JSON decoder. Metadata integers are emitted as JSON numbers,
and null-valued keys remain present. The emitted JSON does not retain
positive-integer signedness, the distinction between datetime values and
strings, or `NullValue.original`. It is not an audit replay or backup format.

## OpenAPI Documentation

The OpenAPI specification is available in `openapi.yml`. It can be used for:

- Generate client SDKs (using tools like openapi-generator)
- Generate interactive documentation
- Validate requests

### Visualization

Use a tool like Swagger UI or Redoc to visualize the API:

```bash
# With Swagger UI
docker run -p 8080:8080 -e SWAGGER_JSON=/openapi.yml -v $(pwd)/openapi.yml:/openapi.yml swaggerapi/swagger-ui

# With Redoc
npx @redocly/cli preview-docs openapi.yml
```

## Next Steps

To deepen your understanding:

1. [gRPC API](grpc-api.md) - Programmatic API for clients and CLI
2. [General Architecture](../../overview.md) - How the APIs integrate
3. [Data Flows](../../data-flows.md) - Detailed flows of requests
4. [Development](../../../contributing/development.md) - Add new endpoints

## Public HTTP receipts

HTTP clients need to authenticate the public response they actually consume,
including empty acknowledgements and partial bulk failures. Existing `SignedLog`
proofs cover protobuf logs, whose public JSON is lossy and whose opaque payloads
can contain credentials. Exposing those payloads or signing redacted logs under
the same contract would violate confidentiality or audit semantics. A separate,
domain-separated receipt binds the public bytes without exposing authoritative
logs. The default response remains unchanged when clients do not opt in.

Send exactly one nonempty `Formance-Public-Receipt: v1` header on any of the 25
legacy Apply-backed mutation operations declared with that parameter in `openapi.yml`.
The separate atomic `POST /v3/_/apply` route has no receipt contract: its
service response does not expose the replay provenance needed for receipt claims.
These cover ledger create/delete/promote, transaction create/revert/metadata,
account and ledger metadata, metadata schema, account types, indexes, numscripts,
prepared-query mutations, event sink mutations, and atomic or sequential bulk.
Reads, analysis, prepared-query execution and operational probes do not support
receipts. Invalid, repeated or empty negotiation returns 400; unsupported routes
reject before execution. A supported request without a configured response signer
returns 503 before dispatch. Authentication can reject earlier without a receipt.
Request signing, scopes, idempotency and bulk execution semantics are unchanged;
request signing still restricts signed bulk to atomic mode. `skipResponse` is not
an HTTP option; service gRPC response suppression is unchanged.

The response uses the same header name. It is unpadded base64url of JSON with
`keyId`, `payload` and `signature`; payload and signature are standard padded base64
strings. Payload bytes are JSON with these authenticated claims:

| Claim | Meaning |
| --- | --- |
| `version` | `v1` |
| `method` | Exact request method |
| `targetHash` | Lowercase hex SHA-256 of the origin-form request target (escaped path plus raw query, preserving spelling/order) |
| `status` | HTTP status integer |
| `bodyHash` | Lowercase hex SHA-256 of exact public response entity bytes |
| `applies` | Unsigned 64-bit count of backend Apply calls returning successful results |
| `logs` | Unsigned 64-bit sum of logs in those results |
| `replayed` | Unsigned 64-bit count of those results marked Replayed, including forwarded results |
| `sequencesHash` | Lowercase hex SHA-256 of the ordered sequence commitment below |

For each successful Apply in execution order, append its log count as an
unsigned 64-bit big-endian integer, then each returned log sequence in order in
the same format. Hash the concatenation; with no successful Apply, hash the empty byte sequence.
This distinguishes Apply boundaries and zero-log results. It does not provide
inspectable per-log descriptors or prove audit inclusion.

Ed25519 signs the UTF-8 domain `formance.http-public-receipt.v1`, one NUL byte,
and the exact payload bytes, in that order. It uses the existing response
signing key on the serving HTTP node, even when Apply forwards to a leader.
`pkg/httpreceipt.Verify` verifies the header using a trusted public key and the
received method, Ledger-observed origin-form target (`r.URL.RequestURI()`), status
and body. Prefix-stripping gateways require a trusted, configured mapping to that
Ledger-facing target; the receipt does not authenticate the rewrite. Forwarded
headers do not override the signed target. Verify exact payload bytes rather than
reserializing claims. Verify entity bytes after HTTP content/transfer decoding
and before JSON normalization. The 204 body is empty and retains status 204.
Ordinary response envelopes, bigint negotiation and full bulk outcome arrays
remain intact. Receipt-mode ledger creation projects a detached `LedgerInfo`
through `sensitive.Redact` before encoding, so known mirror credentials and
unknown protobuf fields cannot enter the signed public representation. Sink
creation retains its name-only acknowledgement. The source log remains intact.

Only successful Apply results contribute counts; a failed call can have committed
before its error reached the server. Zero counts therefore do not prove absence
of effects. A receipt authenticates the entire public status/body, including
partial bulk errors, without turning the operation into a success. It does not
prove request-body identity, freshness, actor, cluster identity or audit history.
A historical response for the same method and target can still verify. Other
response headers are not authenticated. This is a public response attestation,
not a `SignedLog` or persisted audit record.

The adapter buffers at most 16 MiB of response entity bytes; receipt headers are
limited to 4096 bytes. Buffering/hashing costs O(response bytes), and sequence
hashing costs O(returned logs) with constant digest state, independent of ledger
history. Only opted-in requests pay this response-buffering cost. Serialization,
invalid JSON or overflow after Apply returns an unsigned 500; effects already
committed remain committed. Delivery failure is equally ambiguous. Strict
clients reject missing or invalid proof, including old-node/proxy responses;
verification failure is never rollback or permission to retry unkeyed writes.
Existing route-specific idempotency and retention rules govern recovery.

No proposal, FSM, storage, backup, audit or protobuf representation changes.
Protocol revision remains 40; no migration is required. Deploy support and
trusted serving-node keys before enabling strict clients. See the
[operational recipe](../../../../ops/signing.md#public-http-receipts).
