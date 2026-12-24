# Service gRPC protocol compatibility

RC.7 removes `ClusterService.CreateCheckpoint` and its operator CLI command
`ledgerctl store checkpoint`. Existing clients calling the RPC receive
`Unimplemented`. Object-store backup and query checkpoint operations remain
available under their existing methods. RC.7 keeps protocol revision 40.

RC.7 removes `ClusterService.IncrementalBackup`. Existing clients calling it
receive `Unimplemented`. Use `Backup` for synchronous completion or
`StartBackup` followed by `GetBackupStatus`. Status and history omit the
backup-kind and segment-count fields from the unreleased history schema.
The first released history entry places `duration_ms` in field 19 instead of
21. Regenerate clients built against earlier RC.7 development revisions. Revision
40 remains in use under the
[RC.7 fresh-storage cutover](../../../../ops/upgrades.md#one-time-compatibility-break-in-rc7).
The backup RPCs return the existing busy-destination error for equivalent
endpoints, and the FSM enforces the rule on every Start.

## Requirement and decision

[EN-1851](https://formance-team.atlassian.net/browse/EN-1851) requires detecting
an incompatible `ledgerctl` before it executes a business operation. Before
`v3.0.0-rc.1`, protobuf fields could be renumbered between development
revisions, and a mismatched request could decode with a different meaning
rather than fail to decode. Build versions and commit IDs do not establish
protocol compatibility.

The approved decision is to **block requests with a different or missing
protocol revision**, using a revision independent of the software release.
Each server supports exactly one revision. There is no negotiation, historical
format support, or bypass flag. An advisory warning would not enforce the
requirement; exact commit matching would also reject builds whose service
contract has not changed. Release SemVer does not currently encode the
compatibility of development revisions. Through RC.6, revision 40 is frozen
and the published gRPC wire contract must remain compatible except for listed
wire exceptions. RC.7 has a one-time
[compatibility exception](../../../../ops/upgrades.md#one-time-compatibility-break-in-rc7).
From RC.8 through the remaining release candidates, the revision shipped with
RC.7 is frozen and the normal wire exception procedure applies again.

`UpdatePreparedQueryRequest` adds a presence-tracked `target` field without
changing existing field numbers or revision 40. Admission requires it and
rejects targetless updates; clients must send the desired target on every
update. The target replaces the stored target atomically with the filter and
determines how public `id` is decoded. RC.7 records the previous and new
target in the update log. The historical
[stopped RC.3-to-RC.4 upgrade](../../../../ops/upgrades.md) addressed
replicas that applied the older filter-only format.

The additive `BucketService.AnalyzeNumscript` RPC (EN-3153) uses new messages
and field numbers and leaves all published fields and RPC behavior intact.
Revision 40 remains unchanged. Older servers return `Unimplemented` to a new
client during a rolling upgrade; clients must wait for the server rollout
before calling the new RPC. The operation has no persisted, Raft, snapshot,
backup, or audit format effect.

The additive `BucketService.GetSigningConfig` RPC (EN-3426) and its
`GET /v3/_/signing-config` route read the existing require-signatures flag
through new messages and field numbers. Revision 40 remains unchanged. Older
servers return `Unimplemented` (HTTP `404`) to a new client during a rolling
upgrade; clients must wait for the server rollout before calling it. The read
has no persisted, Raft, snapshot, backup, or audit format effect.

The signature algorithm fields retain revision 40. Zero selects Ed25519;
current servers reject nonzero algorithms before executing Apply or registering
a key. No second algorithm is enabled. A client requiring another response
algorithm must check the returned envelope
and reject a mismatch. This release's schema-5 signing format requires a
stopped boundary and a fresh store; it cannot replay earlier signed audit
history. Future algorithm activation needs its own consensus and client-impact
assessment before a nonzero key or signature is committed.

RC.7 removes `DiscoveryResponse.response_signing` and renumbers
`server_info`, `cluster_policy`, and `response_signing_keys` to fields 1, 2,
and 3. The old field number and name are not reserved. An earlier client can
misinterpret these fields or fail to decode Discovery; it must use the RC.7
schema and read `response_signing_keys`. The service protocol revision remains
40. The renumbering is listed as a wire exception behind the RC.7 stopped
boundary. See the [RC.7 changelog](../../../../releases/v3.0.0-rc.7.md).
The nested `cluster_policy` message no longer exposes
`capability_activations`; clients that used it must stop reading that field.

The RC.7 mirror promotion guard retains revision 40 and the existing
`PromoteLedgerRequest` message. For promotion proposals, the FSM checks the
replicated source-head observation, ingestion cursor, and synchronization error
after idempotency replay. A failed check has the dedicated
`ERROR_REASON_MIRROR_NOT_CAUGHT_UP` reason and `FailedPrecondition` status.
Audit replay retains recorded results. The RC.7 fresh-storage cutover does not
migrate or replay RC.1–RC.6 promotion orders. Earlier clients can still send
the request and read the gRPC status code. The RC.7 wire exception for
`FailureDetails` field 154 requires regenerated bindings to decode the error
details. See the [client impact](../../../../releases/v3.0.0-rc.7.md#mirror-promotion).

## Wire contract and failure behavior

The additive `CreateIndexRequest.controller_id` and `Index.controller_id`
fields retain revision 40. An omitted controller ID preserves the previous
ownerless behavior. Use the field after the RC.7 fresh-volume cutover. An older
voter would discard it and produce a different registry row and creation log.
The operator sets the Ledger CR UID for initial and later indexes and recovers
ownership from current rows. The field serves as an attribution marker.

`pkg/grpcprotocol.Version` is the compiled service protocol revision, currently
`"40"`. `pkg/grpcprotocol.MetadataKey` is `ledger-protocol-version`. Clients send
exactly one value for this metadata key on every RPC. The Go
`grpcprotocol.ClientOption()` dial option supplies the local revision for unary
and streaming calls. Local `dev` builds carry the same constant without release
ldflags.

The ServiceServer checks the metadata before invoking service handlers,
including `BucketService`, `ClusterService`, and `RestoreService`. Missing,
invalid, duplicate, or different values return gRPC `FailedPrecondition` with a
diagnostic identifying the required revision and metadata key. The error does
not echo client-controlled metadata. No business handler
runs on rejection. Repeating the request with the same client does not fix this
failure: install or build a client implementing the server's protocol.

The check is per RPC, including stream establishment; a prior discovery result
is not authorization for subsequent calls. A connection or backend change does
not reuse a successful compatibility handshake. gRPC's generated unary handler
decodes the request before entering interceptors, so malformed protobuf can
return a decoding error before the compatibility diagnostic. The business
handler still does not execute.

`BucketService.Discovery`, gRPC health, and server reflection are exempt so
clients can diagnose a mismatch. Discovery's `ServerInfo.protocol_version`
and HTTP `GET /_info`'s `protocolVersion` report the server revision.
`ledgerctl version` reports the local revision without connecting to a server.
Restore mode does not register Discovery: its service gate provides the
compatibility error without requiring a preliminary Discovery call, while
health and reflection remain exempt.

Ledger policy integrity checking retains revision 40. `CheckStore`
can emit the additive `LEDGER_INFO_MISMATCH` error type (32)
for ledger identity, deletion state, mode and mirror-source divergence. Existing
field-specific errors remain available and can now identify corruption in either
canonical or global ledger rows, including retained tombstones. Older protobuf
clients can decode the numeric enum value but may not have its symbolic name;
consumers must treat an unknown error type in a check error event as an integrity
failure. The `ValidateRestore` method and messages are removed under the
[RC.6 wire exception](#restore-validation-rpc-removal-at-revision-40). This is
an incompatible removal from the published RC gRPC contract: older clients
calling it receive `Unimplemented`, and regenerated clients no longer expose
it. Operators can call
`CheckStore` after normal startup and before exposing client traffic. Updating
generated bindings provides the new `CheckStore` error name. Request and response
envelopes, existing enum numbers, HTTP routes and protocol metadata are unchanged.
The operator requires a stopped RC.5-to-RC.6 upgrade. Older restore-mode
servers can still require validation before finalization, so complete their
restore or replace them before using the new flow. This behavior change writes
no persisted state and changes no Raft apply semantics, so it requires no data
migration.

The prepared-query `LIST` pagination correction retains revision 40 and the
published protobuf wire contract. Every entry point now defaults zero to 100
and clamps values above 1,000 before pagination and enrichment. Existing clients
that requested oversized pages receive at most 1,000 items and the effective
size in the cursor; they must follow continuation tokens to retrieve remaining
results. No client rebuild or protocol metadata change is required. During a
rolling upgrade, an older server can still return oversized pages until all
servers are upgraded; clients must tolerate either page length. This read-only
correction changes no committed entries, persisted data or Raft apply semantics.
`AGGREGATE_VOLUMES` remains independent of the `LIST` page-size limit.

Revision 6 (EN-2009) makes fresh `CreateIndex` requests strict: an existing
ledger/canonical index identity returns `INDEX_ALREADY_EXISTS` (`AlreadyExists`)
instead of overwriting the registry. Retained batch idempotency retries still
return the frozen outcome. This incompatible semantic change requires matching
clients and servers; apply semantics must agree across every replica.

Revision 5 (EN-1623) removes internal index/coverage details from public
error messages and ErrorInfo metadata while retaining their reasons and status
codes. Internal read failures in restore validation retain `Internal` with a
sanitized correlation message. AuditFailure records retained their diagnostic
message and context until revision 30.

Revision 8 (EN-1771) removes `CreatedIndexLog.initial` and renumbers the
remaining exposed fields. Clients and servers built against revision 7 would
therefore decode the same varint fields with different meanings.

## Client and deployment scope

Enforcement starts with servers implementing EN-1851: they reject old clients
that omit the declaration. Servers predating this gate ignore the new metadata.
The new CLI sends its declaration but performs no compatibility preflight, so
it cannot protect an operation sent to an older, ungated server. Adopt the
updated server and CLI together, and update other service clients as part of
that deployment. This is not a guarantee of compatibility with historical
servers or support for mixed wire-format upgrades.

Every consumer of the service gRPC endpoint must declare its protocol,
including SDKs, automation, `grpcurl`, and internal requests forwarded to a
leader. For example, with a schema implementing revision 40:

```bash
grpcurl -plaintext -H 'ledger-protocol-version: 40' \
  localhost:8888 cluster.ClusterService.GetClusterState
```

Use the revision implemented by the client schema and semantics. Merely copying
the server's advertised value into an incompatible client defeats the check;
metadata is a compatibility declaration, not authentication. JWT, TLS,
authorization, and request-signature requirements still apply independently.

The CLI distributed with the server build is a straightforward way to obtain a
matching client. Different software releases or commits may also work when they
implement the same protocol revision. `ledgerctl upgrade` selects the latest
release in its channel, which may not match the deployed server; it is not a
server-specific compatibility repair.

HTTP consumers do not send this gRPC metadata. Internal forwarding from HTTP
uses the server's service client and is subject to the same gate at the peer.
Nodes with different service revisions can therefore fail forwarded requests;
a matching revision alone does not prove a rolling upgrade safe.
Releases that permit rolling must preserve peer communication, Raft apply and
persisted-state compatibility while old and new servers coexist. An upgrade
across a boundary listed by the operator requires a full stop, with no
mixed-binary window and preserved data.
The separate Raft transport and snapshot server retain their own contracts. See [server upgrades](../../../../ops/upgrades.md).

The revision-specific sections below record historical changes. Descriptions
of earlier revisions explain their behavior at that point; they are not the
current request schema or instructions to downgrade. Use the current `.proto`
files and the [revision maintenance rules](#maintaining-the-revision) for new
client work.

## Apply execution provenance (revision 7)

Every successful `BucketService.Apply` response carries exactly one
`ledger-apply-replayed` trailer, either `true` or `false`. The server derives it
from the FSM's idempotency outcome and preserves it through admission and the
controller. The forwarding client requires this trailer from its leader and
rejects an absent, duplicate, or invalid value. Incoming request metadata is
never used as execution provenance. This is response transport metadata, not a
client-controlled request field, a signed business log, or persisted state.

The follower uses this provenance to skip checkpoint materialization waits for
historical outcomes, including when the first call is still materializing or
the checkpoint has been deleted. New creations retain the local readiness wait
unless superseded by deletion. See the [checkpoint contract](../read-path/query-checkpoints.md#readiness-and-error-contract).
Revision 7 is incompatible with peers that omit or ignore this distinction;
all communicating service clients and nodes must use the matching revision.

## Metadata size limits (revision 8)

Revision 8 adds the replicated metadata ceilings and `METADATA_LIMIT_EXCEEDED`
service error contract. It follows revision 7's Apply execution provenance
changes; clients and servers must use the matching current revision.

## Empty conjunction semantics (revision 9)

Revision 9 reads a `QueryFilter` carrying an `AndFilter` with no children as
vacuously true: it selects the target universe, the same rows as no filter at
all. The `.proto` text is unchanged, so the difference is invisible to a schema
comparison — a revision-8 peer answers the identical payload with an empty page.
`OrFilter` with no children is the empty set at both revisions. See
[query filtering](../read-path/query-filter.md#5-combination-semantics).

## Deleted-ledger write rejection (revision 10)

Revision 10 closes a soft-deleted ledger to every write the service exposes.
`SaveLedgerMetadata`, `DeleteLedgerMetadata`, `SaveNumscript`, the prepared-query
create, update and delete, and `PromoteLedger` answer `LEDGER_DELETED` where a
revision-9 peer applied them and returned success. The `.proto` text is
unchanged and `LEDGER_DELETED` was already part of the error contract, so the
difference is invisible to a schema comparison: only which request produces it
changed. See [deleted ledger data retention](../../../../ops/disk-space.md#deleted-ledger-data-retention).

## Revert-target rejection and its retained outcome (revision 11)

Revision 11 changes what a batch that reverts a transaction it also creates
returns, and what that outcome leaves behind under an idempotency key.

A revision-10 peer answered `COVERAGE_MISS` (`Internal`), because admission
could not declare the volume coverage apply would need and the coverage gate
rejected the order. `KindInternal` failures are never frozen, so the key stayed
free and a later retry could execute.

Revision 11 answers `REVERT_TARGET_CREATED_IN_BATCH` (`InvalidArgument`). That
kind **is** freezable, so the rejection is retained against the key and a retry
replays it instead of re-executing — including a retry issued after the target
transaction was committed independently, which a revision-10 peer could still
execute successfully. The same batch therefore has a different retained outcome
on the two revisions.

The service `.proto` text gains only the `ERROR_REASON_REVERT_TARGET_CREATED_IN_BATCH`
enum value, which is a compatible addition on its own; the incompatibility is the
changed retained outcome, invisible to a schema comparison. The revision also adds
`OrderTechnical.revert_target_digest` to `raft_cmd.proto`. That message is not
part of the service contract — no service RPC carries it; it travels only inside
Raft entries between replicas — so it does not bear on this revision's client
compatibility; apply semantics must still agree across every replica. A stale admission observation of a target that predates the
batch and is otherwise revertable answers the retryable
`STALE_INPUTS_RESOLUTION`, which is not frozen and is unchanged in kind from the
surrounding contract; a target that is unknown or already reverted keeps
answering `TRANSACTION_NOT_FOUND` or `TRANSACTION_ALREADY_REVERTED` as it did on
revision 10, because those checks run first. See
[the revert-target observation](../admission/README.md#revert-target-observation).

## Prepared-query execution errors (revision 12)

Revision 12 classifies invalid prepared-query execution requests as
`InvalidArgument` without structured error information. In particular,
aggregate requests for non-account targets and requests with an unsupported
query mode no longer surface as sanitized `Unknown` failures. A revision-11
client can interpret those status codes differently for retry and operation
handling, so clients and servers must use the matching revision.

## Total caller attribution (revision 13)

Revision 13 replaces the nullable caller identity fields exposed by audit and
forwarding messages with a principal union. Authenticated, anonymous, system,
and authentication-disabled actions now have distinct wire representations,
and authenticated authorization state moved under its principal variant.
Revision 12 clients and servers would decode these field numbers with different
types and must not communicate with revision 13 peers.

## Required caller attribution (revision 14)

Revision 14 makes caller attribution mandatory at the common Apply boundary.
Followers freeze and forward a validated principal, leaders reject missing or
malformed attribution before preload or proposal, and every FSM replica repeats
the same validation for replicated writes before mutation. Direct clients cannot provide
the peer-only forwarding field. This semantic tightening requires revision 14
clients and servers to communicate together.

## Missing-ledger errors (revision 15)

Revision 15 (EN-1568) changes missing-ledger responses from `GetLedgerStats`
and `GetTemplateUsage` to the structured `LEDGER_NOT_FOUND` error. Both still
return gRPC `NotFound`, but now include `ErrorInfo.Reason=LEDGER_NOT_FOUND`
and the ledger `name` metadata; revision 14 returned `NotFound` without
`ErrorInfo` for these RPCs.

This is an incompatible response-semantic change even though the service
protobuf schema is unchanged: revision-14 clients may interpret the structured
reason and metadata differently. All communicating service clients and servers
must be rebuilt with the matching revision. HTTP missing-ledger responses remain 404.

## Filterless prepared-query updates (revision 16)

Revision 16 changes a nil `Apply(UpdatePreparedQuery)` filter from a validation
failure into an explicit removal of the stored filter. The query then matches
every entity in its immutable target. The protobuf wire shape is unchanged, but
a revision-15 peer interprets the identical request differently, so clients,
servers, and every Raft replica must agree on revision 16 semantics.

## Prepared-query cursor without `previous` (revision 17)

Revision 17 removes `PreparedQueryCursor.previous`, which only echoed the
request cursor, and renumbers `next`, `account_data`, `transaction_data` and
`log_data` to 3–6. A revision-16 peer decodes those fields under the wrong
numbers, so clients and servers must agree on revision 17.

## Reverse prepared-query execution (revision 18)

Revision 18 adds `ExecutePreparedQueryRequest.reverse`, which pages `LIST`
results in descending entity order and is rejected with `InvalidArgument` in
`AGGREGATE_VOLUMES` mode. A revision-17 server ignores the unknown field and
answers in ascending order, so a reverse request would silently return the
wrong page; clients and servers must use the matching revision.

## Superuser authentication terminology (revision 19)

Revision 19 renames the privileged JWT claim to `superuser`, the CLI flag to
`--superuser`, and the authenticated caller field to `superuser`. Authorization
semantics and protobuf field number 3 are unchanged, but tokens and credential
configuration must use the new name. Older claims and flags have no aliases;
update clients, servers, OIDC claim mappings, and operator Credentials together.

## Atomic creation metadata (revision 20)

Revision 20 adds typed initial metadata to CreateLedgerRequest and its creation
log. A revision-19 server ignores that request field and acknowledges creation
without the supplied values. Clients, servers and replicas must agree on the
atomic creation semantics; rebuild communicating service binaries together.

## Prepared-query filter shape validation (revision 21)

Revision 21 rejects `Apply(CreatePreparedQuery)` and `Apply(UpdatePreparedQuery)`
with `InvalidArgument` / `FILTER_COMPILATION_ERROR` when a filter leaf has a shape
that never compiles, such as a missing condition value, a missing field reference,
or a builtin field the condition does not serve. A revision-20 server stores such
a query and fails every execution, so peers on the same revision must agree on
which writes are rejected.

## Typed arbitrary-precision volumes (revision 22)

Revision 22 replaces the decimal `string` fields in `Volumes` and
`VolumesWithBalance` with typed arbitrary-precision integers. Non-negative
input/output totals use a canonical minimal unsigned big-endian magnitude;
balances use a sign plus that magnitude and reject negative zero. The HTTP JSON
projection remains exact decimal strings, while protobuf clients must implement
the new typed messages. The representation is unbounded because account color
collapse may sum several independently bounded `Uint256` buckets beyond 256
bits.

## Numscript metadata rendering and VM execution (revision 23)

Revision 23 changed account-typed Numscript metadata from `@merchants:acme`
to `merchants:acme` and introduced VM execution. It also moved static compile
failures from FSM apply to admission, reported as
`ERROR_REASON_NUMSCRIPT_COMPILE_ERROR`. These are exposed semantic changes,
so the service revision increment was required. At that pre-release stage,
admission also attached VM bytecode to the internal Raft order. That internal
representation has since been removed; see
[Numscript library upgrades](../../../../ops/deployment.md#numscript-library-upgrades).

## Omitting already-cached Numscript bytecode (revision 24)

Revision 24 was a pre-release intermediate representation: admission could
send a program hash instead of its bytes after its own cache had compiled the
script. Older binaries interpreted that shape differently, so this revision
incremented the service gate. The current internal Raft order carries no
compiled program, program hash, encoded variables, or script hash. These
historical fields are absent from the schema and generated types.

## Two-way page tokens (revision 25)

Revision 25 replaces every list cursor with a page token from
`pkg/pagecursor`: base64url (unpadded) of `{"key": <string>, "back": <bool>}`.
A revision-24 cursor was the raw key itself (a decimal id, an address, a
name, or base64url value bytes for index inspection), which a revision-25
server rejects with `InvalidArgument`, and a revision-25 token is not a raw
key a revision-24 server can parse.

Paged list RPCs publish `x-previous-cursor` beside `x-next-cursor`, and
`PreparedQueryCursor`, `InspectDistinctValues` and `InspectFacets` gain a
previous token (`previous` is `PreparedQueryCursor` field 4, renumbering its
data fields to 5–7). `ListLogs` accepts `ListOptions.reverse`. A back token
serves the page ending strictly before its key in the requested order, so it
is not meaningful to a peer that does not implement it; clients and servers
must use the matching revision.

## Private cluster policy command (revision 26)

Revision 26 removes `Request.set_cluster_policy` from the public
`BucketService.Apply` envelope. At that revision, reconciliation moved to the
server-internal `Admission.AdmitClusterPolicy` entry point and committed an
audited `SetClusterPolicyOrder`. RC.4 moves to an unaudited native
`SetClusterPolicyProposal`. RC.7 starts on fresh storage and drops the former
audited order and log variant.

A revision-25 client can still encode field 28 in `Request.type`, but a
revision-26 server no longer interprets that field as a valid Apply request.
Clients and servers must therefore use the matching revision.

## Current Numscript Raft order (internal pre-release change)

The internal `OrderTechnical` compiled fields were removed. Admission still
validates and predicts using its local VM; FSM apply and audit replay compile
the committed script text or resolved library reference and business variables
with the running binary. This changes only the internal Raft order
representation, not an exposed service request, response, or operation
contract, so it needs no additional service protocol revision.
Semantic changes in a later Numscript library update still need their own
service-compatibility assessment and an upgrade plan for in-flight Raft
entries; the absence of committed bytecode does not make rolling upgrades
safe across such changes.

## Required member identity on AddLearner (revision 29)

Revision 29 makes the target node's 16-byte `instance_id` mandatory on
administrative `ClusterService.AddLearner` requests. A revision-29 server
rejects requests that omit `instance_id` with `InvalidArgument` at the
handler boundary. In practice, a client implementing a different revision will
first be rejected by the protocol-version gate (lines 29-35 above) with
`FailedPrecondition` before reaching identity validation. Clients and servers
must implement the same revision; there is no compatibility fallback.

## Required posting amounts

This is an admission-only request-semantic tightening, not a wire-format
change. Every explicit transaction posting must carry an `amount`. Omitted
amounts return HTTP 400 or gRPC `InvalidArgument`, with the existing
`VALIDATION` reason and message `posting amount is required`. The transaction
endpoint also rejects JSON `null` through admission; atomic Apply rejects it
at its strict JSON decoding boundary.
Explicit zero remains valid. Clients that previously omitted amounts must
send zero explicitly when that is their intent. No client regeneration or
protocol metadata change is needed: revision stays at 40.

The admission error is not serializable and has no new `FailureDetails` arm.
It never enters Raft, the audit chain or the idempotency store. This avoids
introducing a persisted failure variant that an earlier RC cannot decode.
There are no protobuf, storage-schema, backup, snapshot, hash or FSM changes,
and no data migration. Previously committed nil amounts still apply as zero,
including replay, restore and application by old and new voters. Existing
business data and audit history from `v3.0.0-rc.1` and later remain valid.

Rolling upgrades from any earlier RC do not require a new peer capability.
The admission result can differ while binaries coexist: the leader's version
determines whether a missing amount is rejected. A new follower forwards the
request to an old leader before admission, so that leader can still accept it.
The guarantee that malformed requests are refused therefore starts only when
all nodes that may become leader are upgraded.

Rollback needs no data conversion and does not invalidate transactions written
by the new server. It reopens the old acceptance behavior. It neither removes
historical zero transactions nor recovers the caller's missing intent. Correct
clients first and keep explicit amounts throughout upgrade and rollback.
Admission validates before idempotency lookup. A retry of a historical request
with a missing amount is now rejected even if the old server committed it.
Adding zero changes the request's business intent hash. While the original
idempotency key is retained, that corrected payload can conflict with the old
outcome. Read the recorded transaction before deciding whether another write
is needed. Do not blindly replace the key and duplicate a completed operation.
Mixed-binary deployment execution remains a separate release validation gate;
this change's compatibility argument is the unchanged committed execution path.

## Maintaining the revision

Through RC.6, the revision is frozen at `"40"`: do not increment
`pkg/grpcprotocol.Version`. Preserve published gRPC service and method names,
request and response types, protobuf field numbers, wire types, field identity,
and enum numbers so existing clients can call and decode the service. RC.7 may
break this contract. The author of the RC.7 change decides whether to change
the protocol revision. From RC.8 through the remaining release candidates,
keep the revision shipped with RC.7 and preserve its wire contract outside
the normal wire exception procedure. Revision 40 is expected for RC.7.
Record any revision change and the API breaks that ship in the RC.7 changelog.
For each break, describe what existing clients will observe, including whether
they can still call the affected RPC or decode its response where applicable.
The changelog is the client impact assessment for RC.7. A client migration
plan is optional.

RC.7 keeps revision 40 for its targeted RPC removals and lists each removal
as a wire exception. Deploy RC.7 as a fresh cluster.

Outside the RC.7 exception, the author of a service change must identify its
effect on published clients.
Removing or renaming a published RPC, changing its request or response type,
or removing, renumbering, or repurposing a published field or enum value is not
allowed outside a [wire exception](#wire-exceptions) through RC.6 and from
RC.8 through the remaining release candidates. RC.7 may
make such a change under its one-time compatibility exception. Outside that
exception, behavior and configuration changes need documented client impact
and upgrade steps. Reviewers of those changes must check whether a client can
still decode the response and how it must handle any changed result.
Documentation-only changes need no client assessment.

### Wire exceptions

While the revision is frozen, a wire-incompatible change to a gated type can ship at that revision
only as a listed exception, when breaking decoding for existing clients of
that type is accepted. The revision gate cannot protect such a change:
clients built before it pass the gate and misdecode the type, and so does a
node that receives it from a peer on the other side of the change. During the
freeze, a revision bump would reject existing clients on every RPC. For RC.7,
the author chooses whether to keep or change the revision under the one-time
RC.7 exception.

Through RC.6 and from RC.8 through the remaining release candidates, a listed
wire exception needs all of the following in the same PR:

1. An entry in `misc/proto/wire-exceptions.json` naming the declaration, the
   `buf` rule, the finding text up to its documentation link, and a stop.
2. That stop in the operator's `mandatoryStopVersions`
   (`misc/operator/internal/controller/required_upgrade.go`), so nodes on
   either side of the change never run together.
3. The client impact and the upgrade steps in the PR and in
   [the upgrade guide](../../../../ops/upgrades.md).

The stop must be the lowest version the next build of the branch can be
deployed as. The operator stops an upgrade when `from < stop <= to`, so that
stop covers whichever build ships next:

| Latest tag on the branch | Stop to list | Why |
|--------------------------|--------------|-----|
| `vX.Y.Z-rc.N` | `vX.Y.Z-rc.(N+1)` | From an RC, the operator rejects every `-rc` target except the next RC, and the final release sorts above it. |
| `vX.Y.Z` | `vX.Y.(Z+1)-0` | Development, beta and RC builds of the next patch all sort above `-0`. |
| version-line marker `vX.Y.0-0` | `vX.Y.0-0` | Every build of the new line sorts at or above its marker. |

The latest tag is the highest version tag in the target branch's history, as
for [development versions](../../../contributing/release-versioning.md). A tag
that only the change itself carries does not count. A change that targets
`release/vX.Y` only counts tags of that line, because the next line's marker
sits on the branch point.

An exception is permanent. Once the change is merged, `buf` no longer reports
it, so the entry is the only record that its stop is still needed by clusters
upgrading from before the change. Never remove an entry or change its stop.

The stop list orders versions, not commits. Two development builds cut from
the same tag on either side of the change cannot be separated by any entry, so
an upgrade between them rolls.

The service wire contract is separate from the
[persisted-data upgrade guarantee](../../../../ops/upgrades.md#release-requirement-from-v300-rc1).

An additive service field must preserve decoding in both directions. A change
confined to a persisted or Raft message does not automatically change the service
protocol; inspect any shared types exposed through the service API. Existing
persisted and audited data must remain readable, or have a safe migration,
except for the one-time RC.7 reset. See
[protobuf contributor rules](../../../contributing/protobuf.md).

### Automated enforcement

`PROTOCOL_BASE_SHA=<commit> just check-protocol-version` currently enforces the
wire part of the freeze. If an RC.7 change requires different enforcement,
adapt the check and its tests in the PR that introduces the change.
The required `Dirty` check and the `invariants` check run it on pull requests
and merge-queue entries against the target tip, including after a PR changes
base. `agent-check-pr` runs it when `misc/proto/**`, `pkg/grpcprotocol/**` or
the operator's `required_upgrade.go` changes.

1. The current check reads `Version` at the base and in the worktree. Any change fails.
2. The check runs `buf breaking` between the base and the worktree with the
   rules in `misc/proto/buf.yaml` (`WIRE`, `SERVICE_NO_DELETE`,
   `RPC_NO_DELETE`). Deleting, renumbering, or retyping a field is reported;
   adding a field or a wire-compatible widening such as `int32` to `int64` is
   not. `buf` is used only for this classification; code generation stays on
   `protoc`.
3. The check keeps a finding only when its innermost enclosing declaration is
   a gated service (`BucketService`, `ClusterService`, `RestoreService`) or a
   message or enum transitively reachable from one of their RPCs. It uses source
   line and column to distinguish nested declarations on the same line. A
   finding it cannot attribute to a declaration counts when its file declares a
   gated type. Raft-only and persisted-only messages are not counted.
4. A kept finding fails the check unless `misc/proto/wire-exceptions.json`
   lists its declaration, rule and text. A revision bump does not excuse it.
5. The check compares the exceptions file with its content at the base. An
   entry that the base lists must still be listed unchanged, so neither an
   exception nor its stop can be dropped after the change merges.
6. When exceptions are listed, the check reads `mandatoryStopVersions` from
   the operator source without compiling it.
   - On every run, each exception's stop must be in that list.
   - For an exception that the checked change introduces, the stop `S` must
     also satisfy `lower < S <= floor`. `floor` is the stop from the table
     above, taken from the tags reachable from the base commit. `lower` is
     the highest version tag in the repository below it, on any branch, so a
     release tagged elsewhere is still separated.
   - CI passes the target branch as `PROTOCOL_BASE_REF`. Without it, the
     branch is treated as shipping every version line.

   The check fails if the exceptions file has an unknown field, an empty
   declaration, rule or message, or a stop that is not a canonical
   `vX.Y.Z[-prerelease]` version; if the operator list is not a `[]string`
   literal; or if an exception is introduced while no version tag of the
   target branch's line is reachable from the base commit. CI checks out the
   full history with tags.

The check does not detect semantic changes that keep the `.proto` text
unchanged; those remain the author's and reviewer's classification. When a
gated service is added or renamed, update `gatedServices()` in the same PR: the
check fails if a listed service no longer exists.

The gate is a transport admission check. Its metadata and revision are not
persisted, included in audited business intent, or consulted during Raft apply.
It introduces no storage migration or checkpoint-restore state. It does not
validate whether a backup's persisted format matches the restore binary.

## Validation contract

Tests must prove that missing, malformed, duplicate, and different revisions
cannot enter unary or streaming business handlers, while the matching revision
does. Keep diagnostic exemptions usable without a revision. Exercise the real
client/server paths, restoration without Discovery, and internal service
forwarding so the gate cannot make the repository's own clients incompatible.

## Credential-safe LedgerInfo reads (revision 27)

EN-1635 / EN-2780 changes GetLedger and ListLedgers responses, including
checkpoint reads, to detached credential-safe projections. Original mirror
configuration remains available internally. This external read-semantic change
requires matching clients and servers. See [LedgerInfo](ledger-info.md).

## Numscript execution errors (revision 28)

Revision 28 adds `ERROR_REASON_NUMSCRIPT_EXECUTION_ERROR` (`ErrNumscriptExecution`,
`KindPrecondition`, detail in the `detail` metadata key). A script that runs
and fails on its own terms — a negative amount, an allotment that does not sum
to 1, a send-all from an unbounded source, a posting amount wider than 256
bits, and the other script-caused VM errors — returns gRPC `FailedPrecondition`
(HTTP 400) with that reason. Revision 27 returned `Internal` with
`NUMSCRIPT_RUNTIME` for the same requests. The failure is now freezable under
an idempotency key, like `INSUFFICIENT_FUNDS`. Dependency-resolution failures
caused by the script, its vars, or the state it read (an invalid account name,
a missing or mistyped var, mismatched currencies, a bad portion, a division by
zero, a missing or malformed metadata value, a negative balance) return the same
reason. `NUMSCRIPT_RUNTIME` remains for genuine server faults: recovered library
panics, numscript internal errors, and unmapped library errors.

This is an incompatible response-semantic change: a revision-27 client sees a
status code and reason it does not know. Clients and servers must use the
matching revision.

## Flat backup object keys (revision 29)

Backup object keys drop the hardcoded `backups/` segment. The manifest moves
from `<bucketID>/backups/manifest.json` to `<bucketID>/manifest.json`, and
checkpoint and export objects move from `<bucketID>/backups/{data,exports}/` to
`<bucketID>/{data,exports}/`.

The protobuf contract is untouched: no field is added, removed, renumbered, or
retyped. What changes is the interpretation of `bucket_id`. A byte-identical
`Backup` or `StartDownloadBackup` request writes and reads
a different set of object locations against a revision 28 and a revision 29
server. A revision 28 client that passed the gate against a revision 29 server
would publish or look for a manifest the other never reads, so an incremental
backup fails for want of a checkpoint, a restore 404s, or — if both layouts are
present in one bucket — either side silently selects the wrong chain.

This change preceded `v3.0.0-rc.1`. Backups written under the old development
layout were unsupported, so operators had to run a full backup under the new
layout. Releases from the RC onward follow the
[data migration requirement](../../../../ops/upgrades.md#release-requirement-from-v300-rc1).

## Structured audited failures (revision 30)

Revision 30 replaces the persisted `AuditFailure.message/context`,
`IdempotencyFailure.message/metadata`, and `OrderSkippedLog.context` fields
with a stable `reason`, `code`, and `facts` tuple. Audit hashing and
idempotency comparison use that tuple. Read and API paths render presentation
text from it; Numscript execution and compiler diagnostics are not persisted
as failure messages or copied into their public error details. A skipped order
exposes its code and facts in gRPC, HTTP bulk, and
event payloads. This changes exposed log and audit responses, so service
clients and servers must use the same revision.

## Stable public failure details (revision 31)

Revision 31 renders local business error messages and `ErrorInfo.metadata` from
the same explicit stable facts used by the audit chain. Diagnostic `Error()`
text does not enter the public response. Errors
that have no declared reason receive a generic message for their error kind.
The status code and broad reason remain stable. Clients that parsed former
free-form text must switch to the reason and stable fact keys. No persisted
failure format changes between revisions 30 and 31.

## Typed audited failure details (revision 32)

Revision 32 replaces the persisted and service-visible `facts` string maps in
`AuditFailure`, `IdempotencyFailure`, and `OrderSkippedLog` with one shared
`FailureDetails` protobuf oneof. Each arm names a concrete stable failure code
and carries presence-tracked fields with explicit protobuf types; numeric
correlators are `uint64` instead of decimal text. At revision 32, the
containing reason had to match an arm annotation and the code had to name that
arm. Ledger rejects missing arms,
absent required facts, unknown fields, and malformed values
when reading audited failures. HTTP and public
`ErrorInfo.metadata` still render the named facts as strings at their API
boundaries.

The audit hash pre-image now binds the selected arm number alongside the
sorted rendered fact keys and values. Persisted failures from revision 31
cannot be read or verified under revision 32. This change preceded the first RC,
so deployments had to start with fresh state; mixed revisions could not share a
cluster or service connection.

## Contextual metadata validation failures (revision 33)

Revision 33 requires the `key` fact for `METADATA_KEY_INVALID_CHAR` and
`METADATA_VALUE_CONTAINS_NULL_BYTE`. `METADATA_KEY_EMPTY` is a distinct code
whose key is necessarily empty, so it carries no redundant `key` fact. The
validation producer retains the offending key for the other variants. Their
primitive validation sentinels remain available for `errors.Is`, but cannot
be serialized without the key. Account metadata failures also carry `account`;
ledger and transaction metadata failures do not
have an account. The public gRPC error metadata and audited failure details now
include the key on paths that previously returned a bare sentinel. The schema
also removes generic `key` and `account` fields from failure variants whose
producers never supply metadata context. Remaining conditional fields reflect
distinct producer paths. Previously persisted failures with the removed fields
or without a now-required key cannot be read under revision 33.

## Deterministic failure fact shapes (revision 34)

Revision 34 removes all conditionally present fields from `FailureDetails`.
Every scalar fact in a selected variant is required, including empty strings
and zero IDs when those are the actual values. `proto3 optional` remains on
these required fields solely to distinguish an explicitly supplied zero value
from an absent field during validation. The validator requires presence of
every scalar in the selected variant; no per-field required annotation is
needed. Removing `optional` would make a missing fact indistinguishable from
an explicit zero or empty value in proto3.

Distinct variants now represent account-scoped metadata failures, metadata
limits with a known key, direct posting versus Numscript insufficient funds,
Numscript failures with a known numerator or scope, and an unknown script name
versus an unknown exact version. The coarse `ErrorReason` stays the same for
each pair; the stable detail code identifies its precise fact shape. An
unconfigured metadata policy has no key context because validation stops
before selecting an entry. Transaction reference conflicts always include
`existingTransactionId`, even when its value is zero. The changed detail arms
and field numbering require fresh state and a uniform revision 34 cluster.

## Audited versus public failures (revision 35)

Revision 35 removes detail variants for failures that cannot be written to an
audited order outcome. Read aggregation overflow, admission dependency discovery,
execution-plan size, idempotency lookup, write health gates, and audit availability
remain public errors with their existing reason, code, status and fact presentation.
Malformed caller attribution and a maintenance gate can also reject a committed
proposal in the FSM, but both return before the order-audit path; they are not
`AuditFailure` records. Maintenance mode remains a public operational error;
malformed caller attribution is an internal trust-boundary failure with no
public `ErrorReason`. `PRELOAD_UNAVAILABLE` is raised by order processing at
the forwarded order's position when no earlier idempotency outcome exists and
every earlier order applied: it is a retryable preparation interruption with no
audit entry or frozen result.
`STALE_PROPOSAL` and `INVALID_EXECUTION_PLAN` remain typed audited outcomes.

The `FailureDetails` oneof now contains only variants eligible for the audited
projection. Removed arms were renumbered sequentially before the first RC.
This also removes the unreachable bare `validation` arm: it had no
allowed failure reason or producer; concrete validation failures retain their
own typed arms. The service revision changes to 35 because this shared protobuf type
is exposed by gRPC. Existing revision-34 state must be discarded; clients and
servers must use the same revision. Public `ErrorInfo` identifiers and metadata
are unchanged.

## Uncommitted internal proposal failures (revision 36)

Revision 36 removes the `cluster_policy_invalid`,
`cluster_policy_revision_conflict`, and `coverage_miss` arms from the audited
`FailureDetails` oneof. These errors indicate an invalid internal policy
proposal or an admission coverage contract violation. An affected proposal
returns its typed error without an `AuditFailure` entry or frozen idempotency
result; staged order writes are discarded. A corrected proposal can be retried.
At revision 36, successful cluster-policy updates still produced audited orders and the policy
projection was checker-verified. The removed arms were renumbered before
the first RC. This shared gRPC change requires revision 36 on both sides.

## Technical failures outside the audited outcome (revision 37)

Revision 37 removes 22 technical, transient, invariant, and unclassified
variants from the `FailureDetails` oneof. Storage failures, stale admission
observations, missing preload coverage, sequence exhaustion, malformed internal
plans, and inconsistent materialized state now return without an `AuditFailure`
entry or frozen idempotency result. Mirror source sequence gaps are also
retryable after correcting the source. Read-side index and checkpoint readiness
errors retain their public reasons but have no audited detail variant.

Known Numscript compiler and execution errors keep their specific audited
variants. An unclassified compiler failure and an unknown Numscript runtime
failure are not business verdicts. The generic compile and execution fallback
variants are removed; public responses retain their coarse reasons. An
unconfigured committed metadata policy is an internal failure, not a rejection
attributed to the business command. Successful orders still produce audit
entries. This shared protobuf change requires fresh v3 state and revision 37
clients and servers.

## Derive stored failure codes from typed details (revision 38)

Revision 38 removes the redundant `code` field from persisted `AuditFailure`,
`IdempotencyFailure`, and `OrderSkippedLog`. The selected `FailureDetails` oneof
arm is the sole stored source of the stable subcode. Audit hashing binds the
arm number, the explicit facts, and unknown field bytes; checker validation
rejects missing or invalid arms. Public HTTP, bulk skip, audit JSON, and event
responses still render the same `code` from the arm. gRPC `ErrorInfo` continues
to expose the coarse reason and the facts as metadata.
The fields were removed and renumbered before the first RC. This shared
protobuf change requires fresh v3 state and revision 38 clients and servers.

## Derive stored failure reasons from typed details (revision 39)

Revision 39 removes the redundant `reason` field from `AuditFailure`,
`IdempotencyFailure`, and `OrderSkippedLog`. Each `FailureDetails` oneof arm now
declares exactly one `failure_reason` enum value; the selected arm is the sole
stored identity for the failure. The FSM validates that a producer's `Reason()`
matches the arm before persistence. Audit hashing still binds the derived reason,
arm number, and facts. The checker rejects missing or invalid details and
compares idempotency projections against the hash-bound audit outcome.

The request's `skippable_reasons` whitelist remains a list of coarse reasons.
FSM order processing checks the producer's reason against that whitelist, then
validates that it matches the typed details before emitting an `OrderSkippedLog`.
Public HTTP and JSON responses continue to render the same reason, code, and
facts; gRPC clients reading `OrderSkippedLog` derive its reason from `details`.
The removed and renumbered protobuf fields change the service wire format.
This change preceded the first RC, so deployments started with fresh state and
used revision 39 clients and servers together.

## Retry writes while the health verdict is unknown (revision 40)

After a leadership transition, the write gate has no current-term verdict until
the first health poll completes. Revision 40 returns gRPC `Unavailable` without
an `ErrorInfo.reason` during that interval. Clients using the standard retry
policy retry the request. A measured disk block still returns
`ResourceExhausted` with `WRITES_BLOCKED_DISK_FULL`, and a measured clock-skew
block retains its existing response. Admission checks the gate before proposing
an order, so a retry after `Unavailable` cannot duplicate a committed write.
This status change requires revision 40 clients and servers together.

## Exact aggregate totals (wire exception at revision 40)

EN-3332 changes `AggregatedVolume.input` (2) and `output` (3) from `Uint256` to
`BigUint`, so `AggregateVolumes` and prepared-query `AGGREGATE_VOLUMES` serve
exact totals. A total of buckets that each fit in 256 bits, across accounts,
colors, prefixes or rescaled precisions, may exceed 2^256. The
`AGGREGATE_OVERFLOW` reason (60) is removed and reserved.

This is a [wire exception](#wire-exceptions): the revision stays at 40.

- A client built before RC.5 passes the revision check and misdecodes the two
  fields: it fails to decode the response or reads the totals as zero. Clients
  that read aggregate volumes must upgrade with the servers. Every other RPC
  keeps working, which a revision bump would not allow.
- A node misdecodes an aggregate forwarded by a peer on the other side of the
  change in the same way, so RC.5 is a mandatory stopped upgrade from RC.4
  (see [server upgrades](../../../../ops/upgrades.md#exact-aggregate-totals)).

HTTP responses keep their JSON shape and no longer fail with
`AGGREGATE_OVERFLOW`. No persisted, Raft, snapshot or audit format changes.

## Restore validation RPC removal at revision 40

`RestoreService.ValidateRestore` and its request/event messages are removed
under a [wire exception](#wire-exceptions). The revision remains 40. An older
client can still connect, but calling the removed RPC returns `Unimplemented`;
new bindings omit the method. Operators use `CheckStore` after normal startup
when they need business and audit integrity evidence. No restore path runs
Checker before activation.

The operator refuses an in-place RC.6-to-RC.7 upgrade. Start RC.7 with fresh
WAL and data volumes; complete or abandon any in-progress restore on the older
cluster before switching clients. A cluster outside operator control must use
the same fresh-volume boundary. The removal changes no persisted,
Raft, snapshot, backup, or audit format. See the
[upgrade steps](../../../../ops/upgrades.md#restore-validation-rpc-removal).

## Incremental backup RPC removal at revision 40

RC.7 removes `ClusterService.IncrementalBackup` and its request and response
messages under a [wire exception](#wire-exceptions). Older clients calling
that method receive `Unimplemented`; regenerated clients expose only
`ClusterService.Backup` for checkpoint backup. The hidden
`ledgerctl store incremental-backup` alias is also removed. Clients must use
`Backup` and read its checkpoint file counters. The operator refuses to reuse
earlier RC volumes when deploying RC.7, so an older server cannot join that
cluster. The removal changes no current checkpoint, audit or business data
format; backup manifests from earlier RCs remain unsupported.

## Query-checkpoint schedule admission

Revision remains 40. `Apply(SetQueryCheckpointSchedule)` now rejects a parsed
cron with no next occurrence as `InvalidArgument` / `INVALID_CRON_EXPRESSION`
before Raft, instead of accepting it and immediately exhausting checkpoint slots.
The same admission error now applies to `@every` intervals of zero or less;
upgraded schedulers disarm such previously stored intervals without rewriting
them. Positive one-second schedules remain valid and can still fill the limit.
Clients must replace such expressions; no wire or client rebuild is required.
It also rejects a `TZ=` or `CRON_TZ=` prefix other than `UTC` followed by a
space. Invalid expressions return `INVALID_CRON_EXPRESSION`; some are rejected
at admission with no audit entry, others in apply with an audited failure. Stored schedules,
audit entries, Raft commands, snapshots and backups keep their existing format
and apply semantics, including committed schedules accepted by an older leader.
There is no migration. An upgraded scheduler leaves an impossible stored schedule
disarmed without rewriting it. Old leaders retain the bug during a mixed-version
window: delete the schedule before rolling, or upgrade every potential leader.
Already created checkpoints are preserved and must be deleted explicitly if
operators need to reclaim slots. See [cron scheduling](../read-path/query-checkpoints.md#automatic-checkpoint-creation-cron-scheduler).

## Capped index inspection page size

EN-2946 caps `InspectIndexRequest.page_size` at 10000 in the read store, which
HTTP and gRPC share. A request for more than 10000 values or facets returns
10000, `has_more`, and a next cursor. Earlier builds returned the full requested
page. The protobuf text changes only by a comment. Clients that previously
treated the requested page as complete must now follow the cursor to read all
results. This response behavior changes under revision 40 by the RC policy;
the revision is frozen, and the client impact must be documented.

## Cluster node ID width

Cluster status, leadership-transfer identities and both store-metrics request
targets widen their existing fields from `uint32` to `uint64`, retaining names,
field numbers and unsigned-varint wire encoding. Revision 40 remains unchanged. Values through `4294967295`
have the same representation and interpretation in old and new readers.
Older generated readers truncate larger values to 32 bits: IDs `1` and
`4294967297` can appear identical, and an old server can route a high-ID
request to the wrong member. Old CLI builds also reject high transfer and
store-metrics targets.
Structured CLI JSON/YAML output renders these widened fields as JSON numbers,
not decimal strings. Consumers must use lossless integer parsing above 2^53.
Regenerate clients from the updated
schema and update the CLI and every server
participating in status forwarding, leadership transfer or store-metrics routing
before using these operations with IDs above `4294967295`. During rolling
upgrades, those high-ID operations remain unreliable through older servers; complete the rollout first.
This change does not alter persisted member identities, Raft transport,
committed entry application, audit history, snapshots or backups, and requires
no persisted-state migration. Existing configured high IDs remain intact.

## Granular scope naming during the RC line

The 14 Ledger granular authorization labels change from
`ledger:<Resource><Action>` to `ledger:<Action><Resource>`. Clients that send
granular labels in JWTs must request and receive the new labels. The aggregate
`ledger:read`, `ledger:write`, and `ledger:admin` labels retain their meaning,
and the gRPC wire contract remains at revision 40. This authentication behavior
change requires updated token mappings but no client protocol revision change.
Custom and anonymous scope mappings must use the new granular values; see the
[authentication migration](../../../../ops/authentication.md#migration-from-rc1-granular-labels).
Persisted audit snapshots retain the exact effective scope strings captured at
admission, so historical hashes remain verifiable without a storage migration.

### Operational policy (RC.4)

Native policy controls update operational state without business audit entries.
Historical policy orders retain their audit fields and exact hash preimages.
`AuditItem` and service revision 40 are unchanged. Discovery exposes the current
policy. See [proposal payloads](../consensus/proposal-payloads.md) for the full-stop
cutover and backup preservation contract.

## Public audit responses (RC.7)

`BucketService.GetAuditEntry`, `ListAuditEntries` and `events.AuditEvent.audit`
use `AuditEntryView`. Regenerate the gRPC and sink bindings for RC.7.
The service protocol revision remains 40. See the
[public audit view](historical-secret-projection.md) for the response fields.
