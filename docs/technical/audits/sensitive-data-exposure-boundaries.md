# Sensitive data exposure audit evidence contract

The [manifest](sensitive-data-exposure-boundaries.json) defines a reusable P1
audit of where secret-bearing values may leave their intended boundary. It owns
confidentiality of representations and propagation paths across public reads,
diagnostics, observability, exports and operator surfaces. It does not decide
who may call an operation, whether a path is root-confined, or whether a
downstream system is trustworthy.

## Preparation and execution gate

This document maintains the domain contract. **Do not run the product audit
merely because this PR merges.** Refresh the field, route, RPC, codec, factory
and test inventory against the exact clean HEAD selected for a later audit,
update stale paths and deduplication context, and obtain a separate execution
decision. The EN-1634 historical read projection is part of that inventory.

At execution time, the trusted outer workflow runs `bash scripts/ai-audit
sensitive-data-exposure-boundaries`, then independently qualifies the raw result
at the same HEAD with `bash scripts/ai-audit-challenge <audit-result>`. Providers
remain read-only leaf workers. They do not launch either workflow, create Jira
issues, change code or publish credentials. Use only synthetic canaries; real
secrets and deployed services are outside this contract.

## Evidence required

Every finding must establish the complete chain:

1. The exact sensitive value class and a unique synthetic representative.
2. Its reachable production ingress or persisted source.
3. Every transformation, alias, wrapper and codec between source and output.
4. The registered public, diagnostic, telemetry, artifact or operator surface.
5. The observer that receives the raw value and why that observer is outside the
   value's intended boundary.
6. The emitted bytes or structured fields containing the raw or reversibly
   encoded canary, paired with a non-sensitive control that proves the intended
   path executed.
7. The invariant and owning root cause, including deduplication against active
   work and neighboring audit domains.
8. A focused reproduction plan and the exact existing coverage gap.

A sensitive-looking field name, a broad manifest glob, an object implementing
`Stringer`, a missing helper call, or an upstream library error that might
contain credentials is not a finding. A test that receives no output also does
not prove redaction; retain a harmless marker to demonstrate that the same
representation path executed. P0/P1/P2 findings require a concrete reachable
path and observable bytes or structured values. When sensitivity or intended
visibility is undocumented, emit an audit question.

## Source-backed contracts

These anchors describe the preparation base. Reconcile them with code, tests,
generated descriptors and authoritative documentation at the audited SHA.

| Contract | Established rule and source anchors | Limits |
| --- | --- | --- |
| A — Sensitivity taxonomy | Secrets include bearer/PAT tokens, OAuth client secrets, SASL/database/object-store passwords, webhook and cluster shared secrets, private signing/TLS key material, and credential-bearing URL components. `misc/proto/common.proto`, `internal/bootstrap/config.go`, sink/mirror/backup configs and operator `Secret` wiring provide concrete fields. | Names, endpoints, key IDs, public keys, certificate chains, secret references and configured-presence state are not automatically secret. Generic PII discovery and arbitrary business payload classification require a separate policy. |
| B — Boundary and reachability | A disclosure exists only when a real registration, error path, serializer, exporter, artifact writer or reconciler moves the value to an observer outside its intended boundary. Follow registrations in HTTP/gRPC bootstrap, sink factories, telemetry modules, CLI commands and operator controllers. | In-memory possession by the component that needs a credential is not exposure. Do not claim that reflection or debug formatting is reachable without a production caller. |
| C — Public projection | API docs define public error sanitization; handlers and service RPCs return ledger, sink, mirror, audit and log representations. Events and mirror configuration owners supply strategies to the startup-built `sensitive.Service`; HTTP/gRPC, historical reads and emitted events receive it through construction. Inventory get/list, HTTP/gRPC, unary/streaming and local/forwarded paths separately, checking that every boundary receives the configured service before wire encoding. | Authorization is owned by `authentication-authorization-boundaries`. API field presence, numbering and HTTP/gRPC parity unrelated to secrecy are owned by `api-boundary-contracts`. An authorized caller still must not receive fields the public contract redacts. |
| D — Diagnostics and telemetry | `http-api.md` permits raw causes in correlated server diagnostics, but this is not permission to record credentials. `internal/adapter/apitrace`, HTTP recovery/error handling, gRPC encoding, sink failure state, logger adapters and `internal/infra/monitoring` are the propagation anchors. | Useful error context and correlation identifiers should remain. Generic log quality, cardinality and observability completeness are outside scope unless they create a confidentiality path. |
| E — Authoritative versus projected data | Audit entries and ledger logs are chain-bound business truth; events and mirror configuration may derive from the authoritative form. Read projections must be detached and must not mutate signed, hashed, persisted, replayed or subsequently emitted objects. Use deterministic audit bytes/hash and later-consumer observations as controls. | Audit/checker soundness, event acknowledgement/cursor behavior and mirror source equivalence retain their existing owners unless the failure is caused by redaction or disclosure. |
| F — Backup and restore | Backup documentation defines complete checkpoints and restore metadata. Inspect whether broad configuration or wrapped errors introduce runtime credentials into artifacts, manifests or status surfaces, and distinguish this from explicitly durable business configuration. | Restore parity belongs to `persistence-restore-replay`; lexical and final-operation path containment belongs to `filesystem-confinement-contracts`. Do not turn content inspection into archive traversal testing. |
| G — Operator secret surfaces | Kubernetes `Secret` objects and `kubectl ledger credentials get-key` intentionally carry secret bytes. Ordinary CR spec/status, Events, Conditions, ConfigMaps, pod metadata, controller logs and general display commands should expose only references, public material, hashes with a justified internal purpose or documented presence markers. | Whether a Kubernetes identity may read a Secret is an RBAC/auth question. Secret creation, rotation and reconciliation durability remain operator/auth/configuration concerns unless they emit the value to an unintended surface. |
| H — Completeness and non-reversibility | The preparation base's `Config.redactedCopy`, JSON/YAML marshalers and redaction regression tests demonstrate value/pointer and absent/present requirements. The same deny-by-default principle must cover every registered variant and actual encoder. | Omission, a fixed placeholder or a presence boolean may be valid. Secret-dependent public lengths, prefixes, encodings or guessable digests are disclosures when they materially reveal the value; internal rollout hashes are not public output by default. |
| I — Root-cause ownership | Assign the finding to the earliest component that wrongly serializes, retains in public state or passes the secret into an unsafe diagnostic. Later transports are evidence, not duplicate causes. | Auth decisions, filesystem containment, general API parity and event delivery have dedicated manifests. Cross-domain paths are valid evidence but must not multiply one defect into several findings. |

Outbound event checks use credential-bearing created-ledger logs. Encode the projected event as JSON and protobuf, require raw and encoded canary absence while retaining event type, sequence, ledger name and safe mirror fields, and compare the original committed log before and after projection. Sink-configuration logs map to an unspecified event type and must be filtered before publication; they are not a redaction oracle. Trace HTTP, NATS and Kafka publication from the shared event constructor; ClickHouse and Databricks use their reduced analytical projection. Event acknowledgement and cursor movement remain owned by the event-delivery domain.

### Historical audit and log read oracle (EN-1634)

`DefaultController.GetAuditEntry`, `ListAuditEntries`, `ListAuditEntriesFrom`,
`GetLog` and `ListLogs` select the detached historical projection in
`internal/application/ctrl/historical_secret_projection.go`. Trace the
registered HTTP and gRPC get/list consumers, including forwarded and checkpoint
reads, to this boundary. Seed distinct sink and mirror credential canaries in
visible log fields, `AuditItem.serialized_order` and signed `ApplyBatch`
payloads. Inspect the emitted protobuf and HTTP JSON bytes,
including nested base64 content, for raw and reversibly encoded canaries while
retaining a harmless entry or log identity control.

The production controller regressions in
`internal/application/ctrl/historical_secret_projection_test.go` cover point
reads, `ListLogs` with an unknown-field canary, and both direct and
indexed/checkpoint audit-list branches. Require
credential absence, omission of signatures when their payload changes, and
unchanged authoritative store bytes. Registered transport paths remain separate
audit checks; a controller test alone does not prove
every serializer. Unknown protobuf fields are removed from public projections
and can change serialized evidence and signatures even without an annotated
credential. Do not treat projected bytes as hash or signature preimages; the
checker and restore must consume the authoritative form.

### Operator backup credential oracle (EN-2060)

`BackupDestination.s3AccessKeyIdFrom` and `s3SecretAccessKeyFrom` carry only
same-namespace Secret name/key references. `buildBackupJob` emits non-optional
`secretKeyRef` environment entries. Exercise scheduled and manual checkpoint
reconciliation and JSON/YAML serialization of Backup, BackupRun, Job and Pod template with
separate synthetic key canaries and a retained bucket control. Require no raw
or serialized/encoded credentials in these resources or S3 command arguments.
Then exercise the production `ledgerctl` environment binder and storage protobuf
builder to prove the credential reaches its intended RPC input. Omitted references
must preserve the server's default AWS credential chain. Fake clients prove the
rendered Pod template, not kubelet resolution or actual Pod propagation.

### CLI sink URL credential projection

The shared sink configuration gate in
`internal/application/admission/validate_order_sink_config.go` still validates
URLs before consensus without including raw URLs in validation diagnostics.

`ledgerctl events list` and the successful local `events add-sink` summary are
independent credential-emitting boundaries: a server-side projection does not
protect the configuration that add-sink renders after submission. Exercise the
registered commands against a local service fixture with separate canaries for
NATS password and token userinfo, HTTP password and passwordless token userinfo,
HTTP credential query parameters, and the ClickHouse driver's `password` query
parameter. Capture human, JSON, YAML, and JSON result-file bytes. Require every
raw and URL-encoded canary to be absent while retaining sink names,
usernames paired with passwords, hosts, topics, and unrelated query controls.
The add-sink oracle must also prove that the original credential-bearing
configuration reached `Apply`, including the exact HTTP endpoint and HMAC
secret; output redaction must not mutate business input. The registered-command
oracle lives in `cmd/ledgerctl/events_url_redaction_output_test.go`. Include
uppercase and mixed-case HTTP(S) schemes. Human add-sink output omits the
Secret row when no HMAC secret is configured; structured output reports
`(none)`. Configured HMAC secrets display as `(set)`.

### PostgreSQL mirror constructor diagnostic oracle

Exercise non-IAM create-ledger admission with an invalid `connect_timeout` and
query password, then the real PostgreSQL constructor and Manager reconciliation
of stored configuration. Capture constructor errors and their entire error
chains plus structured manager logs. Require absence of raw and URL-encoded
passwords, a static invalid-configuration diagnostic and destination ledger
identity, no worker startup, and an unchanged internal DSN. Include userinfo-password,
keyword-password and `sslpassword` controls, malformed DSNs and secret-valued
invalid options. Parsing must fail before source database access. These errors
occur before worker startup; do not claim worker-status replication coverage.
The adapter and manager diagnostic tests own this oracle; admission's mirror
configuration test preserves the accepted non-IAM trigger.

## Explicit connection-format projection oracle

`internal/application/events/public_redaction.go` declares the NATS,
ClickHouse and HTTP sink field registrations;
`internal/application/mirror/public_redaction.go` declares the PostgreSQL and
HTTP mirror field registrations. At startup, `internal/bootstrap/module.go`
passes both `PublicRedactionStrategies` registries to
`sensitive.NewService`, which rejects duplicate or nil strategies.
Enumerate all `sensitive_url`
declarations independently and require a safe representative output for each;
an unregistered annotated field must be fully masked. PostgreSQL keyword syntax
is unsupported by projection and must be fully masked for every field. New
PostgreSQL mirror configurations must fail admission before proposal unless they
have a generic hierarchical URL shape with an explicit scheme. Unknown and
uppercase schemes must pass this shape gate, without invoking the PostgreSQL
driver or reading ambient libpq settings. The worker owns driver-option and IAM
TLS enforcement before credentials are installed. NATS/ClickHouse sink
configurations must use their declared connector URL forms. Errors must never echo
raw input or credential-bearing URL parser errors; exercise the real admission
path and require the original configuration to remain unchanged. Exercise real
`Redact` descriptors and registered public boundaries, not a replacement parser.

Preserve PostgreSQL URL/socket controls, including a port-only authority with a
query-selected socket host, and NATS default-host/port-only URLs. Require safe
port-only NATS values to survive byte-for-byte so operator equality does not
remove unchanged persisted sinks; retain token/password masking independently.
Pathless empty authorities must retain the explicit URL form. Cover the
upper boundary for named hosts, IPv6 hosts and port-only authorities: 65535
remains accepted and safely projected, while 65536 is rejected before proposal
with a credential-free error and fully masked on read. Repeat the boundary
for each position in a comma-separated ClickHouse authority and reject malformed
non-final ports while preserving valid multi-host configuration.
Preserve full masking of legacy keyword
DSNs, including duplicate/escaped passwords and sslpassword; NATS mixed-scheme lists and bare tokens; ClickHouse
multi-host authorities, HTTP transport and encoded HTTP proxy credentials;
HTTP(S) passwordless userinfo; malformed URLs/queries; unsupported cross-format
values; and depth-exhausted proxies. Each query layer is decoded once and proxy
nesting is bounded at eight edges. Decode the projected chain to prove the leaf
at exactly eight edges remains a sanitized URL, while the ninth edge is replaced
wholesale with `xxxxx`, including for deeper chains. Canary absence alone does
not prove the traversal bound. Keep safe hosts/paths/options when supported;
fixed markers are expected for unsupported formats and malformed components.
Retain current/checkpoint gRPC, routed HTTP and CLI output regressions. Compare
original protobufs and detached nested slices before/after projection. No worker,
sink, persistence or signed/audit bytes may be mutated. Strategy regressions live
in `internal/pkg/sensitive/strategies_test.go` and `public_projection_test.go`;
the generic engine lives in `internal/pkg/sensitive/projection.go`.

## Surface inventory required at execution

Before testing, build a matrix with one row per sensitive field and columns for
source, authoritative storage, safe projection, encoders, registered outputs,
diagnostic failures, telemetry, backup/export, CLI and operator rendering. Derive
the rows from current protobuf descriptors and Go structs rather than this
document's historical examples. Derive outputs from router/RPC registration,
factory registries and command wiring rather than filenames alone.

Use a different high-entropy canary for each field. Search emitted raw bytes and
the common reversible encodings actually used by the path (URL escaping,
base64, hex and structured JSON/YAML). Do not spray arbitrary encodings and call
coincidental substrings evidence. An output must also retain a harmless field or
marker proving that the intended path ran.

The matrix must include at least:

- cluster/inter-node authentication and response-signing configuration;
- HTTP, Kafka, NATS, ClickHouse and Databricks sink credentials and failures;
- HTTP/PostgreSQL mirror credentials and projections;
- S3/Azure backup configuration, artifacts and errors;
- ledger, sink, mirror, audit and log get/list representations;
- HTTP/gRPC public errors, correlated logs and span error recording;
- startup/debug config rendering, OTLP, metrics, profiling and flight recorder;
- ledgerctl profiles/config exports/errors and operator CR/status/Event/log paths;
- explicit intended secret outputs as negative controls.

### Pyroscope operator credential oracle (EN-2061)

`Cluster.spec.monitoring.pyroscope` accepts optional `authTokenFrom` and
`basicAuthPasswordFrom` Secret references, never literal credentials. Exercise
neither, either and both references with profiling enabled and disabled. Inspect
serialized Cluster and StatefulSet/Pod templates in JSON and YAML for credential
canary absence, exact required `secretKeyRef` delivery, and non-secret profiling
controls. Inspect both generated and Helm CRDs for removal of literal credential
fields. Reference changes must alter the Pod template without mutating the
source Cluster. Secret content rotation requires an explicit Pod restart; the
operator does not read these secrets or automatically roll on content changes.
The rendering and rollout oracle lives in
`misc/operator/internal/controller/pyroscope_test.go`; the pruning oracle for
both generated and Helm CRDs lives in
`misc/operator/api/v1alpha1/pyroscope_test.go` (`TestPyroscopeCRDSecretBoundary`).

## Rejection and deduplication rules

### HTTP mirror parser error oracle

Malformed credential-bearing HTTP source URLs must be rejected at creation
before Raft, ledger/audit persistence or worker startup, with a safe field-specific
validation error. `internal/application/admission/mirror_http_url_test.go` guards
that ingress. Separately seed persisted malformed configuration to verify runtime
defense for state loaded outside creation admission: it must fail before network I/O and
must not pass raw parser errors into head/batch logs or replicated
`MirrorSyncError`. Removing only `url.Error.URL` is insufficient: the underlying
cause may echo an invalid port or another URL fragment. Preserve a safe parsing
failure marker and ledger identity. The regression in
`internal/application/mirror/worker_diagnostic_test.go` follows
admission rejection, then a seeded persisted configuration through the real
source and worker, serialized technical proposals, real FSM application
and ledger progress reads. `internal/adapter/v2/source_http_diagnostic_test.go`
also checks wrapped causes for malformed path/userinfo escapes, ports and control
characters. Credential-bearing configuration and authoritative audit evidence
remain separate projection surfaces; passing this diagnostic oracle does not
establish their redaction.

### General rules

Reject or downgrade a hypothesis when:

- no registered production path reaches the formatter or observer;
- only a test helper, `%+v` thought experiment or unused codec exposes the value;
- the observed field is a public key, identifier, reference or documented
  presence marker rather than secret material;
- output is the explicit secret retrieval surface being invoked for that purpose;
- the canary appears only in the controlled downstream request that must carry
  it, not in logs, errors, telemetry, responses or artifacts;
- the claim is solely that an unauthorized caller can access an otherwise valid
  representation, or solely that an untrusted path escapes a filesystem root;
- active or landed work already fixes the identical root cause and no distinct
  reachable surface remains at the audited SHA.

Do not reject a disclosure merely because the observer is an operator, a server
log or a trace backend. Those are separate trust domains and often have broader
retention and readership than the source credential. Conversely, do not require
all diagnostics to become empty: preserve non-sensitive operational context and
prove the specific secret is absent.

## Severity guidance

- **P0:** a broadly reachable disclosure of production credentials enabling
  immediate cross-tenant or cluster compromise, with a demonstrated path.
- **P1:** raw reusable credentials or private key material exposed through a
  normal public/operator/diagnostic surface, or included in durable broadly
  distributed artifacts.
- **P2:** a narrower authenticated, failure-only or environment-constrained
  disclosure with concrete useful secret material.
- **P3:** low-impact metadata leakage that still violates an explicit contract.

Missing tests, imperfect abstraction and speculative library behavior are not
severity-bearing findings. Record residual risk when a tagged integration or
external library path cannot be executed, and keep the reproduction plan exact.

## Domain boundaries

The owning audit is determined by the violated oracle:

| Question | Owning domain |
| --- | --- |
| Can this caller enter the route/RPC or obtain this scope? | `authentication-authorization-boundaries` |
| Does a permitted representation expose secret-bearing content? | `sensitive-data-exposure-boundaries` |
| Does HTTP/gRPC/CLI preserve non-secret shape, presence or error semantics? | `api-boundary-contracts` |
| Does a path/archive/peer-controlled name escape its allowed filesystem root? | `filesystem-confinement-contracts` |
| Is an event acknowledged, retried or cursor-advanced correctly? | `event-delivery-contracts` |
| Does backup/restore/replay reproduce the authoritative state? | `persistence-restore-replay` |
| Does the operator converge secret references and rotations durably? | `operator-reconciliation-durability` or `configuration-startup-contracts` |

When one failure crosses several rows, report one root cause here only if
confidentiality is violated. Cite the neighboring effect as impact or evidence
and let the challenge pass reject duplicate ownership.

## EN-2479 audit-key secret boundary

Classify `SubGlobAuditKey` and `TechnicalUpdate_AuditKey` as secret material.
Authorized readers are Raft replicas and backup operators; a plaintext
checkpoint necessarily exposes the key, so backup access control is part of
the design rather than a redaction promise. Public `ClusterConfig`, service
responses, errors, logs, telemetry, manifests and diagnostics must not contain
the raw key. A canary probe must trace actual serializers and distinguish an
authorized checkpoint from an unintended public exposure. Rotation and
external secret storage are outside this revision.

## LedgerInfo read oracle (EN-1635 / EN-2780)

Seed OAuth secrets, HTTP source/OAuth endpoint URL passwords and passwordless
HTTP(S) userinfo tokens, and PostgreSQL URL/query passwords and legacy keyword
DSNs, including escaped quotes, duplicate passwords, sslpassword, empty and
malformed inputs. Exercise routed HTTP get/list and actual service
current/checkpoint get/list controllers
and streams. Serialized canaries must be absent. Non-secret connection fields
must survive for supported URL forms; legacy PostgreSQL keyword DSNs and other
unsupported or malformed formats must be fully replaced with `[redacted]`,
without requiring their connection metadata to survive. Non-secret OAuth/IAM
fields must survive, and original nested scopes/configuration must remain intact
for internal consumers. The shared projection uses the EN-1632/#1977 annotation
contract; check deep clones and unknown-field removal. LedgerInfo configuration
tests alone do not establish the historical audit/log boundary; use the
historical read oracle above. Sink reads retain their own projection contract.

See [LedgerInfo](../architecture/subsystems/api/ledger-info.md) and regressions
in internal/pkg/sensitive/public_projection_test.go, internal/adapter/http/ledger_info_contract_test.go
and internal/adapter/grpc/ledger_info_read_test.go.

### HTTP mirror transport diagnostic oracle

Valid HTTP(S) mirror configurations can carry a passwordless userinfo token.
Exercise both HTTPSource methods with a deterministic failing transport and
raw/escaped tokens plus conventional username/password controls. Include a
transport cause that echoes the URL, so sanitizing only the outer `url.Error`
cannot pass. Follow real client redirects to a transport that fails with distinct
redirect credentials, including passwords masked in net/http's final URL error.
Include malformed redirect targets with distinct credentials and an invalid
escape: parsing fails before `CheckRedirect`, so require the static
`invalid mirror redirect URL` diagnostic and absence of the target and parser
cause throughout the source and worker surfaces. Preserve this case alongside
parseable redirects and direct failures. Cover credentials equal to the replacement marker. Preserve custom redirect
policy, the default redirect limit and cancellation identity. Inspect each
returned error's chain and alternate formatting.
The real worker fixture must capture head and batch logs, accepted serialized
`MirrorSyncUpdate` proposals and applied status. Require raw and encoded canary
absence, retained ledger identity and harmless failure markers, unchanged request
authentication and configured URL, and no ingestion-boundary advancement.
Do not retain unsafe URL error objects behind a safe display string. Keep the
malformed-URL admission/runtime regressions as independent production triggers.
The executable oracles are `TestHTTPSource_TransportDiagnostics`,
`TestHTTPSource_MalformedRedirectDiagnostics` and the worker
transport regression in `internal/application/mirror/worker_diagnostic_test.go`.
This protects newly emitted diagnostics; it does not rewrite historical status
or classify configuration/audit read projections as safe.

## Public receipt projection oracle

Receipt-mode ledger creation adds a public projection boundary before JSON
encoding and hashing. Exercise distinct synthetic mirror credentials and
unknown protobuf fields through the registered creation handler. Require their
absence from public body and decoded receipt envelope/claims, preserved ledger
identity and supported safe connection metadata, and unchanged authoritative
returned protobuf/log bytes. Verify that the receipt commits to the emitted
public body, never a digest of secret-bearing source bytes. Keep event sink
creation's name-only acknowledgement and check bulk outputs independently.

Do not expose opaque SignedLog payloads alongside redacted fields, or sign a
redacted log under the authoritative-log contract. The separate domain signs
public status/body hashes and aggregate counts; it is not audit evidence.
Default non-receipt output is unchanged by this feature. Projection is not an
arbitrary-secret detector for metadata or error text. Cryptographic verification
and exact-byte binding belong to signed-response-integrity; this domain owns
credential absence and nonmutation of authoritative state. See
[the projection contract](../architecture/subsystems/api/sensitive-projection.md#receipt-mode-mutation-responses).
