# Sensitive protobuf projection

Public configuration reads must remove credentials while preserving supported
connection hosts, paths and harmless options. `internal/pkg/sensitive.Redact` builds a detached public view when given
a field-to-strategy registry. Bootstrap constructs one `sensitive.Service`
from registrations supplied by the events sink and mirror configuration owners.
It injects the service into HTTP and gRPC servers, historical reads, and the
event emitter. Bootstrap passes `http.WithRedactor(service)` to the HTTP handler;
handlers constructed without that option leave responses untouched. Each
configured public boundary passes the service to `sensitive.RedactWith`
before wire encoding. It is used by HTTP ledger
get/list and sink reads, service gRPC ledger get/list (including checkpoints)
and sink reads, atomic Apply sink and mirror-ledger creation logs, and outbound
event logs. The CLI HTTP sink renderer uses the same HTTP URL masking helper
for its own display contract. Atomic Apply omits response signatures for
these projected logs because the signed payload retains the original credentials.

## Descriptor traversal and ownership

`common.sensitive` replaces non-empty annotated strings with `[redacted]` and
clears annotated fields of other kinds. `common.sensitive_url` selects a
connection-format strategy for scalar strings and clears other field kinds.
Both annotations act only on a deep clone. Traversal visits nested messages,
oneofs, repeated messages and message-valued maps, and drops unknown wire fields
whose confidentiality cannot be established from the schema. Empty strings stay
empty. Public response-signature envelopes retain their existing schema policy.

The source remains unchanged, including authoritative signed bytes and worker or
sink configuration. Never use the projector to persist records or sign projected logs as audit
evidence. The separate public HTTP receipt may authenticate the final public
response bytes; it does not authenticate an authoritative log. Annotations do not change serialization by
themselves; callers must explicitly project at a read boundary. Diagnostic
sanitization and CLI connector-specific formatting retain their own contracts.

## Explicit connection formats

`internal/application/events` declares the NATS, ClickHouse and HTTP sink
fields; `internal/application/mirror` declares the PostgreSQL and HTTP mirror
fields, including the mirror OAuth token endpoint. Each owner supplies its
field-to-strategy registry when the service is constructed. The service rejects
duplicate or nil strategies, while an unregistered annotated URL is masked in
full. `internal/pkg/connectionurl/redaction` shares URL masking mechanics.
There is no plugin loading or mutable process-wide registry:

| Protobuf field | Format |
| --- | --- |
| `common.PostgresMirrorSourceConfig.dsn` | PostgreSQL URL (`postgres://` or `postgresql://`) |
| `common.NatsSinkConfig.url` | NATS/TLS/WebSocket server URL list |
| `common.ClickHouseSinkConfig.dsn` | ClickHouse native or HTTP(S) DSN |
| `common.HttpSinkConfig.endpoint` | HTTP(S) |
| `common.HttpMirrorSourceConfig.base_url` | HTTP(S) |
| `common.OAuth2ClientCredentials.token_endpoint` | HTTP(S) |

A newly annotated field without a registered format is fully masked. Descriptor
inventory tests require each declaration to have a representative safe output.
This explicit boundary prevents PostgreSQL syntax from being inferred for every
annotated URL and keeps connector policy outside generic protobuf traversal.
A protobuf format option is unnecessary for the current six fields.

PostgreSQL uses URL form, including empty-host/socket connections and port-only
authorities. Legacy keyword DSNs are fully masked rather than scanned. No driver parser loads
ambient credentials, service files or TLS keys. Admission and projection share
the lexical parser in `internal/pkg/connectionurl`. PostgreSQL mirror admission
uses its generic shape gate without a scheme allowlist; projection and sink
policies select supported schemes and whether an empty host is permitted.
A URL accepted by the generic admission gate can still be fully masked on read
and rejected by the worker's PostgreSQL driver.
NATS splits server lists before parsing and masks passwordless token userinfo
on every server. Default-host and port-only URLs such as `nats://:4222`
retain their safe authority so operator reconciliation does not mistake an
unchanged persisted sink for configuration drift. Pathless empty authorities
retain the explicit `://` form. ClickHouse keeps comma-separated hosts in one
authority.
HTTP(S), including ClickHouse HTTP transport and proxy URLs, masks passwordless
userinfo tokens. Password-bearing userinfo retains its username and replaces
the password with `xxxxx`; native ClickHouse and PostgreSQL retain non-secret
passwordless usernames.

Shared URL mechanics mask recognized credential query keys case-insensitively
with dash normalization, including duplicate values. Known `http_proxy` and
`https_proxy` values are projected as HTTP(S) URLs. Each query layer is decoded
once; proxy recursion beyond eight nested edges is replaced with `xxxxx`.
Malformed queries are replaced wholesale with `xxxxx`; unparseable or unsupported
connection formats become `[redacted]`. Explicit ports outside 0–65535 are
rejected for named hosts, IPv6 hosts and port-only authorities alike, including
each host in a comma-separated ClickHouse authority. A malformed
NATS server entry becomes `[redacted]` while valid sibling entries retain their
safe connection details.
The classifier is not an arbitrary secret detector for unknown option names,
path contents or fragments.

Supported safe public output is preserved. Unsupported cross-format values may
become more opaque: for example, a persisted `nats://` value in an HTTP mirror
field is fully masked. New PostgreSQL mirror and NATS/ClickHouse sink
configurations require URL form at admission; see [the validation contract](../admission/validation.md#connector-url-admission).
Routes, envelopes and worker behavior are unchanged. No protobuf/wire or
persisted format changes;
protocol revision 40 remains unchanged and no migration is required. The registrations and policies preserve the existing public output during a rolling
upgrade.

Projection work is bounded by returned configuration size: deep cloning and
traversal remain proportional to message size, field selection is constant,
URL parsing follows string size, and query encoding sorts parameter
keys. Proxy nesting has a fixed depth bound. No storage reads, network calls,
Raft/FSM work or background lifecycle is added.

Sink status messages are sanitized by their producing adaptor and remain
visible. `SinkError.message` deliberately has no sensitive annotation so useful
operational diagnostics survive; mirror and audit diagnostics have independent
annotation contracts.

## Receipt-mode mutation responses

Opt-in public HTTP receipts require a safe public representation before hashing.
Ledger creation projects a detached `LedgerInfo` before JSON encoding, including
known mirror credentials and unknown protobuf fields. The authoritative returned
log and configuration remain unchanged. Default non-receipt output is unchanged.
Event sink creation continues to return only the name; receipts never attach raw
`SignedLog` payloads, which could contain credentials even when visible fields
were redacted. The receipt hashes the emitted public body, not secret-bearing
source bytes. Its separate domain attests public output, not audit evidence.
See [the receipt contract](http-api.md#public-http-receipts).
