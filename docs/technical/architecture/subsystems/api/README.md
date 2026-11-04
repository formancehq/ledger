# API

Client-facing transport layers (`internal/adapter/grpc`, `internal/adapter/http`, `internal/adapter/auth`), plus the two packages that carry a failure across them: `internal/adapter/apierr`, the transport-neutral boundary contract every surface reads an error through, and `internal/adapter/grpcerr`, the gRPC encoder/decoder for it and owner of the single `ErrorKind`-to-status-code table. The gRPC service is the primary contract; the HTTP REST surface is a compatibility layer over the same controller.

## Documents

| Document | Description |
|----------|-------------|
| [grpc-api.md](grpc-api.md) | gRPC service, methods, request/response types, full-width cluster and store-metrics node identities, type-owned public error details, unary peer-close normalization and its attribution limit, client examples, and restore-mode service lifetime. |
| [grpc-connections.md](grpc-connections.md) | gRPC connection mechanics, reconnection, and rolling deployment optimizations. |
| [protocol-compatibility.md](protocol-compatibility.md) | Mandatory service protocol revision, client/server rejection behavior, additive signature-algorithm fields, diagnostics, and revision maintenance (EN-1851). |
| [http-api.md](http-api.md) | HTTP endpoint lifecycle and failure shutdown, REST API endpoints, signed transaction request envelopes, instance-wide event sink creation/removal, single-decoding metadata key and path identifier segments, response formats, compact write acknowledgements, type-based large-integer response negotiation, explicit metadata value objects, exact metadata number decoding, ledger-log JSON output and discriminators, error handling, and the `apierr`/`grpcerr` error boundary crossed by a forwarded write. |
| [auth.md](auth.md) | Client JWT authentication (OIDC + Ed25519), verified credential-source attribution across signing-key rotation, scope-based authorization, and the Raft inter-node cluster-secret auth layer. |
| [sensitive-projection.md](sensitive-projection.md) | Detached secret projection, owner-supplied connector strategies and service injection at public boundaries. |
| [historical-secret-projection.md](historical-secret-projection.md) | Historical audit and log secret projection and RC compatibility. |

The [HTTP index inspection contract](http-api.md#inspect-a-metadata-index)
defines accepted modes, omission defaults, and
validation of supplied page sizes before backend invocation (EN-2905).

Interrupted cluster commands on a stopped Raft run return retryable
`Unavailable`; see [gRPC error handling](grpc-api.md#error-handling).
Maintenance rejections retain that status but stop native gRPC retries with a
negative retry-pushback trailer; explicit application recovery loops retain
their own retry policy.

The [HTTP idempotency contract](http-api.md#bulk-identity-and-response-contract)
also covers seven single-request configuration and prepared-query mutations.

Decoded leader errors retain their exact gRPC status through routing wrappers
and streaming cursors. See [forwarding and cancellation](http-api.md#forwarded-writes-and-the-transport-seam)
for the distinction between a decoded rejection and raw transport cancellation.

## Ledger information

[Ledger KV](../kv/) defines the Get/Put/Delete byte-value contract and the
coordinated-stop rollout for its new audited orders.

[LedgerInfo read contract](ledger-info.md) defines HTTP projection, exact counters,
secret-safe current/checkpoint reads and downstream SDK ownership.

## Atomic HTTP batches

[Atomic HTTP Apply](http-api.md#atomic-http-apply) exposes cross-ledger and
configuration batches with per-operation scopes, one retry identity, signed
intent binding and the existing service execution boundary.

## Atomic creation

[Atomic ledger creation metadata](atomic-ledger-creation.md) defines initial metadata, authorization, audit and restore behavior.

## Related

- [Admission](../admission/) — what every write request enters next.
- [Scripting](../scripting/) — numscript library available through the API.
