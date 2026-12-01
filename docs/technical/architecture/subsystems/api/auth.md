# Authentication and Authorization

## Overview

Authentication on the API surface is **JWT bearer tokens** in the standard `Authorization: Bearer <token>` form, validated either against an OIDC provider's JWKS or a static Ed25519 keyset for development. Authorization is **scope-based** — every API method declares the granular scope(s) it requires, and the token must carry an expanded set of scopes that covers them.

Two distinct auth layers coexist:

1. **Client auth** — JWT, validated on every request, gates the public gRPC/HTTP API.
2. **Inter-node auth (Raft)** — shared cluster secret, not JWT, gates TLS Raft transport between nodes. Optional-mode plaintext is accepted only during migration.

This page covers both. The cryptographic request-signing layer (Ed25519, used to sign batch bodies for tamper-evidence and audit) is a separate concern, documented in [admission / signing.md](../admission/signing.md).

## Client authentication

### Token formats

`internal/adapter/auth/grpc_auth.go:validateToken` accepts two formats:

| Format | Use case |
|--------|---------|
| **OIDC** (RS256, ES256, PS256) | Production. Tokens issued by a configured OIDC provider; signing keys discovered via JWKS. |
| **Ed25519** (EdDSA, self-signed) | Dev / CI / scripts. Static keyset loaded from a JSON file at boot. |

Both formats coexist via a **composite keyset** (`internal/bootstrap/module.go:buildAuthConfig`). EdDSA tokens skip issuer verification (they're self-signed); OIDC tokens go through full issuer + JWKS verification.

The OIDC side trusts `--auth-issuer` followed by `--auth-issuers`, with
duplicates removed (`AuthFlagConfig.TrustedIssuers`). An **issuer keyset**
(`internal/adapter/auth/issuer_keyset.go`) holds one remote JWKS keyset per
trusted issuer. It verifies a token only with the keyset of the issuer its
unverified `iss` claim names, so issuers that share a `kid` cannot vouch for
each other's tokens. A token naming an untrusted issuer fails signature
verification.

The static loader requires every `keyId` to be nonempty and unique by exact
string equality. Repeated entries are rejected even when their keys, scopes and
superuser policies are identical, so one key's signature cannot select another
entry's authorization policy. The duplicate check precedes loading the duplicate
entry's public-key file; an invalid file in an earlier entry can still fail
first. On rejection the loader returns no keyset or policy maps, and
`buildAuthConfig` propagates the error before installing the static/composite
keyset and its scope/superuser maps. This is constructor/startup validation;
per-request scope and superuser checks still use the successfully loaded policy.

### Wire shape

| Transport | Where the token lives |
|-----------|----------------------|
| gRPC | `metadata.FromIncomingContext(ctx)` → `authorization: Bearer <token>` |
| HTTP | `r.Header.Get("Authorization")` |

If no bearer is present, the request is treated as **anonymous** and given whatever scopes are configured via `--auth-anonymous-scopes` (CSV, default empty). For gRPC, this anonymous fallback applies when the authorization metadata is absent or contains a single non-Bearer value. Multiple `authorization` metadata values are rejected as ambiguous before anonymous evaluation. A method requiring a scope not in the anonymous set returns `Unauthenticated` (gRPC) / `401` (HTTP).

### Token validation

`validateToken()` runs on every request — there is **no token cache**. Steps:

1. Decode the token (`grpc_auth.go:validateToken`).
2. Parse claims (`oidc.AccessTokenClaims`).
3. Verify signature against the composite keyset (Ed25519 statics + the JWKS of the issuer the token names).
4. For OIDC, verify the issuer is trusted.
5. Verify expiration.
6. For Ed25519, enforce the key's scope allowlist (`ed25519_keys.go:enforceAllowedScopes`). Each claimed scope must be listed verbatim by the key, or expand through the scope mapping to a non-empty granular set covered by the key's expanded allowlist. A key allowed `ledger:read` can therefore sign a `ledger:ReadTransaction`-only token; an unknown scope never passes by expansion.

The lack of cache is deliberate at this stage — JWKS lookups are local to the in-memory keyset (the OIDC discovery is done once at boot, see below).

### Scopes

`internal/adapter/auth/scopes.go` defines 18 granular scopes:

```
ledger:ReadLedger       ledger:WriteLedger
ledger:ReadTransaction  ledger:WriteTransaction
ledger:ReadAccount      ledger:WriteMetadata
ledger:ReadAudit        ledger:WriteAudit
ledger:ReadOps          ledger:WriteOps
ledger:ReadQuery        ledger:WriteQuery
ledger:ReadCluster      ledger:WriteCluster
ledger:ExecuteNumscript
ledger:ReadIndexes      ledger:WriteIndexes
ledger:ReadLogs
```

`ReadIndexes` grants ledger-targeted and bucket-wide index registry and status reads. Metadata-index inspection still requires `ReadLedger` because it exposes indexed metadata values. `WriteIndexes` grants CreateIndex and DropIndex through HTTP and Apply. Neither scope grants other ledger or ops operations. `ReadLedger`, `ReadOps`, and `WriteLedger` no longer authorize index registry/status reads or index mutations. The default `ledger:read` and `ledger:write` virtual mappings include the new scopes; custom mappings must add them explicitly.

The gRPC `ListLogs` and `SubscribeLogs` methods require `ledger:ReadLogs`. The HTTP ledger log route retains its existing `ReadLedger` policy. `SubscribeLogs` also requires a bearer JWT when authentication is enabled, even if the anonymous mapping grants `ReadLogs`. The interceptor terminates the RPC at the validated JWT `exp`, including while the initial request receive is pending; a reconnect must present a fresh token. The deadline supervisor runs the handler in a separate goroutine and recovers its panics through the standard gRPC panic-reporting path. The peer listener remains an internal trust boundary and does not require a user JWT. The streaming interceptor dispatches method-specific authentication through a registry; the `SubscribeLogs` handler applies this additional JWT lifetime rule after the generated fixed-scope policy. Other streams use the generated policy directly. Service-server options can register further stream authentication handlers before the server starts.

Tokens may carry either **granular** scopes (used as-is) or **virtual** scopes (for example `ledger:read`, `ledger:write`, `ledger:admin`) that expand into a granular set via a configurable mapping. Numscript execution requires `ledger:ExecuteNumscript`, which the default `ledger:write` mapping includes. The mapping can be a JSON file, an environment variable, or a built-in default. Once expanded, only the granular form is consulted at authorization time. [RC.1 migration details](../../../../ops/authentication.md#migration-from-rc1-granular-labels) cover tokens, custom mappings, anonymous grants, and historical audit records.

### Authorization enforcement

Every BucketService and ClusterService RPC declares a typed `common.auth_policy` method option in its protobuf definition. A policy is exactly one of:

- `public: true` for an intentionally unauthenticated RPC;
- `fixed_scope` for a method guarded by one granular scope; or
- `dynamic_resolver` when the required scope depends on the request payload.

`protoc-gen-rpcauth` rejects missing, false-public, unspecified, and unknown policy values during `just generate-proto`. It also emits `commonpb.RPCAuthPolicyForMethod`, whose unknown-method result is a typed error. At public-server startup, Ledger walks the registered service descriptors before binding the listener. BucketService and ClusterService methods must exist in that generated registry; only the exact gRPC health and reflection methods bypass it. This makes adding an RPC without an authentication decision a generation or startup failure.

The public service consumes this inventory in unary and streaming interceptors before generated handlers run. Credential evaluation produces immutable authentication state, then fixed policies check their declared scope. GetIndex, GetIndexEntryStatus, GetIndexStatus, and ListIndexes all require `ReadIndexes`, independent of any ledger filter; the ListIndexes stream is authorized before the handler receives its first request message. The Apply dynamic resolver checks every embedded request, including CreateIndex and DropIndex with `WriteIndexes`. An unparsable signed Apply payload still reaches admission so signature verification keeps precedence over payload parsing.

The public service, loopback-by-default restore service, and Raft transport have distinct trust modes. Restore does not install JWT interceptors. Raft uses its own cluster-secret interceptor.

HTTP fixed-scope routes use `RequireScope` middleware
(`http_middleware.go`). Bulk and `POST /v3/_/apply` instead authorize every
operation through `RequiredScopeForRequest` before dispatch. Atomic Apply
enters the service handler directly, so HTTP must perform these checks itself;
gRPC interceptors are not invoked by an in-process service call. The `/_` path
does not add a read-ops requirement to this dynamic write route.

### Error mapping

| Situation | gRPC | HTTP |
|-----------|------|------|
| No bearer token, anonymous scopes insufficient | `Unauthenticated` | 401 |
| Bearer token invalid (bad signature, expired, wrong issuer) | `Unauthenticated` | 401 |
| Bearer token valid, scopes insufficient | `PermissionDenied` | 403 |

Failures are structured-logged with reason, key ID, remote address, and an OTel span via `grpc_auth.go:logAuthFailure` — so an operator can correlate a 403 to a specific span without parsing logs.

## Anonymous access

`--auth-anonymous-scopes` controls what an unauthenticated request can do. Examples:

| Flag value | Effect |
|------------|--------|
| `""` (default) | Every request must be authenticated. |
| `"*:read"` | Public reads, authenticated writes. |
| `"ledger:ReadLedger,ledger:ReadTransaction"` | Specific anonymous reads, nothing else. |

This is the right setting to relax for embedded / dev deployments without disabling auth altogether.

## Dev-mode bypass

`--auth-enabled` (default `false`) is the master switch. When auth is disabled, credential evaluation and authorization allow every request. **There is no separate `--unsafe-disable-auth` flag** — the default is "off" because the system is designed for explicit opt-in.

## Inter-node authentication (Raft)

Raft transport uses a **shared cluster secret**, not JWT. `internal/adapter/grpc/raft_auth.go:27-75`:

- Each TLS Raft RPC carries `authorization: Bearer <clusterSecret>` in metadata.
- During an `optional` rollout, legacy plaintext Raft RPCs carry no secret
  and are admitted until the listener becomes TLS-only.
- Comparison uses `crypto/subtle.ConstantTimeCompare` to avoid timing attacks.
- If `--cluster-secret` is empty, the legacy "no auth" mode is used. This mode
  is incompatible with `--auth-enabled`, which requires a peer transport
  secret for forwarding.

The cluster secret is reserved for the Raft plane and the dedicated peer service listener used for follower-to-leader forwarding. On TLS connections to the peer listener it is carried in `x-ledger-peer-auth`, separate from the user's `authorization` metadata. Optional-mode plaintext connections carry no peer credential and are not trusted forwarding hops. The public service listener rejects the cluster secret; it is never a direct `ledgerctl` credential. Forwarded user tokens are evaluated at the terminal node. An authenticated peer marks forwarded anonymous callers with `x-ledger-forwarded-anonymous: true`; the terminal node applies its anonymous scopes. Peer calls with neither a user token nor this marker are node-system actions. Auth-disabled snapshots are derived locally. Forwarding trust is derived from an authenticated TLS peer connection, not from client-controlled request fields.

## Caller identity in the audit chain

Every proposal carries a `CallerSnapshot` (proto `common.proto`):

```proto
message CallerSnapshot {
  oneof principal {
    AuthenticatedCaller authenticated = 1;
    AnonymousCaller anonymous = 2;
    SystemCaller system = 3;
    AuthDisabledCaller auth_disabled = 4;
  }
}

message CallerIdentity {
  string subject = 1;
  oneof source {
    string issuer = 2;                // OIDC token issuer URL
    string key_id = 3;                // Ed25519 signing key ID
  }
}

message AuthenticatedCaller {
  CallerIdentity identity = 1;
  repeated string scopes = 2;         // effective scopes at admission
  bool superuser = 3;
}

message AnonymousCaller { repeated string scopes = 1; }
message SystemCaller { string component = 1; }
message AuthDisabledCaller {}
```

It is resolved into an opaque, validated `attribution.Capability` by
`ResolveCallerAttribution()` (`internal/adapter/auth/caller_snapshot.go`), in precedence order:

1. **System actor** — a background action marked with `WithSystemActor(ctx, component)` resolves to a `system` principal (e.g. `query-checkpoint-scheduler`, `mirror`, `events-sink`, `cluster-config`, `idempotency-eviction`, `backup`).
2. **Trusted forwarded snapshot** — a follower authenticated with the peer transport credential sends the authenticated, anonymous, or system snapshot it captured; the leader validates and freezes it before installing an opaque capability in the context. Auth-disabled snapshots are never forwarded: the leader derives the same explicit `auth_disabled` principal locally. Absent forwarded attribution resolves to `cluster-peer`; malformed supplied snapshots are rejected. A snapshot on a non-cluster-internal connection is rejected as spoofing. Plaintext clusters without a cluster secret are not trusted forwarding hops.
3. **Cluster peer** — a request authenticated by the peer transport credential with no forwarded caller resolves to the `cluster-peer` system principal rather than to an anonymous caller with transport-level scopes.
4. **Local authentication state** — otherwise `buildCallerSnapshot()` produces `authenticated` from validated OIDC/Ed25519 claims, `anonymous` from configured anonymous access, or `auth_disabled` when authentication is disabled.

Every admitted write proposal therefore records exactly one explicit principal.
The capability validator requires a concrete principal, a stable credential
source for authenticated callers, canonical sorted unique scopes, and an
allowlisted component for system work. Authenticated identities retain their
subject and stable credential source; an Ed25519 token without `sub` remains
attributable by key ID. Anonymous and authentication-disabled writes are
different values, and system work names its component.

For local JWT credentials, the successful validation path determines the
source: OIDC callers retain the verified issuer even when the JWT header has a
`kid`; static Ed25519 callers retain their signing key ID even when their claims
contain an issuer. The JWT `kid` selects a verification key and is not by itself
an authenticated credential mechanism. Rotating an OIDC signing key therefore
does not change the recorded issuer/subject identity. Both HTTP and gRPC install
the verified static key ID only after all token checks succeed, clearing any
inherited key ID for OIDC callers before capturing attribution.

This correction applies to newly admitted writes. Existing committed caller
snapshots remain authoritative and are not rewritten; their wire format and
validation are unchanged. Mixed-version nodes apply the frozen snapshot exactly
as proposed, including a snapshot captured by an older admission node.

The snapshot enters the audit-chain hash via `BuildHashedHeaderPayload` (see [audit-chain.md](../checker/audit-chain.md)). **It is not re-evaluated downstream** — the FSM, the checker, and any later observer see exactly what admission resolved. A token expiring between admission and FSM apply does not retroactively invalidate the proposal.

### Attribution enforcement and observability

Admission rejects missing or malformed attribution before the write gate,
preload, proposal, or Raft. The FSM repeats the same deterministic validation
before cache rotation or business-state mutation, and the checker rejects an
audit entry whose hash is valid but whose attribution is semantically invalid.
Opaque capabilities and repository invariants restrict capability creation and
system attribution to the authenticated boundary and named producers.

Admission retains post-commit diagnostic signals as a defense-in-depth check:

- `admission.audit.missing_caller.writes` (+ error log) — a proposal reached the observation seam with a missing snapshot or unset principal. This is anomalous because normal resolution is total.
- `admission.audit.empty_caller_subject.writes` (+ info log) — the caller has a user source (key id / issuer) but an empty subject; the entry is still attributable by source.

Only authenticated principals are eligible for the empty-subject signal; system, anonymous, and auth-disabled principals remain explicit without a subject.

## OIDC discovery

`OIDCDiscoveryTimeout` (config `internal/bootstrap/config.go:33-39`, default 10 s) bounds OIDC discovery + JWKS fetches at boot:

- `oidc.Discover(ctx, issuer, DiscoveryEndpoint)` runs once per trusted issuer, each with its own `context.WithTimeout` (`module.go:buildAuthConfig`). Startup fails if any issuer's discovery fails.
- The HTTP client used for JWKS fetches carries the same timeout (`TimeoutHTTPClient`).
- A value of `0` reverts to legacy unbounded behaviour.

This bound is what prevents a slow IdP from stalling node startup indefinitely.

## What is not (yet) here

- **Token cache.** Every request re-validates from scratch. The signature check is cheap (in-memory keyset); for OIDC tokens the JWKS is in memory after discovery, so there is no per-request network call.
- **Refresh tokens.** Tokens are stateless; clients refresh against the provider directly.
- **Service accounts** as a first-class concept. Ed25519 self-signed tokens with a `superuser: true` claim are the practical approximation for scripts and CI today.
- **Per-method audit logging of denials.** Authorization decisions are logged but not audit-chain-bound. Only successful proposals carry the `CallerSnapshot` into the chain — denied calls never reached admission and have no `AuditEntry`.

## Where to look in the code

| Concern | File |
|---------|------|
| JWT validation, scope enforcement | `internal/adapter/auth/grpc_auth.go`, `internal/adapter/grpc/auth_interceptor.go` |
| HTTP auth middleware | `internal/adapter/auth/http_middleware.go` |
| Scope definitions and mapping | `internal/adapter/auth/scopes.go` |
| gRPC policy declarations | `misc/proto/bucket.proto`, `misc/proto/cluster.proto` |
| Generated gRPC policy registry | `internal/proto/commonpb/common_rpc_auth_policy.pb.go` |
| Ed25519 static keyset | `internal/adapter/auth/ed25519_keys.go` |
| Caller-attribution resolution | `internal/adapter/auth/caller_snapshot.go` |
| Capability validation + system allowlist | `internal/domain/attribution/attribution.go` |
| System-actor snapshot + component aliases | `internal/pkg/commands/system_caller.go` |
| Attribution observability | `internal/application/admission/admission.go` (`observeCallerSnapshot`) |
| Raft cluster-secret interceptor | `internal/adapter/grpc/raft_auth.go` |
| Per-issuer OIDC keyset routing | `internal/adapter/auth/issuer_keyset.go` |
| OIDC discovery + composite keyset wiring | `internal/bootstrap/module.go` (`buildAuthConfig`) |
