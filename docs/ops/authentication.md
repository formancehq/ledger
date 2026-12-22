# Authentication & Authorization

The ledger supports optional JWT/OIDC authentication with scope-based authorization. When enabled, public HTTP and gRPC API requests must carry a valid Bearer token issued by a trusted OIDC provider. Authenticated node-to-node forwarding uses the separate peer transport credential described below.

## Quick Start

```bash
export CLUSTER_SECRET="$(openssl rand -hex 32)"

ledger-server run \
  --node-id 1 \
  --cluster-id prod-ledger \
  --bootstrap \
  --tls-mode required \
  --tls-cert-file /etc/ledger/tls.crt \
  --tls-key-file /etc/ledger/tls.key \
  --cluster-secret "$CLUSTER_SECRET" \
  --auth-enabled \
  --auth-issuer https://auth.example.com \
  --auth-service ledger
```

> `--auth-enabled` requires `--tls-mode=required`; the server refuses to start
> with `--tls-mode=disabled` or `--tls-mode=optional` so bearer tokens are never
> exposed to plaintext **on the gRPC service transport**. The HTTP REST-compat
> listener is not covered by `--tls-mode` and must be TLS-terminated separately
> (HTTPS at the ingress/proxy) when authentication is enabled.
> See [Configuration Invariants](#configuration-invariants).

The `cluster-secret` above is the separate inter-node bearer used by Raft and
peer forwarding. It is not a user JWT or an operator `Credentials` key, and
the same value must be provisioned on every node in the cluster.

## CLI Flags

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--auth-enabled` | bool | `false` | Enable JWT authentication and scope-based authorization. Requires `--tls-mode=required` — rejected with `--tls-mode=disabled` or `--tls-mode=optional` |
| `--auth-issuer` | string | `""` | OIDC issuer URL (used for discovery and token validation) |
| `--auth-issuers` | string slice | `[]` | Additional trusted OIDC issuer URLs, comma-separated (env `AUTH_ISSUERS`). Merged with `--auth-issuer` |
| `--auth-service` | string | `""` | Service name prefix for scopes (e.g., `ledger` for `ledger:read`) |

When `--auth-enabled` is set:
1. The server performs OIDC discovery at `<issuer>/.well-known/openid-configuration` for every trusted issuer
2. Downloads each issuer's JWKS (JSON Web Key Set) from its discovered `jwks_uri`
3. Validates JWT signatures, issuer, and expiration on every request
4. Enforces scope-based authorization on all endpoints

### Multiple issuers

The trusted issuers are `--auth-issuer` followed by `--auth-issuers`, with
duplicates removed. The operator sets them from `spec.auth.issuer` and
`spec.auth.issuers`. Startup fails when discovery fails for any trusted issuer.

A token is accepted only if its `iss` claim names a trusted issuer and its
signature verifies against that issuer's JWKS. The keys of one issuer never
validate a token that names another issuer.

## Scopes

The ledger accepts virtual scopes in JWTs and expands them to granular Ledger scopes. When `--auth-service=ledger`, the default virtual scopes are:

| Scope | Operations |
|-------|------------|
| `ledger:read` | All read operations (GET HTTP, List*/Get* gRPC RPCs). Also covers `Barrier`, which is read-after-write tooling but proposes a no-op through Raft, so it is authenticated and requires the `ledger:ReadOps` granular scope (included in the read bundle). |
| `ledger:write` | All write operations (Apply: create/revert transactions, save/delete metadata, create/delete ledgers, set maintenance mode, etc.) |
| `ledger:admin` | Cluster operations (GetClusterState, TransferLeadership, Backup, AddLearner, PromoteLearner, RemoveNode, GetDiskUsage, GetNodeTime) |

If `--auth-service=myapp`, the scopes become `myapp:read`, `myapp:write`, `myapp:admin`.

Granular Ledger scopes use the `ledger:<Action><Resource>` shape:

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
ledger:ReadKV           ledger:WriteKV
```

For index-only delegation, grant `ledger:ReadIndexes` to read ledger-targeted
and bucket-wide index definitions and status, or
`ledger:WriteIndexes` to create and drop indexes. The new scopes do not grant
general ledger reads/writes or ops access. Existing `ReadLedger`, `ReadOps`,
and `WriteLedger` granular tokens no longer grant index registry/status reads
or index mutations; see
[the upgrade notes](upgrades.md#granular-index-scopes) for rolling deployments
and custom scope mappings.

Ledger KV Get requires `ledger:ReadKV`; Put and Delete require `ledger:WriteKV`. The default `ledger:read` and `ledger:write` virtual scopes include them. Custom mapping files replace that default and must add the KV scopes where needed. Ed25519 key allowlists limited to individual granular scopes must also include them. A token limited to `ledger:ReadLedger` or `ledger:WriteLedger` no longer authorizes the KV endpoints; previously accepted granular-only clients must add `ReadKV` or `WriteKV`. Put values remain visible through ledger logs and audit records to callers authorized for those APIs. Existing audit entries retain their captured scope strings and are not rewritten.

### Migration from RC.1 granular labels

RC.1 used `ledger:<Resource><Action>` (for example,
`ledger:TransactionRead`). Replace those labels with
`ledger:<Action><Resource>` (for example, `ledger:ReadTransaction`) in issued
tokens, Ed25519 key allowlists, custom `AUTH_SCOPE_MAPPING` or
`--auth-scope-mapping-file` values, and `--auth-anonymous-scopes`. The old
granular labels are not recognized as effective rights by the new default
mapping. The aggregate token labels `ledger:read`, `ledger:write`, and
`ledger:admin` are unchanged and continue to map to the corresponding new
granular rights. Custom mapping files replace the default mapping, so update
their values before deploying this revision. Ledger-local `*:read` values
expand to all `Read` rights. `*:write` values expand to all `Write` rights and
`ledger:ExecuteNumscript`.

This change does not alter a business storage key or protobuf field. Effective
scope strings are captured in persisted audit `CallerSnapshot` records and
bound into their hashes. Historical records retain their original strings;
verification reads and hashes those stored strings without translating them.
Do not rewrite historical audit entries during the rollout.

## Configuration Invariants

The server enforces the following rules at startup:

- `--auth-enabled` requires `--cluster-secret` so peers can authenticate
  follower-to-leader forwarding. Provision the same secret on every node, as
  described in the [Quick Start](#quick-start).
- `--auth-enabled` requires at least one of `--auth-issuer` or
  `--auth-issuers` (OIDC), or `--auth-ed25519-keys` (Ed25519 key file). The server refuses to start
  without a credential source.
- `--auth-enabled` requires `--tls-mode=required`. Over a plaintext transport
  the bearer JWT/Ed25519 tokens would be sent in the clear and could be
  intercepted and replayed by an on-path attacker, so both
  `--tls-mode=disabled` and `--tls-mode=optional` are rejected at startup —
  `optional` runs a dual listener that still accepts plaintext client
  connections, so it is not sufficient. The inter-node cluster secret has a
  separate rule: it requires TLS to be available, so `disabled` is rejected.
  During `optional`, peers send the secret only over TLS; connections to
  legacy plaintext peers carry no secret and do not gain forwarding trust.
  External API authentication has no opt-out from strict TLS; terminate TLS
  on the ledger process itself even when an ingress or
  service mesh also terminates TLS upstream. Note this guard covers the
  **gRPC service transport** only — `--tls-mode` does not govern the HTTP
  REST-compat listener, which remains plaintext and must be protected by
  separate HTTPS termination (ingress/proxy) when authentication is enabled.
- Setting auth-related flags (`--auth-issuer`, `--auth-ed25519-keys`,
  `--auth-scope-mapping-file`) without `--auth-enabled` is rejected to
  prevent operators from believing authentication is active when it is not.
  `--auth-issuers` is not part of this check: it is ignored when
  authentication is disabled.

## Unauthenticated Endpoints

The following endpoints are always accessible without authentication:

- **HTTP**: `/health`, `/livez`, `/readyz`, `/clusterz`
- **gRPC**: `grpc.health.v1.Health/*`, `BucketService.Discovery`, gRPC reflection

## Anonymous Scopes (writes-only mode)

By default, every request must authenticate. To open up a subset of operations to unauthenticated callers — typically: **all reads public, writes still authenticated** — declare *anonymous scopes*.

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--auth-anonymous-scopes` | string | `""` | Comma-separated granular scopes (or `*:read` / `*:write` wildcards) granted to requests without a bearer token |

The writes-only configuration is:

```bash
ledger-server run --auth-enabled --auth-issuer https://auth.example.com \
  --tls-mode required --tls-cert-file /etc/ledger/tls.crt --tls-key-file /etc/ledger/tls.key \
  --cluster-secret "$CLUSTER_SECRET" \
  --auth-anonymous-scopes "*:read"
```

Semantics:

| Request | Token | Outcome |
|---------|-------|---------|
| Read endpoint | Absent | **200** — anonymous covers the required `*:read` scope |
| Read endpoint | Invalid (bad signature, expired, malformed) | **401** — a broken token is a client error, never silently ignored |
| Read endpoint | Valid with `ledger:read` or a matching granular read scope | 200 — the token's scopes apply (no anonymous merging) |
| Write endpoint | Absent | **401** — anonymous does not cover writes |
| Write endpoint | Valid with `ledger:write` or a matching granular write scope | 200 |
| Write endpoint | Valid without write scope | 403 |

Equivalent scope-mapping JSON (`--auth-scope-mapping-file`):

```json
{ "anonymous": ["*:read"] }
```

Both forms are supported — the CLI flag is shorthand for the JSON entry.

When neither is set, the behavior is identical to before (every request must authenticate, no regression possible).

Note: `/debug/pprof/*` endpoints require the `ledger:ReadOps` scope when authentication is enabled.

## gRPC Authentication

gRPC clients must include the JWT token in the `authorization` metadata:

```go
md := metadata.Pairs("authorization", "Bearer <token>")
ctx := metadata.NewOutgoingContext(ctx, md)
```

Ledger's internal peer listener uses a separate `x-ledger-peer-auth` metadata
value for node-to-node transport authentication. It is not a user credential
and is never accepted as a JWT on the public gRPC listener. Forwarded requests
carry the original user JWT in `authorization`, which is evaluated by the node
that executes the operation. An authenticated peer marks forwarded anonymous
requests with `x-ledger-forwarded-anonymous: true`; the executing node applies
its own anonymous scopes. Peer calls without either caller marker are internal
node actions.

## HTTP Authentication

HTTP clients must include the JWT token in the `Authorization` header:

```
Authorization: Bearer <token>
```

## Ed25519 Key-Based Authentication

For machine-to-machine deployments without an OIDC provider, the server supports Ed25519 key-based authentication. Clients sign JWT tokens (EdDSA, RFC 8037) with their private key, and the server verifies with configured public keys.

Both OIDC and Ed25519 modes can coexist. When `--auth-ed25519-keys` is configured, a composite key set routes EdDSA tokens to the static key set and others to the OIDC key set.

### Server Setup

1. Generate a keypair:

```bash
ledgerctl auth generate-key ./keys
```

2. Create an `auth-keys.json` config file:

```json
{
  "keys": [
    {
      "keyId": "<key-id-from-step-1>",
      "publicKeyFile": "./keys/pubkey.hex",
      "scopes": ["ledger:read", "ledger:write"]
    }
  ]
}
```

3. Start the server with Ed25519 authentication, using the same inter-node
secret on every member (generate it as in the [Quick Start](#quick-start)):

```bash
ledger-server run \
  --auth-ed25519-keys auth-keys.json \
  --cluster-secret "$CLUSTER_SECRET" \
  --tls-mode required \
  --tls-cert-file /etc/ledger/tls.crt \
  --tls-key-file /etc/ledger/tls.key \
  --bootstrap --node-id 1 --cluster-id test
```

Setting `--auth-ed25519-keys` automatically enables `--auth-enabled` unless `--auth-enabled=false` is explicitly set.

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--auth-ed25519-keys` | string | `""` | Path to JSON file with Ed25519 public keys and scopes |

Every entry must have a nonempty `keyId`, and each exact ID must be unique
throughout the file, including entries with identical keys or policies. A
duplicate rejects startup with an error naming the ID. Ledger processes entries
in order: it rejects a duplicate before reading that entry's public-key file,
but an invalid file in an earlier entry can fail first. A rejected configuration
publishes no static keyset or scope/superuser policy maps.

### Client Usage

1. Generate a JWT token:

```bash
TOKEN=$(ledgerctl auth generate-token \
  --signing-key ./keys/seed.hex \
  --key-id <key-id> \
  --subject ci-bot \
  --scopes ledger:read,ledger:write \
  --expiration 1h)
```

2. Use the token with ledgerctl:

```bash
ledgerctl --auth-token "$TOKEN" ledgers list
# Or via environment variable:
LEDGERCTL_AUTH_TOKEN="$TOKEN" ledgerctl ledgers list
# Or read from a file:
ledgerctl --auth-token @token.txt ledgers list
```

### CLI Commands

| Command | Description |
|---------|-------------|
| `ledgerctl auth generate-key <dir>` | Generate an Ed25519 keypair |
| `ledgerctl auth generate-token` | Generate a signed EdDSA JWT token |

**generate-token flags:**

| Flag | Required | Default | Description |
|------|----------|---------|-------------|
| `--signing-key` | yes | | Path to Ed25519 seed file |
| `--key-id` | yes | | Key ID matching the server config |
| `--subject` | yes | | JWT subject claim |
| `--scopes` | no | | Comma-separated scopes |
| `--expiration` | no | `1h` | Token validity duration |
| `--superuser` | no | `false` | Include superuser-mode claim (grants all scopes; key must allow it) |

### Scope Enforcement

Ed25519 keys have a per-key scope allowlist defined in `auth-keys.json`. A token cannot claim scopes beyond what the key allows, even if the JWT payload contains them. This provides defense-in-depth: the server restricts what each key can do, independent of what the client requests.

The server compares claimed scopes with the key's allowlist after expansion through the scope mapping. A claimed scope is accepted when the key lists it verbatim, or when every granular scope it expands to is covered by the key's expanded allowlist. For example, a key allowed `ledger:read` can sign a least-privilege token that claims only `ledger:ReadTransaction`. A key allowed only `ledger:ReadTransaction` cannot sign a token that claims `ledger:read`. A scope that the mapping does not know is rejected unless the key lists it verbatim.

### Superuser Mode

A key can be configured with `"superuser": true` in `auth-keys.json` to allow it to emit tokens that bypass all scope checks. When a JWT contains the custom claim `"superuser": true` and is signed by a superuser-enabled key, the token is granted all granular scopes regardless of the `scopes` claim.

```json
{
  "keys": [
    {
      "keyId": "admin-key",
      "publicKeyFile": "./keys/admin-pubkey.hex",
      "scopes": [],
      "superuser": true
    }
  ]
}
```

Generate a superuser-mode token:

```bash
TOKEN=$(ledgerctl auth generate-token \
  --signing-key ./keys/seed.hex \
  --key-id admin-key \
  --subject admin \
  --superuser)
```

For OIDC tokens, the superuser claim is trusted if present in the JWT issued by the configured OIDC provider. For Ed25519 tokens, only keys with `"superuser": true` in the server config are allowed to claim superuser mode; tokens signed by non-superuser keys that contain the claim are rejected.

### Security Notes

- Keep seed files (`seed.hex`) secret and with `0600` permissions
- Public key files (`pubkey.hex`) can be safely distributed
- Tokens are self-signed (no OIDC issuer); the issuer claim is not checked for EdDSA tokens
- Token expiration is always enforced
- Rotate keys by adding new entries to `auth-keys.json` and removing old ones

## Credential Storage

`ledgerctl` can store JWT tokens in the OS keychain (macOS Keychain, Linux libsecret, Windows Credential Manager) to avoid passing `--auth-token` on every command.

### Token Resolution Priority

When making API calls, `ledgerctl` resolves the bearer token in this order:

1. `--auth-token` flag (or `LEDGERCTL_AUTH_TOKEN` env var)
2. OS keychain (keyed by `--server` address)
3. No authentication

### Workflows

**Login (generate and store a token):**

```bash
ledgerctl auth login \
  --signing-key ./keys/seed.hex \
  --key-id my-key-id \
  --subject ci-bot \
  --scopes ledger:read,ledger:write

# All subsequent commands use the stored token automatically
ledgerctl ledgers list
```

**Login with a key bundle (Kubernetes credentials):**

The `kubectl ledger credentials get-key --bundle -` command outputs a JSON key bundle that can be piped directly into `ledgerctl auth login`:

```bash
# Single-pipe workflow
kubectl ledger credentials get-key my-agent --bundle - | ledgerctl auth login

# Override subject from the bundle
kubectl ledger credentials get-key my-agent --bundle - | ledgerctl auth login --subject ci-bot

# Or save the bundle to a file
kubectl ledger credentials get-key my-agent --bundle agent-bundle.json
ledgerctl auth login --bundle agent-bundle.json
```

The bundle JSON format:

```json
{
  "signingKey": "<64-char hex seed>",
  "keyId": "agent-key-id",
  "scopes": ["ledger:read", "ledger:write"],
  "subject": "my-agent"
}
```

Explicit flags (`--subject`, `--key-id`, `--scopes`, `--signing-key`, `--expiration`) always override bundle values.

**Check status:**

```bash
ledgerctl auth status
# Shows: server, token source, subject, scopes, expiry
```

**Remove stored credentials:**

```bash
ledgerctl auth logout
```

**Multi-server usage:**

```bash
# Login to different servers
ledgerctl --server dev:8888 auth login --signing-key ./keys/seed.hex --key-id dev --subject ci
ledgerctl --server prod:8888 auth login --signing-key ./keys/seed.hex --key-id prod --subject ci

# Commands automatically use the correct token
ledgerctl --server dev:8888 ledgers list   # uses dev token
ledgerctl --server prod:8888 ledgers list  # uses prod token
```

### CLI Commands

| Command | Description |
|---------|-------------|
| `ledgerctl auth login` | Generate a token and store it in the OS keychain |
| `ledgerctl auth logout` | Remove a stored token |
| `ledgerctl auth status` | Show current authentication status |
| `ledgerctl auth generate-token --store` | Generate and store a token |

## Disabling Authentication

By default, authentication is disabled (`--auth-enabled=false`). All requests are accepted without tokens. This is suitable for development, testing, or environments where authentication is handled at the network level (e.g., service mesh).

### Kubernetes Credentials

The operator exposes the same privilege through `Credentials.spec.superuser`:

```yaml
apiVersion: ledger.formance.com/v1alpha1
kind: Credentials
metadata:
  name: automation
spec:
  superuser: true
  selector:
    matchLabels:
      app: ledger
```

The generated key configuration and `kubectl-ledger credentials get-key` bundle
use `superuser` as well. Update Credentials manifests, auth key JSON, OIDC claim
mappings, and token-generation commands together. The previous privileged field,
claim, and flag were removed before `v3.0.0-rc.1`.


The injected `LEDGERCTL_SERVER` uses the pod DNS name covered by the TLS
certificate rather than `localhost` or `127.0.0.1`. For authenticated clusters,
the operator creates a scoped, operator-owned `Credentials` resource and uses
its private signing key to mint short-lived tokens for maintenance commands.
Index reconciliation uses `ledger:ReadIndexes` to read ownership from the
registry and `ledger:ReadAccount` to read the metadata schema.
The operator builds each invocation with explicit arguments and scopes. It does
not infer authorization by parsing CLI arguments or user-supplied values.
Ledger creation adds `ledger:WriteIndexes` only when it includes initial index
operations. An invocation
without arguments or scopes, or with a scope outside the operator credential
allowlist, fails before execution.

Each token claims only the scopes its operation needs, such as
`ledger:ReadCluster` for `cluster status` or `ledger:WriteCluster` for
`cluster begin-drain`, not the whole credential scope list. A server loads
each key's allowed scopes at startup and rejects a token that claims any scope
outside them. Narrow tokens keep the cluster commands working against Pods
that loaded an older release's scope list. Index operations use the scopes
that the running release checks: `ledger:ReadIndexes` and
`ledger:WriteIndexes` from `v3.0.0-rc.6`, and `ledger:ReadLedger`,
`ledger:ReadOps` and `ledger:WriteLedger` before it. The operator selects them
from the image tag of the Cluster's StatefulSet. The operator updates the
`Credentials` scopes before a stopped upgrade holds the workload.
The cluster secret is never used as a `ledgerctl` user token. When
`tls.caSecretKey` is configured, the operator also injects
`LEDGERCTL_TLS_CA_CERT`; for a plaintext cluster it injects
`LEDGERCTL_INSECURE=true`. These values follow TLS mode transitions through
StatefulSet rollouts. The operator always creates the headless Service used
by `LEDGERCTL_SERVER`.
