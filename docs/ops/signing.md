# Signing (Ed25519)

The ledger supports Ed25519 signing in two directions:

- **Request signing** (client → server): the client signs the whole **batch** (an `ApplyBatch` — its ordered requests plus idempotency key), guaranteeing **authenticity** (who issued the batch), **integrity** (detect any modification in transit, including reordering, regrouping, or dropping requests), and **non-repudiation** (the batch signature is retained on the applied proposal/audit entry). Signing the batch — rather than each request — is what makes the *composition and ordering* of the atomic operation provable.
- **Response signing** (server → client): guarantees that response logs truly come from the server and haven't been tampered with.

## Request Signing

## Overview

Signing is **optional by default**. It can be made mandatory via the `signing require` command. Keys are managed dynamically through the gRPC API — there are no server-side configuration files.

```
                    ┌──────────────────────────────────────────────┐
                    │               Client (ledgerctl)             │
                    │                                              │
                    │  1. Build ApplyBatch{requests, idem key}     │
                    │  2. Serialize → payload (bytes)              │
                    │  3. Ed25519.Sign(privkey, payload)           │
                    │  4. Build SignedApplyBatch{key_id, sig, b}   │
                    │  5. Send as ApplyRequest.signed              │
                    └──────────────────┬───────────────────────────┘
                                       │ gRPC Apply()
                                       ▼
                    ┌──────────────────────────────────────────────┐
                    │            Admission Layer (leader)          │
                    │                                              │
                    │  1. Lookup public key by key_id              │
                    │  2. Ed25519.Verify(pubkey, payload)          │
                    │  3. Unmarshal(payload) → trusted ApplyBatch  │
                    │  4. Convert each request → Order (1 Proposal)│
                    │  5. Put SignedApplyBatch on Proposal.Signature│
                    └──────────────────┬───────────────────────────┘
                                       │ Raft Proposal
                                       ▼
                    ┌──────────────────────────────────────────────┐
                    │              FSM (all replicas)              │
                    │                                              │
                    │  Proposal.Signature → AuditEntry.signature   │
                    │  Applied proposal retains batch proof       │
                    └──────────────────────────────────────────────┘
```

## Envelope Pattern

Protobuf serialization is **not deterministic** across implementations (Go, Java, Python, etc.): map field iteration order, default value encoding, and unknown field handling all vary. If the server tried to re-serialize a client's `ApplyBatch` to verify a signature, two implementations would diverge.

The solution is the **opaque envelope**: a signed batch does not travel as a structured `ApplyBatch` on the wire. The client serializes its `ApplyBatch` once, signs those exact bytes, and ships the result as `SignedApplyBatch{key_id, signature, payload}`. The server verifies the Ed25519 signature against `payload` and then unmarshals `payload` to obtain the trusted `ApplyBatch` — **the server never re-serializes anything**, so cross-language clients are safe regardless of their protobuf implementation's quirks.

```protobuf
// bucket.proto — the Apply RPC input: one atomic batch, signed or not.
message ApplyRequest {
  oneof variant {
    ApplyBatch unsigned = 1;          // raw batch (used when signing is not required)
    signature.SignedApplyBatch signed = 2;  // opaque envelope for a signed batch
  }
  // ... forwarded_caller_snapshot, skip_response (outside the signed payload)
}

// signature.proto
message SignedApplyBatch {
  string key_id = 1;    // ID of the public key used to sign
  bytes signature = 2;  // Ed25519 signature (64 bytes)
  bytes payload = 3;    // Exact serialized ApplyBatch bytes signed by the client
}
```

For gRPC, the discriminated `oneof` carries either the raw batch or the signed envelope. HTTP also carries the ordinary REST body and binds its decoded operation to the signed batch before admission, as described below.

## HTTP request signing

HTTP and gRPC use the same `SignedApplyBatch` envelope, admission verifier,
`Proposal.signature` and `AuditEntry.signature`. The HTTP adapter assembles that
existing envelope from the signing headers and body payload described below;
it introduces no separate HTTP proof or audit field. HTTP signing clients must be able to encode `ApplyBatch`
as protobuf before signing.

Use `Content-Type: application/json` on these existing
routes (paths are relative to `/v3/{ledgerName}`):

| Method and path | `request` value |
| --- | --- |
| POST `/transactions` | Ordinary create-transaction body |
| POST `/transactions/{transactionId}/revert` | Revert options object; `{}` selects defaults |
| POST `/transactions/{transactionId}/metadata` | Ordinary metadata object |
| DELETE `/transactions/{transactionId}/metadata/{key}` | Explicit `null` |
| POST `/bulk?atomic=true` | Nonempty ordinary bulk array |

`POST /v3/_/apply` also supports signing. Its `request` is the entire
`{ "requests": [...] }` command object, not a ledger-scoped bulk array. The
`Idempotency-Key` header supplies the one batch key. Sign all requests in order,
including typed metadata, configuration fields and allowed skip reasons; no
body key, `atomic` or `continueOnFailure` selector is accepted. Every operation's
JWT scope is checked independently of the signing key. See the
[atomic HTTP contract](../technical/architecture/subsystems/api/http-api.md#atomic-http-apply).

Either signing header activates the signed representation, even if its value is
empty. Supply both headers exactly once with nonempty values. Without either
header, the route uses its ordinary unsigned REST body. JSON MIME parameters
such as `application/json; charset=utf-8` are accepted.

```http
Content-Type: application/json
Formance-Signing-Key-Id: ops
Formance-Signature: <standard-base64 Ed25519 signature, 64 decoded bytes>
```

The complete body is one JSON document:

```json
{
  "request": {"reviewed": "yes"},
  "payload": "<standard-base64 serialized ApplyBatch>"
}
```

Sign the exact serialized protobuf `ApplyBatch`, not this wrapper or the REST
JSON. Build the same operation as the route and ordinary body decoder: ledger,
transaction ID or metadata key from the URL; command fields and typed metadata
from `request`; and the batch idempotency key from `Idempotency-Key` (empty if
omitted). Bulk includes every request in order and its `skippableReasons`;
atomic bulk uses the header key and ignores each element's `ik`. Use exactly one
request for each unitary route. The server compares the entire decoded batch,
including oneofs, count and ordering, with the HTTP-derived batch, then forwards
the original bytes to admission for cryptographic verification. Protobuf wire
encodings need not be canonical or identical across languages.

The signature covers executed command semantics, including scripts, references,
metadata and skip policy. It does not authenticate ignored JSON fields,
`continueOnFailure`, response formatting, JWT claims or response contents.
Ordinary JWT authentication and scopes still apply. Keep private seeds local;
register only the public key through the existing signing-management API.

### Go client recipe

The following function saves transaction metadata using string values. It uses
the repository's Go packages, whose protobuf types are under `internal/`, so run
it from a package within the Ledger module. Other clients can use bindings for
the published protobuf definitions and sign their own exact serialized bytes.
The signing key must already be registered and the transaction must exist.

```go
package example

import (
    "bytes"
    "context"
    "crypto/ed25519"
    "encoding/base64"
    "encoding/json"
    "fmt"
    "net/http"
    "net/url"
    "strconv"
    "strings"

    "github.com/formancehq/ledger/v3/internal/proto/servicepb"
    "github.com/formancehq/ledger/v3/pkg/actions"
)

func SaveSignedMetadata(ctx context.Context, client *http.Client, baseURL, ledger string,
    transactionID uint64, token, keyID, idempotencyKey string,
    privateKey ed25519.PrivateKey) error {
    metadata := map[string]string{"reviewed": "yes"}
    batch := &servicepb.ApplyBatch{
        Requests: []*servicepb.Request{
            actions.SaveTransactionMetadataAction(ledger, transactionID, metadata),
        },
        IdempotencyKey: idempotencyKey,
    }
    signed, err := actions.SignBatch(batch, keyID, privateKey)
    if err != nil {
        return err
    }
    body, err := json.Marshal(struct {
        Request map[string]string `json:"request"`
        Payload string `json:"payload"`
    }{metadata, base64.StdEncoding.EncodeToString(signed.GetSigned().GetPayload())})
    if err != nil {
        return err
    }
    endpoint := strings.TrimRight(baseURL, "/") + "/v3/" + url.PathEscape(ledger) +
        "/transactions/" + strconv.FormatUint(transactionID, 10) + "/metadata"
    req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
    if err != nil {
        return err
    }
    req.Header.Set("Content-Type", "application/json")
    req.Header.Set("Formance-Signing-Key-Id", signed.GetSigned().GetKeyId())
    req.Header.Set("Formance-Signature", base64.StdEncoding.EncodeToString(signed.GetSigned().GetSignature()))
    req.Header.Set("Idempotency-Key", idempotencyKey)
    if token != "" {
        req.Header.Set("Authorization", "Bearer " + token)
    }
    resp, err := client.Do(req)
    if err != nil {
        return err // An ambiguous transport failure does not prove noncommit.
    }
    defer func() {
        // Closing the response releases transport resources; status is already available.
        _ = resp.Body.Close()
    }()
    if resp.StatusCode != http.StatusNoContent {
        return fmt.Errorf("signed metadata save: HTTP %d", resp.StatusCode)
    }
    return nil
}
```

For create or revert, use the matching `actions` helper and an equivalent legacy
JSON body. For deletion, sign `actions.DeleteTransactionMetadataAction`, encode
the raw metadata key as one URL segment and set `request` to null. For bulk, build
one batch from the complete converted array, including its per-request skip
reasons, and send `atomic=true`; signing each item independently is insufficient.
A nonempty explicit timestamp must match both representations when supplied;
omitted execution-time defaults remain omitted in the signed command.

### Failures and rollout

| Condition | HTTP result |
| --- | --- |
| Malformed wrapper; missing, empty or repeated signing headers; invalid payload/signature base64 or signature length; empty or non-atomic signed bulk | 400 |
| Signed payload cannot be decoded or its batch differs from the HTTP-derived operation | 403 `INVALID_SIGNATURE` |
| Ordinary unsigned request while cluster signing is mandatory | 401 `MISSING_SIGNATURE` |
| Invalid signature | 403 `INVALID_SIGNATURE` |
| Unknown or revoked key | 403 `UNKNOWN_KEY_ID` |
| Either signing header on an unsupported route, or with a non-JSON/missing content type | 415 |

The code after a 401/403 status is the response `errorCode`, also used for a
bulk element; JWT failures answer `UNAUTHENTICATED` or `PERMISSION_DENIED`
instead, so a client can tell a signing refusal from a bad token.

Legacy `application/json` without signing headers remains unsigned and works
when signing is optional. Signing headers with a non-JSON or missing content
type are rejected
with 415 rather than silently falling back to unsigned execution.
Enabling mandatory signing rejects those unsigned mutations; there is no silent
fallback. `continueOnFailure` never suppresses bulk 401/403, and a processing
failure retains all per-element results. Inspect them before deciding to retry.
The 4 MiB HTTP limit includes the entire wrapper, duplicated command data,
base64 expansion and trailing whitespace, reducing the usable signed payload
capacity. Existing endpoint-specific oversized-body status mapping still applies.

Upgrade HTTP nodes before enabling clients to send signing headers. No
protobuf, protocol revision (40), persisted state or data migration changes are
required. Signing adds no replay protection: retained idempotency keys replay
the existing frozen outcome, an empty key permits re-execution, and an expired
key follows the ordinary eviction contract. Preserve the same key and payload
for retries while the key is retained. Request signing itself adds no response signature. The atomic Apply endpoint
returns the existing service logs with optional server `responseSignature`
envelopes when response signing is configured; legacy transaction responses
retain their existing shape. Verify the exact signed protobuf log bytes and
compare their public projection with the visible JSON log. JSON output alone
cannot reconstruct every protobuf type distinction.
An `addEventsSink` log or a created-ledger log with a mirror source in an
atomic Apply HTTP response has redacted credentials and no `responseSignature`:
the service signature payload would otherwise disclose the original credentials.
Other logs in the same batch retain their signatures.

## Key Management

Keys are managed via gRPC API calls, replicated through Raft consensus:

| Operation | Command | Description |
|-----------|---------|-------------|
| List keys | `signing list-keys` | List all registered signing keys |
| Register key | `signing register-key` | Register an Ed25519 public key |
| Revoke key | `signing revoke-key` | Revoke a registered key |
| Require signatures | `signing require` | Enable/disable mandatory signatures |
| Show policy | `signing get-config` | Show whether signatures are mandatory (also `GET /v3/_/signing-config`) |

### Hierarchical Keys

Keys form a **parent-child hierarchy**. When a new key is registered by signing the request with an existing key, the signing key becomes the **parent** of the new key. The first key (bootstrap) has no parent.

```
          root-key (bootstrap, no parent)
           ├── ops-key (parent: root-key)
           │    └── ci-key (parent: ops-key)
           └── admin-key (parent: root-key)
```

The parent relationship is:
- **Automatic**: deduced from the signature used to register the key (no explicit parameter needed)
- **Fixed while registered**: after the `StrictSigningKeyCreate` capability activates, registering an existing ID returns `SIGNING_KEY_ALREADY_EXISTS` and preserves its public key and parent. To reuse an ID or change its key material or parent, revoke it first, then register it again with a valid signer. Historical unmarked registrations replay as upserts, including their original parent changes
- **Persisted**: stored in Pebble alongside the public key and restored on startup

### Cascade Revocation

By default, revoking a key only removes that specific key. Use `--cascade` to also revoke all its descendants (children, grandchildren, etc.):

```bash
# Given: root-key → ops-key → ci-key

# Revoke only ops-key (ci-key remains valid)
ledgerctl signing revoke-key --key-id ops-key --signing-key ./root-keys/seed.hex

# Revoke ops-key AND ci-key (cascade)
ledgerctl signing revoke-key --key-id ops-key --cascade --signing-key ./root-keys/seed.hex
```

When `--cascade` is used, the revocation log includes a `cascaded_key_ids` field listing all descendant keys that were also revoked, providing a complete audit trail. Each descendant is listed once, and the target key itself is not repeated there.

With `--cascade`, revoking a root key revokes the entire subtree under it. Other subtrees are unaffected.

#### Which keys a cascade reaches

A cascade removes every key that is a descendant of the target **at the moment the revoke is applied**, using each key's current parent — the one its most recent registration assigned.

After `StrictSigningKeyCreate` activates, registration can follow a revocation of the same ID in one signed batch. Registration of an ID that still exists fails. Historical unmarked batches can also upsert an existing ID. The ordered operations determine which keys exist and where they sit when a cascade runs:

| Earlier in the same batch | `revoke --cascade parent` |
|---|---|
| `child` revoked, then re-registered under `parent` | `child` **is** revoked — the re-registration put it back in the subtree |
| `child` revoked, then registered under a parent **outside** `parent`'s subtree | `child` **survives** — it is outside the subtree when the revoke runs |
| `child` revoked, then registered under a parent **inside** `parent`'s subtree | `child` **is** revoked — the cascade reaches it through its new parent |
| `child` untouched | `child` **is** revoked |

Submitting those operations as one batch or as several gives the same result. The batch boundary does not change who keeps a key.

Rows two and three are the pair to be careful with: reassigning a key only saves it if the new parent is outside the subtree being revoked. With `root → parent`, `parent → sibling` and `parent → child`, re-registering `child` under `sibling` does **not** save it — `sibling` is itself revoked as a descendant of `parent`, and the cascade continues through it. Only a parent that the cascade never reaches takes the key out of range.

The first row is the one worth remembering operationally: revoking a key and immediately issuing a replacement for it in the same batch does **not** protect that replacement from a cascade of its parent later in that batch.

Note that the new parent is never chosen explicitly — it is always the key that signed the batch (see [Hierarchical Keys](#hierarchical-keys)). So "re-register `child` under a different parent" means submitting that registration in a batch signed by the intended new parent, and that signer must be outside the subtree about to be revoked. Registering a key with *no* parent is only possible for the unsigned bootstrap registration on a cluster that has no keys yet; once any key exists, every registration is signed and therefore parented.

`cascaded_key_ids` on the revocation log lists exactly the keys the cascade removed, so the audit trail always shows which of these applied.

#### Cycles

Historical unmarked upserts or a strict revoke-then-register sequence can create a cycle by reparenting a key under one of its descendants. A cascade over such a graph still terminates and revokes each key in the cycle exactly once — but a cycle is an operator mistake, not a supported topology: `signing keys list` shows the parent of every key, and the graph should be a forest.

### Listing Keys

List all registered signing keys and their parent relationships:

```bash
ledgerctl signing list-keys
```

Output includes key ID, public key (hex), and parent key ID. Root keys (bootstrap) show `(root)` as parent.

### Bootstrap

The first `RegisterSigningKey` can be **unsigned** — this is the bootstrap path. Once at least one key is registered, all key management operations must be signed by an existing key.

The bootstrap path opens only on a cluster that has genuinely never registered a key. It stays **closed** when the store holds signing-key rows that failed to decode, even though skipping them can leave the in-memory key store empty. Boot deliberately survives an undecodable row — logging it, and letting `CheckStore` report it as `SIGNING_KEY_MISMATCH` — rather than crash-looping the replica, so "no usable keys" no longer implies "fresh cluster". Reopening the bootstrap path there would let whoever corrupted the rows register their own key unsigned, and because that registration takes the normal path it would be **audited**: the checker would see a legitimately chain-bound key and flag only the corrupt row it replaced. A cluster in that state therefore refuses all signing management until an operator restores the rows (from a backup, or by rebuilding the projection from the audit log).

```bash
# Step 1: Bootstrap — register the first key (no --signing-key needed)
ledgerctl signing register-key --key-id admin --public-key-file /path/to/pubkey.hex

# Step 2: Register additional keys (must be signed)
ledgerctl signing register-key --key-id ops --public-key <hex> --signing-key /path/to/admin-seed

# Step 3: Optionally enforce mandatory signatures
ledgerctl signing require true --signing-key /path/to/admin-seed
```

### Key Format

- **Public key**: 32 bytes, provided as hex-encoded string or raw binary file
- **Private key (seed)**: 32 bytes, provided as raw binary or hex-encoded file. The Ed25519 keypair is derived via `ed25519.NewKeyFromSeed(seed)`

## Persistence

Signing keys and configuration are persisted in **Pebble** under the Global zone (`0x06`), using compound keys `{0x06, 0x04}` for keys and `{0x06, 0x05}` for config. They are applied atomically in the same batch as other state changes via `WriteSet.Merge()`.

- **On startup**: keys are loaded from Pebble into the in-memory KeyStore
- **On follower snapshot restore**: keys are reloaded from the restored Pebble checkpoint (`SynchronizeWithLeader`)
- **On apply**: signing key changes flow through the `processing.Store` interface → `WriteSet` → `Merge()`, consistent with how all other state (volumes, metadata, ledgers) is managed

## Signature Propagation

The batch signature is carried through the entire pipeline for audit purposes:

```
ApplyRequest.signed (SignedApplyBatch) → Proposal.Signature → AuditEntry.signature
```

The retained request signature authenticates its exact serialized `ApplyBatch`, including request order and batch identity. Verify it from applied-proposal/audit evidence. `Log` has sequence, payload and optional response signature; it has no client `Log.Signature`. Non-repudiation is per batch, not per individual public response. Public historical audit reads project credential-bearing batches: they return a redacted payload without the original signature. Those projected entries cannot be verified through the public API, and there is no public endpoint for exporting the original signed evidence. See [historical secret projection](../technical/architecture/subsystems/api/historical-secret-projection.md).

## Design Decisions

### Verification in Admission, not FSM

Signature verification is performed in the **Admission layer** (before Raft consensus), not in the FSM. This is deliberate:

- **Valid signatures**: the cryptographic proof is propagated through Proposal → Log → AuditEntry. The original stored `SignedApplyBatch.payload` and signature remain verifiable; public historical reads of projected credential-bearing entries do not expose that original proof.
- **Invalid/missing signatures**: rejected immediately in Admission. These failures do **not** appear in the replicated audit log because no Proposal is created.

Moving verification into the FSM was considered but rejected for two reasons:

1. **DoS risk**: invalid signatures would traverse Raft consensus (network round-trips + log persistence on all replicas) before being rejected, allowing an attacker to waste cluster resources with bad signatures.
2. **Architectural complexity**: `SignedApplyBatch.payload` contains a serialized `ApplyBatch`, but the FSM operates on `Order` objects. Verifying in the FSM would require re-converting the batch → orders to confirm the Order matches the signed content, duplicating the Admission conversion logic.

If traceability of rejected signatures is needed, application-level logging on the leader node (non-replicated) can be added at the Admission layer.

### Revocation Latency

Signing key changes follow the Raft consensus path: they take effect only when the FSM applies the corresponding log entry. This means:

- When a `RevokeSigningKey` order is submitted, the key **remains valid** in the in-memory KeyStore until the FSM applies the revocation.
- Concurrent requests arriving at the Admission layer between submission and FSM apply will still accept signatures made with the revoked key.
- The same applies to `SetSigningConfig` (enabling/disabling mandatory signatures).

This is inherent to the Raft consensus model where all state changes are eventually consistent through the log. In practice, this window is very short (milliseconds under normal conditions) and is acceptable for a financial ledger where the audit trail records all operations with their signatures.

## Code Structure

| Package | Description |
|---------|-------------|
| `internal/domain/crypto/signing/` | Core Ed25519 sign/verify logic (transport-agnostic), including `ResponseSigner` |
| `internal/domain/crypto/keystore/` | Thread-safe in-memory key cache (`sync.RWMutex`) |
| `internal/application/admission/` | Signature verification, bootstrap logic, Request → Order conversion |
| `internal/infra/state/write_set.go` | Signing key changes accumulated during processing, applied in `Merge()` |
| `internal/storage/dal/` | Pebble persistence for signing keys (compound keys `{0x06, 0x04}`/`{0x06, 0x05}` within the Global zone) |
| `misc/proto/signature.proto` | `SignedApplyBatch` and `SignedLog` protobuf messages |

## CLI Reference

### Global Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--signing-key` | | Path to Ed25519 seed file (32 bytes raw or hex) |
| `--signing-key-id` | `default` | Key ID for request signatures |
| `--response-verify-key` | | Path to Ed25519 public key file for response signature verification |

### Commands

#### Generate a keypair

```bash
ledgerctl signing generate-key ./my-keys
```

Creates `seed.hex` (mode 0600) and `pubkey.hex` in the specified directory.

#### Full workflow (request signing)

```bash
# 1. Generate a keypair
ledgerctl signing generate-key ./root-keys

# 2. Bootstrap: register the root key (unsigned, no parent)
ledgerctl signing register-key --key-id root --public-key-file ./root-keys/pubkey.hex

# 3. Sign write commands with the key
ledgerctl --signing-key ./root-keys/seed.hex ledgers create my-ledger
ledgerctl --signing-key ./root-keys/seed.hex transactions create --ledger my-ledger --posting "world,bank,1000,USD"

# 4. Register child keys (signed by root → parent is root)
ledgerctl signing generate-key ./ops-keys
ledgerctl signing register-key --key-id ops --public-key-file ./ops-keys/pubkey.hex --signing-key ./root-keys/seed.hex

# 5. Register grandchild keys (signed by ops → parent is ops)
ledgerctl signing generate-key ./ci-keys
ledgerctl signing register-key --key-id ci --public-key-file ./ci-keys/pubkey.hex --signing-key ./ops-keys/seed.hex

# 6. List all registered keys and their hierarchy
ledgerctl signing list-keys

# 7. Revoke a key only (ops is revoked, ci and root remain)
ledgerctl signing revoke-key --key-id ops --signing-key ./root-keys/seed.hex

# 7b. Or revoke a key and its descendants (ops + ci are revoked, root remains)
ledgerctl signing revoke-key --key-id ops --cascade --signing-key ./root-keys/seed.hex

# 8. Enable/disable mandatory signatures (must be signed)
ledgerctl signing require true --signing-key ./root-keys/seed.hex
ledgerctl signing require false --signing-key ./root-keys/seed.hex
```

---

## Response Signing

Response signing allows clients to verify that response logs returned by the server are authentic and haven't been tampered with. The server signs every `Log` in an `ApplyResponse` with an Ed25519 key.

### Overview

```
                    ┌──────────────────────────────────────────────┐
                    │                Server                         │
                    │                                              │
                    │  1. Process request through Raft consensus   │
                    │  2. Get Log result                           │
                    │  3. Clone Log, clear signature fields        │
                    │  4. MarshalVT() → payload                    │
                    │  5. Ed25519.Sign(privkey, payload)           │
                    │  6. Attach SignedLog to Log.response_signature│
                    └──────────────────┬───────────────────────────┘
                                       │ gRPC ApplyResponse
                                       ▼
                    ┌──────────────────────────────────────────────┐
                    │               Client (ledgerctl)             │
                    │                                              │
                    │  1. Get public key via Discovery RPC         │
                    │     (or --response-verify-key flag)          │
                    │  2. Ed25519.Verify(pubkey, payload)          │
                    │  3. Decode signed payload and compare it      │
                    │     with the visible Log (without envelope)  │
                    │  4. Consume the Log only if both checks pass │
                    └──────────────────────────────────────────────┘
```

### Server Setup

1. Generate an Ed25519 keypair:

```bash
ledgerctl signing generate-key ./response-keys
```

2. Start the server with the response signing key:

```bash
ledger run --response-signing-key ./response-keys/seed.hex [other flags...]
```

3. The server will sign every `Log` in `ApplyResponse` messages. The key ID (SHA256 fingerprint of the public key) is included in each signature.

### Client-Side Verification

Clients can verify response signatures in two ways:

#### Using the Discovery RPC

The `Discovery` RPC returns the server's public key:

```bash
# Programmatic: call Discovery RPC to get the public key
grpcurl -plaintext localhost:8888 ledger.BucketService/Discovery
```

#### Using --response-verify-key

Pass the server's public key file to `ledgerctl`:

```bash
ledgerctl --response-verify-key ./response-keys/pubkey.hex \
  transactions create --ledger my-ledger --posting "world,bank,1000,USD"
```

If the server's response signature is missing or invalid, or if the visible log differs from the authenticated payload, the command fails before consuming the log. This includes `transactions set-metadata`, `transactions delete-metadata`, and `numscripts save`: they verify returned logs before reporting success or displaying returned script details. Verification remains optional when the flag is unset.

The RPC has already completed when the response is verified. A verification failure does not roll back a mutation and leaves its outcome unauthenticated.

### Kubernetes Deployment

In Helm, configure response signing via a Kubernetes secret:

```yaml
config:
  responseSigning:
    enabled: true
    secretName: "ledger-response-signing-key"
    secretKey: "seed"  # Key within the secret
```

Create the secret:

```bash
kubectl create secret generic ledger-response-signing-key \
  --from-file=seed=./response-keys/seed.hex
```

### Protobuf Messages

```protobuf
message SignedLog {
  string key_id = 1;    // SHA256 fingerprint of server public key
  bytes signature = 2;  // Ed25519 signature (64 bytes)
  bytes payload = 3;    // Exact serialized Log bytes that were signed
}
```

The `payload` contains the serialized `Log` message with the `response_signature` field cleared before signing (it is node-local and non-deterministic).

### Design Decisions

- **Signing happens in the gRPC handler, not the FSM**: response signing is a presentation-layer concern. The FSM produces deterministic state; signing adds a transport-level proof on top.
- **Single server keypair**: no per-client keys needed. All clients verify using the same public key, obtained via `Discovery` or out-of-band.
- **No changes to Raft/FSM/Pebble**: the response signature is computed after Raft consensus and is not persisted. It appears in the gRPC response and the atomic HTTP Apply log projection.

## Public HTTP receipts

Configure the existing `--response-signing-key` on every HTTP-serving node, then
send exactly one `Formance-Public-Receipt: v1` on `POST /v3/_/apply`. The response
header carries a compact proof for the exact public status and body. See the
[atomic Apply contract](../technical/architecture/subsystems/api/http-api.md#atomic-http-apply)
for the supported operation, claims, limits and failure behavior.

Go clients use `github.com/formancehq/ledger/v3/pkg/httpreceipt.Verify` with the
header, trusted Ed25519 public key, original method and the origin-form request
target observed by Ledger, received status, and exact decoded response bytes. Preserve escaped
paths and raw query spelling/order. Read the body before interpreting JSON;
verify before treating any visible fields as authentic. Decode payload/signature
as standard padded base64; the outer header is unpadded base64url JSON. The
signature covers the domain `formance.http-public-receipt.v1`, NUL, then exact
payload bytes. A receipt authenticates errors as well as successes; still check
the status and each returned Apply result after verification.

Provision the public key through a trusted file, operator-managed configuration
or authenticated gRPC Discovery. A plaintext/unauthenticated Discovery response
is not a trust root. `keyId` is a lookup hint (the existing truncated public-key
fingerprint), never authority to trust an advertised key. The serving HTTP node
signs the receipt, including follower requests; trust that node's key. For a
mixed-node deployment, either provision the same key deliberately or distribute
the trusted key set and coordinate rotation before switching clients. Receipts
provide no automatic cross-node rotation or cluster-identity guarantee.

Allow the request/response header through reverse proxies and include it in CORS
request-header policy. Receipt responses append `Formance-Public-Receipt` to
`Access-Control-Expose-Headers`; ingress must preserve that exposure. Configure
proxy header budgets for the bounded 4096-byte receipt. Compression is compatible
when clients verify decoded entity bytes. JSON rewriting, whitespace
normalization or body/status rewriting after signing invalidates the proof.
If a gateway strips a prefix such as `/api/ledger` or rewrites the path/query,
provision that mapping through trusted client configuration and verify the exact
Ledger-facing target. The external target will not match; receipts do not
authenticate the gateway rewrite or trust forwarded headers as target authority.
Deploy receiving nodes and proxy policy before clients require receipts: old
nodes or header stripping can return an ordinary unsigned response, which a
strict client must reject.

Absent negotiation keeps ordinary output. Invalid/empty/repeated negotiation
returns 400, unsupported operations reject before execution, and unavailable
signing returns 503 before Apply. The response buffer is limited to 16 MiB.
Encoding/invalid JSON/overflow or delivery failure after Apply can leave a
committed write without proof. Treat that outcome as unauthenticated and
ambiguous; recover using the existing route's idempotency contract when available,
never assume an unkeyed retry is safe. An error or missing receipt does not
establish that Apply had no committed effects.

The Apply response projects mirror-ledger and event-sink logs onto detached,
credential-redacted public copies. An `AddedEventsSink` log retains its redacted
configuration; it is not the name-only acknowledgement of the legacy sink route.
The receipt claims contain version, method, target hash, body hash and status.
Receipts do not expose raw signed protobuf logs, authenticate a submitted body,
establish freshness/actor/cluster identity, or prove audit inclusion. Replaying a
historical valid response for the same method and target remains possible.
Request signing is independent and can be combined with receipts where supported.
`/v3/_/apply` does not accept `skipResponse`; other HTTP ingestion routes may
support it but do not offer receipts.
