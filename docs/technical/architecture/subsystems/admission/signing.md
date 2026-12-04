# Request and Response Signing

## Overview

Request signing is what makes a Ledger v3 batch **tamper-evident end-to-end**: the client signs the exact bytes it submits, the server verifies them without re-serialising, and the audit entry retains the original signed batch. Response signing does the symmetric thing on the way back: the server signs the committed logs so clients can audit them after the fact.

Signing is **optional by default** and can be made mandatory cluster-wide via `signing require`. When mandatory, unsigned batches are rejected at admission, except for the narrow cases below (bootstrap registration and leader-internal proposals). Operations documentation lives in [`docs/ops/signing.md`](../../../../ops/signing.md) and the maintenance-mode interaction is covered in [`docs/ops/maintenance-mode.md`](../../../../ops/maintenance-mode.md); this page covers the architecture.

## Algorithm

**Ed25519** throughout. Public keys are 32 B, private seeds are 32 B, signatures are 64 B. The `internal/domain/crypto/signing` package wraps Go's stdlib `crypto/ed25519` — no custom curve work.

### Algorithm selection and compatibility

`signature.Algorithm` currently has one implemented value: `ALGORITHM_ED25519 = 0`. `SignedApplyBatch`, `SignedLog`, and `RegisterSigningKeyRequest` carry algorithm fields. The corresponding internal order and registration log carry the same field. The in-memory key store binds each key ID to its algorithm and bytes; admission rejects an envelope whose algorithm differs from its registered key. `signing.verifierFor` centralizes algorithm-specific key length, signature length, and verification. Clients may request a response-signature algorithm through `ApplyRequest.response_signature_algorithm`; zero selects Ed25519. Discovery lists available signing keys only in `response_signing_keys`.

Code inside the Ledger module can use `actions.SignBatch` for Ed25519. This Go
helper uses `internal/proto` types and is not importable by external Go clients.
External clients use published protobuf bindings and sign the exact serialized
`ApplyBatch` bytes. The module-local `signing.SignWith` checks its compiled
verifier registry and the signature length; it is currently reached through the
Ed25519 `signing.Sign` helper. External clients must bind the algorithm they
request to the returned envelope. The CLI still loads Ed25519 seeds; adding
another algorithm will require its key provisioning and CLI representation.

Admission rejects an unsupported key-registration algorithm before Raft. Request verification rejects an unsupported envelope algorithm before checking the signature. The public Apply handler rejects an unsupported response algorithm before execution. A client asking for a future algorithm must also require a signed response and verify the returned envelope's algorithm. There is no fallback from an unsupported algorithm to Ed25519.

This signing format requires a stopped upgrade to a fresh schema-4 store. An
older server cannot be used to negotiate algorithm support, and no nonzero
algorithm is enabled by this change. Future algorithms require their own
verifier and deterministic apply behavior across every voter before admission.

HTTP signed requests accept an optional `Formance-Signature-Algorithm` decimal
enum header. Absence or `0` preserves Ed25519; an unsupported value is rejected
before admission, and the signature length follows the selected verifier. The
header alone selects the signed representation, so it cannot be ignored as an
ordinary unsigned request. A future nonzero algorithm needs a server upgrade
before HTTP clients send its header. Clients must verify the server's selected
algorithm rather than relying on the header as proof of negotiation.

A future client registering a nonzero-algorithm key should check the returned
`RegisteredSigningKeyLog.algorithm` before trusting the registration. The same
rule applies to requested response algorithms. Current admission rejects every
nonzero registration algorithm. From the first RC.7 order, Raft apply rejects
registration of any active key ID, regardless of algorithm, including a
duplicate staged earlier in the same batch. A durable historical key-ID reuse
fence is required if key IDs must remain unique after revocation.

This change does **not** enable another algorithm. Every key, including Ed25519,
uses `SubGlobSigningKey` with a versioned, length-framed algorithm, complete
public key and parent ID. Recovery and listing read only this format, retain
unknown algorithm bytes without authorizing their use, and report malformed
rows to the checker. The checker compares algorithm and bytes against audited
registration orders. Checkpoint backups preserve these rows and their audit
history together; incremental export replay is no longer supported.

The audit signature payload is the length-prefixed key ID, signature and payload,
followed by the algorithm's four-byte number, including zero for Ed25519. Every
signed proposal uses this one preimage; there is no signing-specific capability
marker. Registrations retain their public key and algorithm in the audit log
after revocation. Verifiers must retain each algorithm's verification
implementation for the full audit retention period of this schema.

Schema 4 rejects older stores at boot without migrating or rewriting them. An
older binary also rejects schema 4, so rollback on the same volumes is not
supported. A future nonzero algorithm still needs its verifier and signer,
client/SDK/CLI support, key provisioning, a consensus-safe rollout boundary,
and size, latency and retention benchmarks.

Server response signatures are node-local response artifacts. Ledger does not
persist their signing keys or those envelopes in the audit history. A client
retaining a response as evidence must retain the trusted server public key and
the original signed envelope. Request-batch audit proofs follow the retained
registration history described above.

## What is signed

### Request signature: the whole batch, opaque

The client builds an `ApplyBatch` (the ordered requests, their skippable reasons, and the batch idempotency key), serializes it once, and signs those exact bytes. Code inside the Ledger module can use `actions.SignBatch`; external clients use published protobuf bindings. The resulting `SignedApplyBatch{key_id, signature, payload}` retains the original serialized payload; admission verifies those bytes before trusting their decoded contents. HTTP first decodes the payload for an untrusted semantic comparison, as described below; that comparison never authenticates it.

Two consequences:

1. The signature covers the **composition and ordering** of the batch, not each request individually. Reordering, splitting, or removing requests breaks the signature.
2. **Cross-language clients work** without a shared canonical byte encoding. Protobuf implementations may serialize equivalent batches differently. Verification accepts a valid signature over the exact transmitted bytes; the server never reserializes the batch to reconstruct the signed bytes.

### HTTP transaction signing boundary

HTTP clients need the same batch authentication and retained audit evidence as
gRPC clients, without a separate proof type or persisted field. Both transports
therefore use `SignedApplyBatch` through `ApplyRequest.signed`, admission's
`resolveBatch`, `Proposal.signature` and `AuditEntry.signature`. The HTTP wrapper
only adapts the existing REST representation to that shared path. Clients must
serialize and sign protobuf `ApplyBatch` bytes; signing the REST JSON or HTTP
headers cannot authenticate those bytes. Ordinary unsigned REST bodies remain
available when signing is optional.

HTTP transaction mutations use `Content-Type: application/json`, including MIME
parameters. Any of the key ID, signature or algorithm headers activates the
signed representation, even with an empty value; when none is present the ordinary unsigned REST body is
used. The signed wrapper contains
`request` (the legacy JSON body, or null for transaction metadata DELETE) and
`payload` (standard-base64 exact protobuf batch bytes). The
`Formance-Signing-Key-Id` and `Formance-Signature` headers carry the key ID and
standard-base64 Ed25519 signature. Those two headers are required exactly once
and must be nonempty; the optional algorithm header is absent or `0` for Ed25519.
The signature length follows the selected algorithm (64 bytes for Ed25519).
The adapter assembles the existing `SignedApplyBatch` from those inputs. The
supported routes and client recipe are documented in
[HTTP request signing](../../../../ops/signing.md#http-request-signing).

The HTTP adapter builds the same `ApplyBatch` as its ordinary decoder from the
URL, decoded body and `Idempotency-Key`. It decodes the supplied payload only as
untrusted input and compares the complete messages with `proto.Equal`, including
request count/order, oneofs, skippable reasons and the batch key. A mismatch is
403 `INVALID_SIGNATURE` before dispatch. A match forwards the original
`SignedApplyBatch` unchanged into the existing backend/admission path; only
admission's key lookup and Ed25519 verification authenticate it. No HTTP signing
key cache or alternative verifier is introduced. JWT scopes and caller attribution
remain separate requirements.

Malformed, missing, empty or repeated required headers, malformed, repeated or
unsupported algorithm values, invalid base64 and invalid signature length reject
with 400 before admission. Any signing header with
a non-JSON or missing content type, or on an unsupported route, rejects with
415; a signing attempt cannot silently become unsigned.

Signed bulk requires a nonempty array and `atomic=true`. It uses the header key
and ignores per-element `ik` exactly as unsigned atomic bulk does. Non-atomic
signed bulk is rejected with 400. Bulk `continueOnFailure` cannot turn missing or
invalid signature failures into success: 401/403 remain top-level failures and
processing responses retain all element outcomes.

This adds O(request bytes) transient decoding, comparison and copying under the
existing 4 MiB body budget, including base64 and duplicated HTTP/protobuf content.
It changes no proposal, persisted format, signature propagation, FSM behavior or
protocol revision (40), and requires no data migration. Upgrade receiving HTTP
nodes before clients send signing headers. Existing retained-key replay,
unkeyed execution and expired-key behavior remain unchanged.

The atomic HTTP Apply route uses the same boundary for all exposed command
variants. Its wrapper `request` is `{requests:[...]}` and the header carries the
single key. It checks every operation scope and compares the complete batch
before invoking the existing service Apply once. It does not add signature
verification to the HTTP codec or bypass mandatory admission policy. Unlike
legacy transaction acknowledgements, its returned logs preserve the service's
optional response-signature envelopes except for credential-redacted sink and
mirror-ledger creation logs. See
[atomic HTTP Apply](../api/http-api.md#atomic-http-apply).

### Response signature: per log

For every log that ends up in the response, the server signs a `Log` derived from it (with the `response_signature` field cleared). The signature is then attached back on `log.response_signature` as a `SignedLog`. A client first verifies the signature over the envelope's exact payload bytes, decodes those authenticated bytes as a `Log`, and compares that value with the visible log after clearing its `response_signature`. A valid envelope alone does not authenticate the separately supplied visible fields. `ledgerctl` rejects the response before consuming a mismatched log. Comparing decoded values also permits equivalent protobuf wire encodings without requiring client and server serialization to be byte-identical.

### Read attestation: one aggregate batch

`BucketService.BatchAggregateVolumes` may return `SignedReadAttestation` in its
`attestation` field. The serving node serializes a `ReadAttestation` containing
its cluster ID, the ordered request items and checkpoint ID, the ordered
aggregate results, `log_sequence`, `audit_sequence`, `audit_hash`, and an
informative `signed_at` timestamp. It signs the exact bytes
`"formance.ledger.read-attestation.v1\x00" || payload` with its response
signing key. The domain prefix prevents a read payload from being accepted as
a signed response log. The attestation is detached from the visible response:
`VerifyReadAttestation` authenticates only its envelope, not the response a
caller will use.

A verifier obtains the public key and key ID from `Discovery` on the same
serving node, checks that the envelope key ID matches, verifies the signature,
decodes the authenticated payload as `ReadAttestation`, then compares its
items and checkpoint ID with the request and its results, log sequence, audit
sequence and audit hash with the visible response. It also checks the cluster
ID against its expected cluster when that identity is pinned. Only after all
comparisons may it consume the aggregates. `signed_at` does not prove a fresh
read; the cut is identified by `log_sequence`. The audit hash is an opaque
anchor to the audit-chain head at that cut; only a holder of the cluster's
audit secret can recompute it. A caller with audit access can compare it with
the corresponding `GetAuditEntry` hash.

The serving node clears any attestation returned by a forwarded controller,
then signs locally when configured. Without a local response-signing key it
returns no attestation, even if the leader signed its own response. A missing
envelope is an unsigned response; an envelope with a bad signature or a
mismatched payload is invalid and must not be treated as unsigned. Key rotation
changes the node's Discovery key and key ID; clients should refresh Discovery
and apply their own trust policy before accepting a new key. This response
signature is node-local and adds no Raft, snapshot, backup or audit field.

## Verification

### Server side

```go
func Verify(sr *signaturepb.SignedApplyBatch, publicKey []byte) error
```

Source: `internal/domain/crypto/signing/signing.go`. The function selects the envelope's algorithm verifier, checks nonempty
payload and valid public-key/signature lengths, then verifies the exact payload
bytes (Ed25519 currently). No re-serialisation, no field-by-field validation — only the raw payload signed by the client.

Verification happens in the admission stage, **before** the proposal reaches Raft (`resolveBatch()` in `internal/application/admission/admission.go`). Doing it here is a deliberate DoS-rejection point: invalid signatures cost the cluster nothing more than a public-key lookup + an Ed25519 verify.

### Audit-time

The signature is propagated all the way into the audit chain:

- `Proposal.Signature` carries the client's signature.
- The header payload that gets hashed by `BuildHashedHeaderPayload` includes the signature (see [audit-chain.md](../checker/audit-chain.md)).
- `AuditEntry.signature` retains the original signed batch; `AuditItem` relates its orders to log sequences. An auditor needs the audit entry and historical registration to verify a log's client provenance.

The client batch signature is not copied into each `Log` row. A `Log.response_signature`, when present, is a separate node-local response proof and is excluded from the persisted audit hash.

## Key management

### Storage

Public keys and signing config live under Pebble zone `Global`:

| Sub | Content |
|-----|---------|
| `SubGlobSigningKey` | Versioned algorithm, complete public key and parent per active key ID. |
| `SubGlobSigningConfig` | Cluster-wide `require_signatures` flag. |

An in-memory `KeyStore` mirrors the on-disk rows for hot lookups during admission. Recovery reads the single key prefix; checkpoint-only cross-cluster restore carries its rows and audit history.

### Lifecycle

Keys are managed by Raft-replicated orders (`processor_signing.go`):

| Order | Effect |
|-------|--------|
| `RegisterSigningKey` | Register a new public key. Its parent is the **signer of the registration request**. RC.7 rejects an existing ID, including pending additions in the same proposal. |
| `RevokeSigningKey` | Revoke a key, and with `cascade` every key descended from it (BFS over the parent relation). |
| `SetSigningConfig` | Cluster-wide flags such as `require_signatures`. |

The **first** `RegisterSigningKey` is the bootstrap: it has no parent because no signing key exists yet to authorise it. `authorizeUnsignedBatch()` in admission allows that single unsigned bootstrap to land. Every subsequent registration must be signed by an existing key.

RC.7 enforces strict creation on every registration at Raft apply.
An ID already present in the committed key store or staged earlier in the
same batch yields `SIGNING_KEY_ALREADY_EXISTS` (`AlreadyExists` / HTTP 409).
The existing registration stays valid. To replace key material or change the
parent, revoke the ID first, then register it with a valid signer. Idempotent
retries replay their recorded result before execution. Earlier releases
supported upserts for unmarked registrations. The
[RC.7 fresh-storage cutover](../../../../ops/upgrades.md#one-time-compatibility-break-in-rc7)
starts a new Raft and audit history. See
[Cascade and the effective parent](#cascade-and-the-effective-parent).

### Cascade and the effective parent

`RevokeSigningKey` with `cascade` removes the revoked key and its entire descendant subtree, and records the descendants in `RevokedSigningKeyLog.cascaded_key_ids`.

Which keys are descendants is decided by the **effective** parent relation: the committed key store with the current batch's staged signing updates folded over it **in order**, last write per key ID winning (`state.WriteSet.GetSigningKeyChildren`). That is the same sequence `WriteSet.Merge` replays into Pebble and the in-memory `KeyStore`. Checkpoint restore copies the persisted state directly.

Two consequences inside a single signed batch, both following from "the last registration decides":

- A key revoked earlier in the batch and then **re-registered** under the revoke target **is** cascaded. The registration supersedes the removal, so the key is back in the subtree when the cascade runs.
- A key revoked and then **registered under a new parent** is cascaded if the new parent is inside the subtree. A parent outside the subtree leaves the key outside the cascade.

Since the parent is the batch signer, reassignment means submitting the registration in a batch signed by the intended new parent, and an empty parent is reachable only for the unsigned bootstrap registration — once any key exists, `authorizeUnsignedBatch` rejects unsigned registration, so every registration is signed and therefore parented. The FSM still handles an empty `ParentKeyId` deterministically: recovery rebuilds roots from parent-less persisted rows.

A batch boundary does not change either answer: the same ordered operations produce the same surviving key set whether they are submitted as one signed batch or several. Deriving the cascade from an unordered view of the staged updates is what made those two disagree (EN-2011).

Revocation's only persistent representation is **row absence** — the stored row carries no revoked flag — so a cascade that misses a key leaves a fully working credential behind. Signature verification looks the requested key ID up in the `KeyStore` and verifies against that key's own public key; it never walks up to the parent, so revoking a parent does not by itself disable a surviving child.

Registration validates the shape of the two key IDs. Revoking a key and registering it under a surviving descendant can create a cycle. The cascade walk carries a visited set for that reason — it runs inside Raft apply, where a non-terminating walk would wedge every replica at once and replay on every restart. A cycle is an operator mistake, not a supported topology.

The audit-side re-derivation in `check.signingVerifier` folds the same orders in the same sequence and walks the same relation, so it reaches the same descendant set without reproducing any batch-local bookkeeping. It never reads `cascaded_key_ids` off the log — re-deriving the cascade is the point of the pass, and trusting the recorded list would let a tampered projection justify itself.

Because registrations and revocations go through Raft, key changes are subject to consensus latency: between submission and FSM apply, a soon-to-be-revoked key remains valid. Operationally this is the same trade-off as any Raft-mediated control plane change.

### Maintenance mode interaction

Maintenance permits only maintenance-toggle client requests; it does not
provide an unsigned signing-management recovery bypass. Existing signing keys
still require signatures for registration, revocation and configuration changes,
even when ordinary request signing is optional. When there are no keys and no
undecodable signing rows, bootstrap registration may be unsigned regardless of
`require_signatures`, but it must occur outside maintenance. Corrupt key rows
close that bootstrap exception and require recovery of valid signing state.
See [maintenance mode](../../../../ops/maintenance-mode.md).

### Leader-internal proposals

Background work the leader schedules — query-checkpoint creation and other scheduled maintenance — travels through admission as an unsigned batch under a **system actor** (`auth.WithSystemActor`, attributed to a `commands.Component*`). `authorizeUnsignedBatch()` admits these even when signing is mandatory. The exception is safe because the system actor is set only by server-internal code and is never derived from client input, so it cannot be forged over the wire; and the resulting order is audited under a named `system` principal, so it is still attributable in the audit chain. Mandatory signing authenticates *client* writes; the leader's own audited proposals are already inside the trust boundary. Without this exception a signed cluster could never create query checkpoints.

## Signing is not replay protection

Signatures prove **non-repudiation**: the client cannot deny submitting a request whose signature verifies under their public key. They do not, by themselves, prevent a man-in-the-middle from re-submitting the same signed batch later.

Replay protection is the job of the **idempotency key** + the FSM-side replay cache (see [pipeline.md § Idempotency](pipeline.md#idempotency)). A re-submitted signed batch with the same idempotency key returns the original outcome reference rather than executing again. A newly signed batch with a fresh idempotency key is, by design, treated as a new request; changing that key under an existing signature fails verification. An empty key permits repeated execution, and an expired key follows the existing eviction/replay contract.

## Cross-language constraint

The signed payload is the published protobuf `ApplyBatch` format, not a Go-specific canonical encoding. Preserve its wire contract and the original envelope bytes through forwarding and audit capture. A different valid protobuf encoding may decode to the same value and still authenticate, provided the client signs the bytes it actually sends. Never assume the Go SDK is the only consumer.

## Failure modes

| Symptom | Cause |
|---------|-------|
| `ErrInvalidSignature` returned at admission | Wrong key ID, tampered payload, or wrong private key. |
| Bootstrap registration rejected | Existing or undecodable signing rows close unsigned bootstrap; maintenance also blocks registration. |
| Client cannot verify a retained response | Retain the original trusted response public key and envelope; Discovery only describes current keys and cannot retroactively authenticate an old response. |
| Audit hash mismatch with a valid client batch signature | The batch proof does not authenticate the complete audit header and chain. Investigate audit history; stored logs are separately compared with audit-derived execution. |
