# Request and Response Signing

## Overview

Request signing is what makes a Ledger v3 batch **tamper-evident end-to-end**: the client signs the exact bytes it submits, the server verifies them without re-serialising, and the resulting log entries carry the original signature into the audit trail. Response signing does the symmetric thing on the way back: the server signs the committed logs so clients can audit them after the fact.

Signing is **optional by default** and can be made mandatory cluster-wide via `signing require`. When mandatory, unsigned batches are rejected at admission, except for the narrow cases below (bootstrap registration, maintenance mode, and leader-internal proposals). Operations documentation lives in [`docs/ops/signing.md`](../../../../ops/signing.md) and the maintenance-mode interaction is covered in [`docs/ops/maintenance-mode.md`](../../../../ops/maintenance-mode.md); this page covers the architecture.

## Algorithm

**Ed25519** throughout. Public keys are 32 B, private seeds are 32 B, signatures are 64 B. The `internal/domain/crypto/signing` package wraps Go's stdlib `crypto/ed25519` — no custom curve work.

### Algorithm selection and compatibility

`signature.Algorithm` currently has one implemented value: `ALGORITHM_ED25519 = 0`. The zero value deliberately identifies every v3.0 envelope and key registration, whose wire encoding omitted an algorithm field. `SignedApplyBatch`, `SignedLog`, and `RegisterSigningKeyRequest` carry additive algorithm fields. The corresponding internal order and registration log carry the same field. The in-memory key store binds each key ID to its algorithm and bytes; admission rejects an envelope whose algorithm differs from its registered key. `signing.verifierFor` centralizes algorithm-specific key length, signature length, and verification. New clients may request a response-signature algorithm through `ApplyRequest.response_signature_algorithm`; zero keeps the Ed25519 behavior used by old clients. Discovery keeps its legacy Ed25519 `response_signing` field and lists available signing keys in `response_signing_keys`.

Code inside the Ledger module can use `actions.SignBatchWithSigner` with a
`BatchSigner` that declares its algorithm and signs the exact protobuf payload
bytes. These Go helpers use `internal/proto` types and are not importable by
external Go clients. External clients use published protobuf bindings and sign
the exact serialized `ApplyBatch` bytes. `SignBatchWithSigner` checks the
client library's compiled verifier registry before invoking the signer, so a
server-only upgrade cannot enable a new algorithm for this helper. It also
rejects signatures of the wrong length. `actions.SignBatch`
remains the module-local Ed25519 convenience API. The CLI still loads
Ed25519 seeds; adding another algorithm will require its key provisioning and
CLI representation.

Admission rejects an unsupported key-registration algorithm before Raft. Request verification rejects an unsupported envelope algorithm before checking the signature. The public Apply handler rejects an unsupported response algorithm before execution. A client asking for a future algorithm must also require a signed response and verify the returned envelope's algorithm; an old server can ignore an additive request field and still return Ed25519 or an unsigned response. There is no fallback from an unsupported algorithm to Ed25519 on a current server.

Clients must not send the new algorithm field or other unknown protobuf fields
to a pre-upgrade server as a way to negotiate support. The released Ed25519
envelope omits the algorithm field. A pre-upgrade leader may preserve unknown
envelope fields in a committed proposal without interpreting them; such client
inputs are outside the supported mixed-version contract. No nonzero algorithm
is enabled by this change. `SignedAuditAlgorithm` is the committed activation
boundary for the hash of a nonzero request algorithm. A later change that
enables one must test mixed-version apply and historical
audit replay before clients can send nonzero selectors.

HTTP signed requests accept an optional `Formance-Signature-Algorithm` decimal
enum header. Absence or `0` preserves Ed25519; an unsupported value is rejected
before admission, and the signature length follows the selected verifier. The
header alone selects the signed representation, so it cannot be ignored as an
ordinary unsigned request. A future nonzero algorithm needs a server upgrade
before HTTP clients send its header. A pre-upgrade HTTP server can ignore this
new header, so future clients must verify server support before relying on it;
the header alone is not a downgrade-proof negotiation with older binaries.

A future client registering a nonzero-algorithm key must check the returned
`RegisteredSigningKeyLog.algorithm` before trusting the registration: an older
server can ignore the additive registration field and store a same-sized key as
Ed25519. The same rule applies to requested response algorithms. Admission
prevents an active key ID or two registrations in one batch from changing
algorithm; a durable historical key-ID reuse fence must be implemented before
enabling a second algorithm if key IDs must remain unique after revocation.

This change does **not** enable another algorithm or change persisted Ed25519 bytes. Ed25519 keys still use `SubGlobSigningKey` with `[32-byte public key][parent key ID]`. A nonzero-algorithm key uses the separate `SubGlobSigningKeyV2` prefix (`0x1A`) and a versioned, length-framed algorithm/key/parent value. An in-value magic prefix cannot distinguish the formats because any Ed25519 public key can start with those bytes. Recovery and listing read both prefixes, reject duplicate IDs when the legacy row is decodable, and retain an unknown algorithm's bytes without authorizing its use. A malformed legacy row is reported and skipped before duplicate detection; a same-ID versioned row can therefore be returned. The checker reports the malformed row, but recovery does not guarantee behavior for altered storage. The checker compares the algorithm and bytes against audited registration orders. The current checkpoint-only backup preserves the persisted rows and audit history together; incremental export replay is no longer supported.

The audit signature payload for Ed25519 remains the length-prefixed key ID, signature, and payload. A proposal marked with `SignedAuditAlgorithm` appends a nonzero algorithm's four-byte number; unmarked proposals retain the released hash preimage even if an old leader copied an opaque selector into Raft. Historical registrations retain their original public key and algorithm in the audit log, even after the active key is revoked. Verifiers must retain each algorithm's verification implementation for the full audit retention period; revocation only stops new admission.

A future nonzero key registration must wait for its own consensus-safe activation or an equivalent mandatory stopped-upgrade boundary before it can commit. A nonzero request signature must wait for committed `SignedAuditAlgorithm` activation after every member advertises support for the audit preimage. Rollback to RC.4 is already unsafe after the storage migration commits, before capability activation. Independently, once `SignedAuditAlgorithm` activates, a binary that does not support that capability cannot reopen the cluster, even if every signature is still Ed25519. The first nonzero key write needs a further format-specific rollback fence against older binaries that cannot read the new key prefix and might reopen unsigned bootstrap if no legacy key remains; it is not the first rollback boundary. Adding an algorithm still requires its verifier and signer, client/SDK/CLI support, key provisioning, and size/latency/retention benchmarks.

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

## Verification

### Server side

```go
func Verify(pubkey []byte, payload []byte, sig []byte) error
```

Source: `internal/domain/crypto/signing/signing.go`. The function checks `len(payload) > 0`, `len(sig) == 64`, then calls `ed25519.Verify(pubkey, payload, sig)`. No re-serialisation, no field-by-field validation — only the raw payload signed by the client.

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
| `SubGlobSigningKey` | Legacy Ed25519 public key and parent per active key ID. |
| `SubGlobSigningKeyV2` | Versioned algorithm, full public key and parent for a future nonzero algorithm. |
| `SubGlobSigningConfig` | Cluster-wide `require_signatures` flag. |

An in-memory `KeyStore` mirrors the on-disk rows for hot lookups during admission. Recovery reads both persisted key prefixes; checkpoint-only cross-cluster restore carries their original rows and audit history.

### Lifecycle

Keys are managed by Raft-replicated orders (`processor_signing.go`):

| Order | Effect |
|-------|--------|
| `RegisterSigningKey` | Register a new public key. Its parent is the **signer of the registration request**. Capability-marked orders reject an existing ID; historical unmarked orders replay as upserts. |
| `RevokeSigningKey` | Revoke a key, and with `cascade` every key descended from it (BFS over the parent relation). |
| `SetSigningConfig` | Cluster-wide flags such as `require_signatures`. |

The **first** `RegisterSigningKey` is the bootstrap: it has no parent because no signing key exists yet to authorise it. `authorizeUnsignedBatch()` in admission allows that single unsigned bootstrap to land. Every subsequent registration must be signed by an existing key.

After `StrictSigningKeyCreate` activates, admission marks each
registration proposal. At Raft apply, its registrations reject an ID already present in
the committed key store or staged earlier in the same batch with typed
`SIGNING_KEY_ALREADY_EXISTS` (`AlreadyExists` / HTTP 409). The rejection leaves
the public key, parent, signing authority and success log unchanged. Revoking
an ID first permits registering it again. Idempotent retries replay their
recorded result before execution. Historical unmarked orders keep upsert
semantics on WAL and audit replay, including a changed parent. See
[Cascade and the effective parent](#cascade-and-the-effective-parent).

### Cascade and the effective parent

`RevokeSigningKey` with `cascade` removes the revoked key and its entire descendant subtree, and records the descendants in `RevokedSigningKeyLog.cascaded_key_ids`.

Which keys are descendants is decided by the **effective** parent relation: the committed key store with the current batch's staged signing updates folded over it **in order**, last write per key ID winning (`state.WriteSet.GetSigningKeyChildren`). That is the same sequence `WriteSet.Merge` replays into Pebble and the in-memory `KeyStore`. Checkpoint restore copies the persisted state directly.

Two consequences inside a single signed batch, both following from "the last registration decides":

- A key revoked earlier in the batch and then **re-registered** under the revoke target **is** cascaded. The registration supersedes the removal, so the key is back in the subtree when the cascade runs.
- In historical unmarked batches, a key **reassigned** earlier in the batch is cascaded according to its new parent. Reassignment removes the old edge, but a parent inside the revoked subtree still carries the cascade to it.

Since the parent is the batch signer, reassignment means submitting the registration in a batch signed by the intended new parent, and an empty parent is reachable only for the unsigned bootstrap registration — once any key exists, `authorizeUnsignedBatch` rejects unsigned registration, so every registration is signed and therefore parented. The FSM still handles an empty `ParentKeyId` deterministically: recovery rebuilds roots from parent-less persisted rows.

A batch boundary does not change either answer: the same ordered operations produce the same surviving key set whether they are submitted as one signed batch or several. Deriving the cascade from an unordered view of the staged updates is what made those two disagree (EN-2011).

Revocation's only persistent representation is **row absence** — the stored row carries no revoked flag — so a cascade that misses a key leaves a fully working credential behind. Signature verification looks the requested key ID up in the `KeyStore` and verifies against that key's own public key; it never walks up to the parent, so revoking a parent does not by itself disable a surviving child.

The parent graph is not validated: registration shape-checks the two key IDs and never confirms the parent exists, so `register a under b` followed by `register b under a` is accepted end to end and makes the graph cyclic. The cascade walk carries a visited set for that reason — it runs inside Raft apply, where a non-terminating walk would wedge every replica at once and replay on every restart. A cycle is an operator mistake, not a supported topology.

The audit-side re-derivation in `check.signingVerifier` folds the same orders in the same sequence and walks the same relation, so it reaches the same descendant set without reproducing any batch-local bookkeeping. It never reads `cascaded_key_ids` off the log — re-deriving the cascade is the point of the pass, and trusting the recorded list would let a tampered projection justify itself.

Because registrations and revocations go through Raft, key changes are subject to consensus latency: between submission and FSM apply, a soon-to-be-revoked key remains valid. Operationally this is the same trade-off as any Raft-mediated control plane change.

### Maintenance mode interaction

When signing is required and the operator needs to register a fresh key without an existing signer (e.g. all parents revoked), the cluster can be put into maintenance mode. In maintenance, admission rejects every client request type *except* `SetMaintenanceMode`; the separate leader-internal cluster-policy reconciliation path remains allowed. `authorizeUnsignedBatch()` is allowed to admit an unsigned registration on the way out. See `docs/ops/maintenance-mode.md`.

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
| Bootstrap registration rejected | `RequireSignatures()` is true and there is no parent key — solution is the maintenance-mode workaround above. |
| Client cannot verify a stored log | Server's response key has rotated; client must refresh via the Discovery RPC or the `--response-verify-key` flag. |
| Audit chain hash mismatch on entries with valid `Log.Signature` | Log entry tampered after the fact — caught by the checker, not by signature verification (the signature still verifies; the hash chain doesn't). |
