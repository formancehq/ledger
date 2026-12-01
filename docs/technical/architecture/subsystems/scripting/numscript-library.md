# Numscript Library

The numscript library is a per-ledger repository for storing, retrieving, and referencing reusable numscript programs with semantic versioning. Scripts stored in the library can be referenced when creating transactions, avoiding the need to inline the script content in every request.

## Concepts

### Versioning Model

Each numscript is identified by a **name** (e.g. `payment-with-fees`) scoped to a ledger, and holds one or more **versions**. The library is **immutable and append-only**:

- **Every version is an explicit full semver** (`major.minor.patch`). Saving with an empty, `"latest"`, or partial version is rejected with `NUMSCRIPT_INVALID_VERSION`.
- **Content entries are immutable.** Within a live ledger, `payment-with-fees` `1.0.0` cannot be overwritten or individually removed. Re-saving the same `(name, version)` returns `NUMSCRIPT_VERSION_ALREADY_EXISTS`.
- **There is no per-version delete or restore.** Deleting the owning ledger range-deletes its library projections; retained audit history remains available to the checker.
- **A version can carry a description.** The optional free-text `description` (at most 1024 bytes) is stored with that version and is part of its immutable entry, so changing it means saving a new version. It is part of the audited `SaveNumscriptOrder` and `SavedNumscriptLog`, and the checker compares it with the stored entry. Newline and tab are allowed; any other C0, DEL or C1 control character is rejected so stored text cannot carry terminal escape sequences. Both rejections return reason `VALIDATION`; the audit log records the failure code `NUMSCRIPT_DESCRIPTION_TOO_LONG` or `NUMSCRIPT_DESCRIPTION_INVALID_CHAR`. ledgerctl escapes control characters, including newline and tab, when it prints a description. Servers before `v3.0.0-rc.5` ignore the field and still save the version, so a client that depends on the description checks that the save response echoes it.
- **Each name has a `latest` pointer equal to the greatest stored semver.** Saving advances the pointer to `max(current, saved)`. Versions may be saved out of order — saving `1.0.0` after `2.0.0` leaves the pointer at `2.0.0`.

Because there is no soft-delete state, a stored version has no derived status: it simply exists, and exactly one of them (the greatest) is what the latest pointer resolves to.

`ListNumscriptVersions` returns the current latest pointer plus every stored version, ordered highest semver first. `ListNumscripts` returns the greatest version of each named script in the ledger.

The gRPC read requests `GetNumscript`, `ListNumscripts`,
`ListNumscriptVersions`, and `GetTemplateUsage` require a nonempty ledger name.
The three requests targeting a single script also require a nonempty script
name. Generated protobuf validation rejects missing values before opening a
read handle. Previously, these values reached the read controller and could
return a not-found result. Clients must supply the ledger and script name;
`GetNumscript.version` may still be empty to select the latest version. This
changes input errors only, with no wire or stored-data change.

### Version Resolution

The read-only APIs (`GetNumscript`) resolve the `version` selector as follows:

| Input | Strategy | Resolved to |
|---|---|---|
| `""` (empty) or `"latest"` | Read the latest pointer (greatest stored semver), then fetch that exact version | Greatest stored semver, or `NOT_FOUND` if the name has no versions |
| `"1.0.0"` (full semver) | Direct lookup on the exact semver key | Exact match or `NOT_FOUND` |
| `"1.0"` (major.minor) | Scan the name’s versions, filter major/minor, take the highest numeric semver | Highest `1.0.x` patch |
| `"1"` (major only) | Scan the name’s versions, filter major, take the highest numeric semver | Highest `1.x.y` minor+patch |
| Anything else: a non-canonical spelling (`"01.0.0"`, `"1.02"`, `"01"`) or not a version (`"x"`, `"1.2.3.4"`) | None | `NOT_FOUND` |

Every component of a full or partial selector must be canonical decimal, with no sign and no leading zero, the same form `SaveNumscript` requires. A stored version is only reachable through its exact spelling, so `"01.0.0"` does not read `1.0.0`.

Empty and partial (`"1"`, `"1.0"`) selectors are a **read-only** convenience, the partial ones parsed by `semver.ParsePartial()` (`internal/pkg/semver/`). They resolve outside the FSM, where a Pebble scan is allowed, and always return a concrete version. Save rejects them: only a full semver is storable.

An **executable** `ScriptReference` in a transaction is stricter — `version` is required and accepts only the literal `"latest"` or an exact full semver; empty and partial selectors are rejected at admission with `NUMSCRIPT_INVALID_VERSION`. The selector is state-independent, so this is a structural gate (`validateOrderContent`) that runs on every accepted order — including one the FSM goes on to skip for a reference conflict, whose script is never resolved. The two forms are rejected for different reasons:

- An **empty** selector is resolvable (it would follow the same latest pointer as `"latest"`), but the selector a caller submits is what the audit chain records, so an executable reference must state the version it intends explicitly rather than leave it implicit.
- A **partial** selector resolves through a Pebble range scan, which the FSM apply path cannot make (invariant #3). `"latest"` stays legal because the FSM resolves it through the covered latest-pointer attribute instead — see [Resolution Flow](#resolution-flow--admission-plans-the-fsm-resolves).

### Syntax Validation

Admission compiles parsed source before proposing a library save. It binds
no transaction arguments and reads no balances or metadata. The FSM still
decides syntax errors. The same compiler policy applies at save, inline
admission, and execution. Ledger forbids asset scaling and `scoped()`.
A feature declaration in the script cannot enable them. This check covers
all branches the compiler lowers, including a fallback that can be selected
if a balance changes. The compiler omits fallback branches of an uncapped
`oneof`. A mention of a denied feature in such a branch can pass validation
and never runs.

A compilation refusal never appends a version or advances `latest`. Clients
can correct the source and retry with the same version and idempotency key.
The FSM does not rewrite immutable library entries. See the
[admission contract](../admission/admission-terminal-verdicts.md#unsupported-numscript-features-and-static-compile-failures).

### Read-only source analysis

`BucketService.AnalyzeNumscript` and `POST /v3/numscripts/analyze` accept
`{source, version}`. The required language version is `v1`; it is distinct from
the semver attached to a saved library entry. Analysis parses and compiles the
source with the Numscript library used for execution. It returns input names and
Numscript type spellings in name order, excluding variables with in-script
origins. Recognized source failures return no inputs and one or more diagnostics with
`version`, `syntax`, `feature`, or `compile` kind, a machine-readable code,
message, and zero-based source coordinates where available. Empty source and
unsupported versions are diagnostics. Sources longer than 64 KiB receive
`SOURCE_TOO_LONG`; sources with more than 32 `/*` markers receive
`SOURCE_TOO_COMPLEX`, including when comments are balanced. The marker scan is
conservative and also counts markers
inside string literals. These limits are checked before invoking the parser
because the upstream lexer uses a recursive rule for block comments. An
internal parser or compiler failure returns a server error without an analysis
payload. Malformed HTTP JSON is a transport 400; HTTP request bodies over
4 MiB return `413 BODY_TOO_LARGE`.

Scripts opt into experimental features with `#![feature("...")]`; the host
permits the same feature set as transaction execution. Unknown flags and gated
constructs receive `feature` diagnostics. Analysis never binds values,
resolves `balance()` or `meta()` against state, executes a transaction, opens a
ledger, saves a script, or enters Raft. It therefore cannot validate
state-dependent expressions or runtime values. Both endpoints require the
query-read scope. Repeated calls return the same schema or diagnostics for the
same source and server version, with no persisted effect.

## API

### HTTP Endpoints

Library paths below are relative to `/v3/{ledger}`. The source-analysis
endpoint above is cluster-scoped and uses its explicitly shown path.

| Method | Path | Description |
|---|---|---|
| `PUT` | `/numscripts/{name}` | Save a new immutable version (explicit full semver) |
| `GET` | `/numscripts/{name}?version=` | Get a numscript (empty/`latest` = greatest semver) |
| `GET` | `/numscripts/{name}/versions` | List the latest pointer and every stored version |
| `GET` | `/numscripts` | List the greatest version of each named script |

#### Save Numscript

```
PUT /numscripts/payment-with-fees
Content-Type: application/json

{
  "content": "vars { monetary $amount } send $amount ( source = @treasury destination = @merchant )",
  "version": "1.0.0",
  "description": "Charge a merchant fee"
}
```

`description` is optional.

Response: `201 Created` with a log entry containing the `NumscriptInfo`. Returns `409` if the version already exists, `400` if the version is not a full semver or the content fails to parse.

#### Get Numscript

```
GET /numscripts/payment-with-fees?version=1.0.0
```

Response: `200 OK` with `NumscriptInfo` (name, content, version, createdAt, and description when set). Returns `404` if the numscript or version does not exist.

#### List Numscript Versions

```
GET /numscripts/payment-with-fees/versions
```

Response: `200 OK` with the current latest version and every stored version (highest semver first), each with its createdAt and description when set.

#### List Numscripts

```
GET /numscripts
```

Response: `200 OK` with an array of `NumscriptInfo` (greatest version of each named script).

### gRPC

The `BucketService` exposes:
- `SaveNumscript` via the `Apply` RPC (the only write; goes through Raft)
- `GetNumscript(GetNumscriptRequest) returns (NumscriptInfo)` (read)
- `ListNumscripts(ListNumscriptsRequest) returns (stream NumscriptInfo)` (read, streaming)
- `ListNumscriptVersions(ListNumscriptVersionsRequest) returns (ListNumscriptVersionsResponse)` (read; response carries `latest_version` + `versions`)

### CLI

```bash
# Save a version (explicit full semver, required)
ledgerctl numscripts save payment-with-fees --file script.num --version 1.0.0 --ledger my-ledger

# Save a version with a description
ledgerctl numscripts save payment-with-fees --file script.num --version 1.1.0 --description "Charge a merchant fee" --ledger my-ledger

# Save from stdin
cat script.num | ledgerctl numscripts save payment-with-fees --version 1.0.0 --ledger my-ledger

# Get latest version (greatest stored semver)
ledgerctl numscripts get payment-with-fees --ledger my-ledger

# Get specific version
ledgerctl numscripts get payment-with-fees --version 1.0.0 --ledger my-ledger

# List the greatest version of each script
ledgerctl numscripts list --ledger my-ledger

# List the latest pointer and every stored version
ledgerctl numscripts versions payment-with-fees --ledger my-ledger
```

## Error Handling

| Error | Reason code | HTTP | gRPC | When |
|---|---|---|---|---|
| Name required | — | 400 | INVALID_ARGUMENT | Empty name |
| Content required | — | 400 | INVALID_ARGUMENT | Empty content |
| Parse error | `NUMSCRIPT_PARSE_ERROR` | 400 | INVALID_ARGUMENT | Invalid Numscript syntax |
| Invalid version | `NUMSCRIPT_INVALID_VERSION` | 400 | INVALID_ARGUMENT | Save version is not a full semver |
| Description too long | `VALIDATION` (audit failure code `NUMSCRIPT_DESCRIPTION_TOO_LONG`) | 400 | INVALID_ARGUMENT | Save description exceeds 1024 bytes of UTF-8 |
| Description control character | `VALIDATION` (audit failure code `NUMSCRIPT_DESCRIPTION_INVALID_CHAR`) | 400 | INVALID_ARGUMENT | Save description contains a C0, DEL or C1 control character other than newline and tab |
| Version exists | `NUMSCRIPT_VERSION_ALREADY_EXISTS` | 409 | ALREADY_EXISTS | The `(name, version)` is already stored (immutable) |
| Not found | `NUMSCRIPT_NOT_FOUND` | 404 | NOT_FOUND | Get a non-existent numscript or version |
| Not runnable on the VM | `NUMSCRIPT_COMPILE_ERROR` | 400 | INVALID_ARGUMENT | A typed compiler rejection has structured facts and can be audited. An unclassified compiler diagnostic keeps this public reason but exits without an audited verdict or frozen idempotency key. |
| Failed during resolution or execution | `NUMSCRIPT_EXECUTION_ERROR` | 400 | FAILED_PRECONDITION | A transaction's script fails on its own terms, during dependency resolution or on the VM: invalid account name, missing or mistyped var, mismatched currencies, bad portion, division by zero, missing or malformed metadata, negative balance read, negative amount, allotment not summing to 1, send-all from an unbounded source, posting amount wider than 256 bits. Values can come from `balance()` or `meta()`, so the outcome can depend on state — `ErrNumscriptExecution` |

## Script References in Transactions

Instead of inlining a numscript in every `CreateTransaction` request, clients can pass a `ScriptReference` that points to a script stored in the library. The reference's `version` is required and accepts only the literal `"latest"` or an exact full semver — the executable subset of the [version resolution](#version-resolution) rules.

### Protobuf

```protobuf
message ScriptReference {
  string name = 1;
  string version = 2; // required: "latest" or an exact full semver
  map<string, string> vars = 3;
}

message CreateTransactionPayload {
  // ...
  ScriptReference script_reference = 8;
}
```

### Metadata-only execution

When an `ExecuteNumscript` action emits no postings but the merged result
contains account metadata (from the script or from the caller's
`accountMetadata` field), Ledger automatically treats it as a metadata-only
execution. A successful execution writes all account metadata atomically,
emits an auditable
`account_metadata_updated` ledger log, and does not allocate a transaction ID,
create `TransactionState`, or emit a `created_transaction` log. Replaying the
audit log applies the same account metadata writes.

The transaction-creation action requires postings from its Numscript and
returns `EMPTY_TRANSACTION` without them. An `ExecuteNumscript` action that
emits neither postings nor real account metadata also fails with
`EMPTY_TRANSACTION`.
Transaction metadata and transaction references are not valid in this mode.

### Resolution Flow — admission plans, the FSM resolves

Numscript content is a Pebble-backed projection, and the FSM apply path must never read Pebble (invariant #3) — so a transaction that references `"latest"` cannot resolve the pointer at apply time by itself. Resolution is split between admission (which reads Pebble but must not mutate the audited order) and the FSM (which is deterministic but reads only the cache through the coverage gate):

1. **Admission does not rewrite the reference.** The `"latest"` (or exact) selector is carried into the `raftcmdpb.Order` verbatim so the audited command matches what the client sent. Admission's only job is to *plan* the reads the FSM will make.
2. **Admission declares the coverage the FSM needs.** For a `"latest"` reference it declares the per-name latest-pointer key (`SubAttrNumscriptVersion`) and, having discovered the current greatest semver, the corresponding content key (`SubAttrNumscriptContent`). The greatest is computed as `max(intra-bulk overlay, persisted)` so a save earlier in the same bulk is visible. A save later in the bulk is not: the FSM applies it after the reference, so admission records the absence instead.
3. **The FSM verifies the selector.** After idempotency and transaction-reference checks, it reads the latest pointer through the coverage gate and compares it with the journaled value before looking up content. An exact selector starts at the content lookup. Each lookup verifies its call and observation.
4. **A changed pointer or content triggers re-admission.** A mismatch returns `STALE_INPUTS_RESOLUTION`. A matching call with missing coverage raises `COVERAGE_MISS`. A matching absent selector returns `NUMSCRIPT_NOT_FOUND` after verification of the full selector journal.

```
POST /{ledger}/transactions  { scriptReference: { name: "payment", version: "latest" } }
    │
    ▼
Admission
    ├── keep the "latest" selector in the Order (no mutation)
    ├── discover greatest = max(overlay, Pebble)
    └── declare needs: SubAttrNumscriptVersion{name} + SubAttrNumscriptContent{name, greatest}
    │
    ▼
Raft replication (all nodes)
    │
    ▼
FSM Apply: processCreateTransaction
    ├── GetNumscriptLatestVersion → greatest
    ├── verify journaled pointer observation
    │        └── changed → STALE_INPUTS_RESOLUTION (retry)
    └── ResolveNumscriptContent(name, greatest) → content
    │
    ▼
Normal transaction processing (parse, execute, postings...)
```

### Execution — script text is the committed input

The Numscript VM is the only execution engine. Admission runs a simulation
to record the order's reads and cover its predicted writes. The FSM executes
the compiled script with current values through the declared coverage.
An inline Raft order carries the script text and business variables. A library
order carries the name, selector, and business variables. The FSM verifies
the selector through the covered preload before resolving the content.
Neither order carries VM bytecode or encoded variables.

Admission parses and compiles the resolved script with its own
`NumscriptCache`, binds the variables, and executes it on a fresh VM instance
to validate the request and predict effects for later orders in the same
atomic batch. The script-dependent compile runs once per parsed cache entry;
variable binding is per order. A script the VM cannot compile is rejected at
admission with `NUMSCRIPT_COMPILE_ERROR` (`KindValidation`) when the failure
is an eligible admission verdict. A typed compiler
rejection supplies an auditable `ErrNumscriptCompile`; an unclassified compiler
diagnostic is returned without a committed business verdict. A compiler panic surfaces as
`ErrNumscriptRuntime`.

At apply, each replica compiles the resolved text and variables with its
bundled Numscript library (`numscript.SafeExecFromText`). It caches the parsed
script and one verified warm VM instance per script hash. The compiled program
and bound variables pass directly to the VM in memory; no local bytecode or
variables serialization is needed. A cold replica pays for compilation and
verification; a warm replica reuses the program and VM. A warm VM is reused
only for the exact local compilation from which it was built. The cache's size,
residency and eviction are node-local performance details. The VM store reads
only through the order's `Scope` and declared coverage, never from Pebble. The
library releases the store after every run, including errors, so a cached VM
does not retain a proposal's Scope.

The hash is XXH3-128 of the script text. It is not collision-resistant
against chosen inputs; the current cluster-wide write scope is the security
premise for using it as a cache key. Per-ledger write isolation would require
revisiting that premise.

The audit chain records business input rather than local compiled state. The
store checker recompiles audited scripts through the same text execution path.
A committed order accepted but not yet applied when binaries change is also
compiled by the binary that applies it. Therefore a rolling Numscript library
upgrade is correct only when both versions give the same result, error
classification, postings, metadata, and audit bytes for every in-flight and
replayed script. The text-only order removes bytecode-version coupling; it
does not prove semantic compatibility. An incompatible VM change requires an
explicit upgrade boundary or a state reset before mixed-version apply (see
[deployment](../../../../ops/deployment.md#numscript-library-upgrades)).

### Version Pinning Examples

Given a library with versions `1.0.0`, `1.0.5`, `1.2.0`, `2.0.0`:

| `scriptReference.version` | Resolved version | Behavior |
|---|---|---|
| `"latest"` | `2.0.0` (greatest) | Follows the greatest stored semver |
| `"1.0.0"` | `1.0.0` | Exact pin, never changes |
| `"2.0.0"` | `2.0.0` | Exact pin |
| `"3.0.0"` | `NOT_FOUND` | No such stored version |
| `""` | `INVALID_ARGUMENT` | The selector is required |
| `"1"` / `"1.0"` | `INVALID_ARGUMENT` | Partial selectors are read-only |

### Error Cases

| Condition | gRPC code | Reason |
|---|---|---|
| Both `script` and `scriptReference` set | `INVALID_ARGUMENT` | `SCRIPT_AND_REFERENCE_CONFLICT` |
| `version` empty, partial, or not a semver | `INVALID_ARGUMENT` | `NUMSCRIPT_INVALID_VERSION` |
| Script name not found / version not found | `NOT_FOUND` | `NUMSCRIPT_NOT_FOUND` |
| Latest advanced between admission and apply | `UNAVAILABLE` | `ErrStaleProposal` (client retries) |

## Storage

Numscript data lives in the attributes zone as two projections, both keyed by ledger-scoped keys (`internal/domain/keys.go`) and codified by sub-attribute codes (`internal/storage/dal/store.go`):

| Sub-attribute | Key | Value | Purpose |
|---|---|---|---|
| `SubAttrNumscriptContent` (`0x0A`) | `NumscriptEntryKey{LedgerName, Name, Version}` | `NumscriptInfo` | Immutable per-version content entry |
| `SubAttrNumscriptVersion` (`0x09`) | `NumscriptVersionKey{LedgerName, Name}` | `NumscriptVersionValue` | Per-name latest pointer (greatest stored semver) |

`NumscriptEntryKey` encodes `[ledger padded 64B][name]\x00[version]`; the version is stored as a plain semver string. `NumscriptVersionKey` encodes `[ledger padded 64B][name]`. Partial selectors scan all content entries for the ledger/name prefix, parse
each semver, and choose the highest matching numeric version. Lexicographic
string order is not semantic version order (for example `1.10.0` vs `1.2.0`).

Both projections are audit-log derivable and are re-verified by the checker — see [Checker: `compareNumscripts`](../checker/checker.md).

### Attribute Caches

Numscript data uses the same preloading pattern as other system attributes (see [Deterministic FSM](../fsm/deterministic-fsm.md)):

| Cache | Key type | Value type | Purpose |
|---|---|---|---|
| `NumscriptVersions` | `NumscriptVersionKey{LedgerName, Name}` | `NumscriptVersionValue` | Latest pointer per name |
| `NumscriptContents` | `NumscriptEntryKey{LedgerName, Name, Version}` | `NumscriptInfo` | Per-version content |

The FSM reads both only through the gated `Scope` (`GetNumscriptLatestVersion`, `ResolveNumscriptContent`, `IsCovered`), so every read is admitted by the per-order coverage bits (invariant #9).

### Admission Preloading

- **Save.** Admission declares both the latest pointer (`SubAttrNumscriptVersion`) and the target content key (`SubAttrNumscriptContent`) for the `(name, version)` being written, so the FSM can enforce immutability (duplicate → `NUMSCRIPT_VERSION_ALREADY_EXISTS`) and advance the pointer to the greatest semver.
- **Reference.** For a `"latest"` reference, admission declares the latest pointer plus the content key for the discovered greatest semver (see [Resolution Flow](#resolution-flow--admission-plans-the-fsm-resolves)). For an exact reference, it declares just that content key. Absent keys are declared with a `Declare` plan so a never-recorded script surfaces as `ErrNotFound` (→ `NUMSCRIPT_NOT_FOUND`) rather than a coverage fault.
- **Unresolved reference.** Admission forwards the order with coverage for the selector reads, omitting the content key when `latest` found no version. Its preparation journal records the selector reads through the final absence. A save that changes the observed key before apply makes the journal stale. After idempotency lookup, the FSM verifies the journal against the covered cache reads before auditing a fresh `NUMSCRIPT_NOT_FOUND`. A keyed retry replays its retained outcome after the library changes. See [the replay contract](../admission/idempotency.md#replay-after-a-referenced-script-is-removed).

### Intra-Batch Propagation

Multiple orders in a single Raft proposal share the same `WriteSet` state; the `Derived` overlay ensures later orders see earlier writes. Admission plans a bulk sequentially with a greatest-wins overlay so, e.g.:

1. Order 1: `SaveNumscript("transfer", "1.0.0")` — succeeds, pointer → `1.0.0`
2. Order 2: `SaveNumscript("transfer", "2.0.0")` — succeeds, pointer → `2.0.0`
3. Order 3: transaction referencing `"latest"` — resolves to `2.0.0` (sees Orders 1–2)

## Architecture

### Write Path

```
HTTP PUT /numscripts/{name}
    │
    ▼
HTTP Handler → backend.Apply(SaveNumscriptRequest)
    │
    ▼
Controller → Raft Propose(SaveNumscriptOrder)
    │
    ▼
Admission: extractLedgerScopedNeeds()
    ├── SubAttrNumscriptVersion: latest pointer from Pebble
    └── SubAttrNumscriptContent: target (name, version) entry from Pebble
    │
    ▼
Raft replication (all nodes)
    │
    ▼
FSM Apply: processSaveNumscript()
    ├── semver.Parse(version) — reject non-full-semver
    ├── duplicate content → NUMSCRIPT_VERSION_ALREADY_EXISTS
    ├── read current greatest (before write)
    ├── PutNumscript(info)
    └── if greatest > saved: keep pointer; else advance to saved
    │
    ▼
WriteSet.Merge()
    ├── content entry → Pebble (SubAttrNumscriptContent)
    └── latest pointer → Pebble (SubAttrNumscriptVersion)
```

### Read Path

```
HTTP GET /numscripts/{name}?version=
    │
    ▼
HTTP Handler → backend.GetNumscript(name, version)
    │
    ▼
Controller → query.ReadNumscript(versionAttr, contentAttr, reader, ledger, name, version)
    │
    ├── version == "" / "latest"
    │       → ReadNumscriptLatestVersion(name) → greatest (e.g. "2.0.0")
    │       → readNumscriptExact(name, "2.0.0")
    │
    ├── depth == 3 (e.g. "1.0.0")
    │       → readNumscriptExact(name, "1.0.0")
    │
    └── depth < 3 (e.g. "1" or "1.0")
            → resolvePartialVersion(): range scan, highest match
```

## File Map

| Layer | File | Contents |
|---|---|---|
| HTTP | `internal/adapter/http/handlers_save_numscript.go` | PUT handler |
| HTTP | `internal/adapter/http/handlers_get_numscript.go` | GET handler |
| HTTP | `internal/adapter/http/handlers_list_numscripts.go` | List handler |
| HTTP | `internal/adapter/http/handlers_list_numscript_versions.go` | List-versions handler |
| CLI | `cmd/ledgerctl/numscripts/` | One file per subcommand (`save`, `get`, `list`, `versions`) |
| Business logic | `internal/domain/processing/processor_numscript_library.go` | `processSaveNumscript` |
| FSM reference resolution | `internal/domain/processing/processor_transaction.go` | Latest-pointer resolution + coverage check |
| Errors | `internal/domain/errors.go`, `reason.go` | Error types and reason codes |
| Scope interface | `internal/domain/processing/store.go` | `Scope` numscript methods |
| State buffer | `internal/infra/state/write_set.go` | `PutNumscript`, `SetNumscriptLatestVersion`, `GetNumscriptLatestVersion`, `ResolveNumscriptContent` |
| Gated scope | `internal/infra/state/scope.go` | Coverage-gated numscript reads |
| Query | `internal/query/numscript.go` | `ReadNumscript`, `ReadNumscriptLatestVersion`, `ReadAllNumscripts`, `ReadAllNumscriptVersions` |
| Admission | `internal/application/admission/admission.go` | `plan.Coverage` declaration + script reference planning |
| Admission overlay | `internal/application/admission/overlay.go` | Intra-bulk greatest-wins overlay |
| Checker | `internal/application/check/checker.go` | `compareNumscripts` projection verification |
| Semver | `internal/pkg/semver/semver.go` | `Version`, `Parse`, `ParsePartial`, `Compare` |
| DAL keys | `internal/domain/keys.go` | `NumscriptVersionKey`, `NumscriptEntryKey` |
| DAL codes | `internal/storage/dal/store.go` | `SubAttrNumscriptVersion`, `SubAttrNumscriptContent` |
| Proto | `misc/proto/common.proto` | `NumscriptInfo`, `NumscriptVersionValue`, `NumscriptVersionEntry` |
| Proto | `misc/proto/raft_cmd.proto` | `SaveNumscriptOrder` |
| Proto | `misc/proto/bucket.proto` | gRPC service methods, `ScriptReference` |
| gRPC errors | `internal/adapter/grpc/errors.go` | Error-to-gRPC-status mapping |
| E2E tests | `tests/e2e/business/numscript_library_test.go` | Library and versioning tests |

## Related Documentation

- [Numscript Language](../../../contributing/numscript.md) — DSL syntax, features, and usage in transactions
- [Deterministic FSM](../fsm/deterministic-fsm.md) — Cache, preloading, and generation-based architecture
- [Checker](../checker/checker.md) — `compareNumscripts` projection verification
- [System Attributes](../attributes/attributes.md) — Attribute types, caching, and compaction
- [Idempotency Keys](../admission/idempotency.md#numscript-dependency-resolution-failures) — how admission classifies a dependency-*discovery* failure (distinct from the `ScriptReference` version resolution above) as terminal vs. forwardable, by selector mutability and read-attempt provenance
- [API Comparison](../../../contributing/api-comparison.md) — Feature parity tracking
