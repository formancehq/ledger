# Protocol Buffers and gRPC

The Raft transport layer and ledger service use gRPC for communication. Protocol buffer definitions are stored in `misc/proto/`, and generated Go code is placed in internal packages.

## File Locations

### Protocol Definitions (`misc/proto/`)

| File | Contents |
|------|----------|
| `raft_transport.proto` | Raft transport messages |
| `common.proto` | Common types (Posting, Transaction, Log, Uint256, etc.) |
| `raft_cmd.proto` | FSM command types (CreateLedger, DeleteLedger, CreateLog, etc.) |
| `bucket.proto` | gRPC service definitions (BucketService), includes mirror sync, promote |
| `cluster.proto` | Cluster management (ClusterService) |
| `snapshot.proto` | Snapshot service definitions |
| `audit.proto` | Audit log messages |
| `signature.proto` | Request signature types |
| `events.proto` | Domain event types |
| `restore.proto` | Restore service |

### Generated Code (`internal/proto/`)

| Package | Contents |
|---------|----------|
| `commonpb/` | Common types |
| `raftcmdpb/` | FSM command types |
| `servicepb/` | gRPC service |
| `clusterpb/` | Cluster state |
| `signaturepb/` | Signature types |
| `snapshotpb/` | Snapshot service |
| `auditpb/` | Audit log types |
| `eventspb/` | Domain event types |
| `restorepb/` | Restore service |

Raft transport generated code lives in `internal/proto/rafttransportpb/` (`raft_transport.pb.go`, `raft_transport_grpc.pb.go`).

## Regenerating Code

`just generate-proto` also runs `scripts/fix-vtproto-capability-length.go` to
reject malformed packed `fixed32` capability declarations in the generated
AuditEntry and Proposal decoders. The pinned vtprotobuf generator checks the
outer message length rather than the packed field boundary; the postprocessor
fails if its expected generated shape changes. Keep the malformed-wire tests
in both protobuf packages when updating the generator.

```bash
just generate-proto
```

This reads `.proto` files, generates Go code using `protoc-gen-go`, `protoc-gen-go-grpc`, `protoc-gen-go-vtproto`, and the custom plugins under `tools/` — `protoc-gen-dethash`, `protoc-gen-reader`, `protoc-gen-queryfilter-validity`, `protoc-gen-ledger-log-category`, and `protoc-gen-rpcauth` — and places files according to the `go_package` option.

### Custom plugins

- **`protoc-gen-dethash`** — deterministic (sorted-map) VT marshalers.
- **`protoc-gen-reader`** — read-only interface / wrapper views.
- **`protoc-gen-queryfilter-validity`** — emits `common_queryfilter_validity.pb.go`, the single source of truth for per-target `QueryFilter` condition validity (EN-1504). It reads the `common.allowed_query_targets` field-option extension annotating each arm of the `QueryFilter.filter` oneof with the `QueryTarget`s the condition is valid on, and generates the `ConditionKind` enum, `ConditionKindOf`, and the `ConditionValidForTarget` table. Both `internal/query` (compile + audit compilers) and `internal/adapter/http` (REST decode) consume the generated table, so validity rules cannot drift. To change what a condition is valid on, edit the annotation in `misc/proto/common.proto` and re-run `just generate-proto` — never edit the generated file. **Every oneof arm MUST carry an explicit declaration**: one or more `[(common.allowed_query_targets) = QUERY_TARGET_...]`, or `[(common.valid_on_no_query_target) = true]` for an arm deliberately valid on no target. An arm with neither (a forgotten annotation) makes `just generate-proto` **fail** with a clear message — it is a build error, not a silent all-false row — which is what makes the anti-drift gate real. Declaring both is rejected as contradictory.
- **`protoc-gen-ledger-log-category`** — emits `common_ledger_log_category.pb.go`, the exhaustive EN-1771 classifier used by the indexbuilder's durable ledger-history tracker. Every `LedgerLogPayload.payload` oneof arm must explicitly set `[(common.ledger_log_is_history) = true]` for HISTORY or `false` for CONTROL. The plugin checks option presence separately from its boolean value, so an omitted annotation is a generation error rather than an accidental CONTROL default.
- **`protoc-gen-rpcauth`** — validates the `common.auth_policy` method option on every BucketService and ClusterService RPC and emits `common_rpc_auth_policy.pb.go`. Each method must explicitly select `public: true`, a non-unspecified fixed scope, or a non-unspecified dynamic resolver. Missing and unknown policies fail generation. The generated lookup rejects unknown full method names and is also checked against the registered public gRPC services before the server binds its listener.
- **`protoc-gen-ledger-validate`** — reads input rules on protobuf fields, oneofs, and messages and generates `ValidateInput() proto.ValidationError` in each message's Go package. It also generates distinct semantic error types in `internal/proto`. Each field or oneof error carries its path, rule, stable code, and public message. Under a required-presence rule alone, a present zero-valued message or optional scalar passes; an absent field fails. A separate non-zero rule can reject that present zero value. `ValidateInputLocal()` checks direct fields and oneofs; `ValidateInput()` also delegates to explicitly annotated children and registered custom validators. Admission invokes these methods on new input, including the converted `Order` tree. Protobuf decoding, replay, and Raft apply do not call them. `just test-ledger-validate-generator` runs the separate module's rejection fixtures and is included in `pre-commit`.
- **`common.utf8_input_rule`** — opts a message into an iterative scan of all populated protobuf strings, including unannotated fields, map keys, and nested messages. The generated check runs before field and oneof rules and returns the rule's typed error without echoing malformed bytes. `Order` uses it before admission submits a proposal; replay and FSM apply do not invoke it.
- **`common.input_rules`** — declares ordered constraints on a singular field. Each rule carries its own `error_message` and stable `error_code`, so presence, non-zero, byte limits, RE2 regex, URL syntax, cron next-occurrence viability, explicitly forbidden strings, and allowed enum values can report different typed errors. Rules run in declaration order; fields run in field-number order, followed by oneofs. Multiple distinct regex rules may check separate aspects of the same field. The generator rejects a missing constraint or error, duplicate constraints other than distinct regexes, duplicate regex patterns, invalid field kinds, invalid regexes and URL schemes, empty or duplicate forbidden-value lists, unknown or duplicate enum names, and conflicting messages for a shared code. A present zero-valued message or optional scalar passes `required`; `non_zero` rejects zero scalar values. `allowed_enum_values` names enum constants, accepts a listed zero value, and skips an absent optional enum; combine it with `required` when absence is invalid. Byte limits measure UTF-8 bytes for strings. Regexes use Go search semantics, so anchor full-value patterns. URL checks parse syntax without network access and never expose submitted URLs in errors.
  The `semver_or_latest` constraint accepts `latest` or a canonical full
  `major.minor.patch` version with `uint32` components. An optional
  `error_reason` preserves an established public reason other than `VALIDATION`.
  The `cron_next_occurrence` constraint applies only to string fields on new
  input. It leaves malformed syntax for the existing audited FSM error path;
  for parseable schedules it rejects nonpositive `@every` intervals and
  schedules with no next occurrence at the admission clock. The generated
  error keeps the existing public reason and expression fact; its diagnostic
  message also includes the viability detail.
- **`common.map_key_input_rules`** — supports `non_zero`, `max_bytes`, `exact_bytes`, `regex`, `url`, and `forbidden_strings` on string map keys. Presence, `semver_or_latest`, and `allowed_enum_values` do not apply to map keys. Keys are visited in lexicographic order, and each key is checked in rule declaration order, so the first invalid key is deterministic. The generated error identifies the map field and rule without echoing the key. Direct field rules run before map-key rules, followed by oneof rules.
- **`common.oneof_input_rule`** — requires a real oneof with `required: true` and its own error declaration. A selected arm passes even when its value is zero. `SinkConfig.type`, `LedgerScopedOrder.payload`, and `LedgerApplyOrder.data` use this rule.
- **Rules on oneof arms** — `allowed_enum_values` may constrain a selected enum arm, including a listed zero value. `required` may reject a selected message arm with a nil payload. Unselected arms are skipped; a missing selection is handled separately by `common.oneof_input_rule`.
- **`common.validate_nested_for_input`** — opts a message field, repeated message field, or map with message values into generated child validation. An absent or nil singular message is skipped, including a selected oneof arm with a nil value; selection alone is covered by `oneof_input_rule`. Repeated elements are checked in order, including nil elements. Non-nil map values are checked in lexicographic key order; nil values are skipped like absent singular children. The child must have a generated `ValidateInput()` method. Messages with nested or custom rules also receive `ValidateInputLocal()` for their own field, map-key, and oneof rules. `ValidateInput()` runs local rules first, then the message's custom rule, then annotated children in field-number order. Delegation returns the child's typed error unchanged; its message identity and field path describe the child rather than an indexed path from the root. `Order` delegates through its annotated ledger or system branch; only explicitly annotated payloads and descendants are followed. Admission calls the root method after its UTF-8 guard. The relative order of independent validation errors is not a fixed client contract. Numscript-produced postings and FSM replay do not use input validation.
- **`common.custom_input_validator`** — names an admission-only message validator registered through `proto.RegisterInputValidator` by the package that owns it. The option must be a non-empty snake_case identifier and unique across messages; the generator emits a `<Message>InputValidator` constant, a manifest of required hooks in `internal/proto/input_validation_hooks.pb.go`, and a call to `proto.ValidateRegisteredInput` from `ValidateInput()`. Register the handler with that generated constant during package initialization to keep Go registration aligned with the schema. Admission verifies the generated manifest after its own registration and fails during initialization if any hook is missing. A missing hook in another binary returns `InputValidatorUnavailable` with internal classification. Duplicate, nil, and late registrations panic; the startup check or first custom-hook invocation seals the registry. A binary must import the package that owns a hook before invoking generated validation that needs it. Custom handlers return a classified `proto.ValidationError`; domain validators can implement this interface without a protobuf-to-domain import. `QueryFilter`, prepared queries and `LedgerApplyOrder` use domain-owned hooks; admission registers the create-ledger mirror hook, which depends on adapter code. `Order` uses a hook for metadata key and value shape; replicated metadata size ceilings remain outside generated input validation. The FSM's target and leaf checks are unchanged.
- **Read and write boundaries** — admission invokes generated checks for posting amount, address, asset and color, prepared-query and sink configuration, ledger-scoped order payload selection, mirror URLs and other annotated fields. The gRPC adapter checks annotated read requests. The FSM keeps its checks for Numscript output and historical committed orders. Mirrored transaction ID zero, audit sequence zero and global log sequence zero remain valid and unannotated.

For example, a field can report distinct errors for an empty value and an overlong one:

```proto
string name = 1 [
  (common.input_rules) = {
    non_zero: true
    error_message: "name is required"
    error_code: "NAME_REQUIRED"
  },
  (common.input_rules) = {
    max_bytes: 256
    error_message: "name is too long"
    error_code: "NAME_TOO_LONG"
  }
];
```

The earlier individual options remain declared for descriptor compatibility and
for the generator's legacy fixtures. New schema annotations use the structured
rules. Codes shared by multiple rules must share the same public message.
The root `internal/proto` package owns the
lightweight error kind so generated errors implement the existing domain
classification interface directly. Existing domain validation sentinels expose
their stable code for `errors.Is` compatibility. The HTTP event-sink handler
returns `INVALID_REQUEST` for malformed JSON and local name/type failures.
Nested NATS and ClickHouse URL-syntax failures reach admission and return
`VALIDATION`; successful creation does not prove connectivity. The drain RPCs
retain `InvalidArgument`. A zero-transferee `TransferLeadership` request previously
reached the unclassified gRPC fallback (`Unknown` with a sanitized message and
correlation ID); its generated error now returns `InvalidArgument` with reason
`VALIDATION` and the existing validation message. Generated validation still runs only
on new input, never during Raft apply or replay. Changing a public message or
code can affect existing clients and Go callers; review it as an API change.

### Prerequisites

```bash
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
go install github.com/planetscale/vtprotobuf/cmd/protoc-gen-go-vtproto@v0.6.1-0.20240319094008-0393e58bdf10
```

## Modifying Protocol Definitions

The service API has a compiled protocol revision independent of release versions.
Outside the RC.7 exception, assess the effect of every exposed wire or behavior
change on published clients.
Through RC.6, the revision is frozen: do not bump
`pkg/grpcprotocol.Version`. Preserve published gRPC service and method names,
request and response types, field numbers, wire types, field identity, and enum
numbers outside an RC.7 API break. The author of an RC.7 API change decides
whether to change the protocol revision. From RC.8 through the remaining
release candidates, keep the revision shipped with RC.7 and follow the
normal wire exception procedure. The current CI gate rejects revision
changes and unlisted wire breaks; adapt it if the chosen change requires that.
For other RC updates, behavior and configuration changes require documented
client impact and upgrade steps. Internal persisted/Raft-only changes require
an impact assessment of existing data and shared service types rather than an
automatic service revision bump. See the
[service protocol contract](../architecture/subsystems/api/protocol-compatibility.md)
for the gate, client obligations, and review criteria. Starting with
`v3.0.0-rc.1`, existing persisted data must remain readable or have a safe
migration, except for the one-time
[RC.7 compatibility break](../../ops/upgrades.md#one-time-compatibility-break-in-rc7).
That exception permits discarding RC.1–RC.6 internal persisted formats and
data and separately permits an API break.

CI enforces the current service wire freeze with
`PROTOCOL_BASE_SHA=<target-sha> just check-protocol-version`. Today it fails if
the revision changes or `buf breaking` finds a wire-incompatible change in a
type reachable from a gated service. Outside the RC.7 exception, a break at
any frozen revision must be a
[listed wire exception](../architecture/subsystems/api/protocol-compatibility.md#wire-exceptions)
behind a mandatory stopped upgrade. Run it locally before pushing a `.proto`
change; review behavior changes separately for client impact outside the RC.7
exception. For RC.7, record any revision change, the API breaks that ship,
and their effects on existing clients in the changelog. Adapt the gate in the
PR that introduces the change if needed.

1. Edit the `.proto` file in `misc/proto/`.
2. Preserve published service and method names, request and response types,
   field numbers, wire types, field identity, and enum numbers outside an
   RC.7 API break. Internal-only fields may change when supported persisted
   data remains readable or has a safe migration. RC.7 may instead drop
   RC.1–RC.6 internal persisted fields under the explicit destructive cutover.
   The release upgrade contract
   otherwise remains in force. The RC.3 to RC.4 payload cutover requires a full
   stop with the corresponding
   [operator support](../../ops/upgrades.md#proposal-payload-cutover).
   Reserve removed numbers and names when they must not be reused; a
   reservation does not replace migration.
3. **Audit the hand-rolled wire sites** before changing a field's encoding or
   adding a new field — see below.
4. Run `just generate-proto` **immediately**
5. Update Go code that uses the generated types
6. Rebuild: `go build ./...`

### Wire changes: audit the hand-rolled wire sites first

Most code goes through the generated marshallers and follows a permitted
internal-only renumbering automatically. A few hot paths bypass them and
encode or decode protobuf by hand, and those break **silently**: the compiler
sees nothing, and a wrong field number is not a decode error. Grep **both**
directions before changing an internal-only field number or wire type:

```bash
# write side
grep -rn "protowireutil\|AppendTag\|AppendFixed64" --include="*.go" internal/
# read side — easy to miss, a write-side grep will not surface it
grep -rn "protowire.Consume" --include="*.go" internal/
```

The two known sites behave differently, and only one of them is self-healing:

| Site | Direction | Field numbers | Renumbering impact |
|------|-----------|---------------|--------------------|
| `internal/infra/plan/predicted_index.go` | write | read from the descriptor at init | Number self-heals. The **wire type** does not — it is baked into the `AppendFixed64` call, so changing the field's type silently corrupts the encoding. Pinned by `predicted_index_test.go`, which compares the append against canonical marshalling. |
| `internal/application/indexbuilder/protowire_postings.go` | read | **hardcoded literals** (`case num == 1`, …) | Breaks silently. The parser skips the unrecognised field via `ConsumeFieldValue` and yields empty postings — no error, no failing build. |

`protowire_postings.go` decodes `Log`, `LogPayload`, `ApplyLedgerLog`, `LedgerLog`,
`CreatedTransaction`, `RevertedTransaction`, `Transaction`, `TouchedVolume` and `Posting`. If you
change an internal-only field number in those messages, update the corresponding
`case num == N` arm in the same commit and prove the upgrade contract.

## Convention checks

`just lint-proto` (`go -C scripts run ./lintproto`) runs `buf lint` on `misc/proto/`
with the check plugin in `tools/buf-plugin-ledger`. It is part of
`just pre-commit`, so the required `Dirty` CI job runs it.
Plugin build failures include the captured compiler or module-download
diagnostics; lint violations stream their diagnostics directly from buf.

| Rule | Requirement |
|---|---|
| `LEDGER_NO_RESERVED` | New messages and enums declare no `reserved` numbers or names |
| `LEDGER_FIELD_NUMBERS_SEQUENTIAL` | New message field numbers are exactly `1..N`, oneof members included; map entries are exempt |
| `LEDGER_ENUM_NUMBERS_SEQUENTIAL` | New enum value numbers are exactly `0..N-1`, without aliases |

These are initial-layout conventions, not compatibility checks. Existing types
are identified by their fully qualified names in
`tools/buf-plugin-ledger/existing-types.txt`, captured from the descriptors at
`ce910700e0b696a40067d00a3c76147b72fafd06` (the target branch when this
lint was introduced). All three rules exempt those types, including legitimate
gaps and reservations. New nested types are checked even inside an existing
message. Do not add names to the baseline to silence findings. Types introduced
after this baseline remain subject to these conventions; a later compatible
removal requiring gaps or reservations needs an explicit, reviewed baseline
update with release evidence before lint can accept it. Never renumber a
published type to satisfy lint.

The service wire freeze remains enforced independently by
`just check-protocol-version`; lint does not prove persisted-format or rolling
upgrade compatibility. Those still require the review and tests described above.
`just test-buf-plugin` runs the separate module's tests with the race detector,
including existing-type exemptions and new nested types.

Imported files such as `google/protobuf/descriptor.proto` are not checked. To
add a rule, add a `check.RuleSpec` to the plugin with a fixture-based test, list
its ID under `lint.use` in `misc/proto/buf.yaml`, and confirm `just lint-proto`
passes on the current tree.

## vtprotobuf (Fast Serialization)

The project uses [vtprotobuf](https://github.com/planetscale/vtprotobuf) to generate reflection-free protobuf methods (~2-3x faster, fewer allocations).

**Generated methods**: `MarshalVT()`, `UnmarshalVT()`, `SizeVT()`, `CloneVT()`, `EqualVT()`, `ResetVT()`, `ReturnToVTPool()`

The `pool` feature is also enabled (generation command uses `features=marshal+unmarshal+size+clone+equal+pool`), which generates `ResetVT()` for zeroing a message in place and `ReturnToVTPool()` for returning it to a `sync.Pool`, reducing GC pressure on hot paths.

**How it works**:
- `*_vtproto.pb.go` files are generated alongside standard `*.pb.go` files
- Wire format is identical to standard protobuf (no compatibility impact)
- Server-side gRPC codec registered in `internal/adapter/grpc/server.go` via `init()`
- Client (`cmd/ledgerctl/`) uses standard protobuf (no codec import needed)

**Hot-path usage** (direct VT method calls):

| File | Usage |
|------|-------|
| `internal/application/admission/admission.go` | Proposal marshal (`vtmarshal.MarshalCopy`) |
| `internal/infra/state/machine.go` | Proposal unmarshal, snapshot marshal/unmarshal |
| `internal/infra/attributes/attributes.go` | Attribute value marshal/unmarshal |
| `internal/storage/dal/batch.go` | Batch size estimation (`SizeVT`) |
| `internal/storage/dal/store.go` | Value unmarshal (`UnmarshalVT`) |
| `internal/domain/processing/processor.go` | Order hash (`CloneVT`) |
| `internal/infra/state/write_set_counters.go`, `internal/infra/state/registry_derived.go` | Clone functions (`CloneVT` references) |

## Uint256 Wire Format

All monetary amounts use the `Uint256` protobuf message - a fixed-size 4 x `fixed64` representation mapping directly to `holiman/uint256.Int`'s `[4]uint64` layout.

**Why not BigInt (bytes)?**
- Zero allocation: converting between proto and `uint256.Int` is just 4 `uint64` assignments
- All amounts are non-negative: the sign byte in BigInt was wasted
- 2^256 range (1.16 x 10^77) covers any real-world monetary quantity

**Key file**: `internal/proto/commonpb/uint256.go` (`IntoUint256()`, `SetFromUint256()`, `ToBigInt()`, `IsZero()`, `Dec()`)

See [architecture/uint256-wire-format.md](../architecture/primitives/uint256-wire-format.md) for the full design rationale.

## API volume integer formats

`Volumes` and `VolumesWithBalance` use `BigUint` for cumulative input/output
totals and `SignedBigInt` for balances. These response and audited-projection
types are deliberately arbitrary precision: an individual persisted color
bucket is bounded by `Uint256`, but `collapseColors` may sum multiple buckets
past 256 bits. `AggregatedVolume` uses `BigUint` for the same reason: it sums
buckets across accounts, colors, prefixes and precisions. `BigUint.magnitude` is the minimal unsigned big-endian magnitude
(empty for zero, never prefixed with a zero octet). `SignedBigInt` adds a sign;
its zero has no magnitude and can never be negative. Public HTTP JSON uses
exact decimal number tokens by default, matching v2. Clients can opt in to
canonical decimal strings with `Formance-Bigint-As-String: true` (also accepting
case-insensitive `yes`, `y` and `1`, without whitespace trimming). This applies
to posting amounts, cumulative volumes and signed balances, including nested
responses. JavaScript and other IEEE-754 consumers should enable the header to
retain exact large values. Legacy JSON codecs outside HTTP continue to render
volumes and balances as strings; protobuf representations remain unchanged.

## Mirror-Related Proto Types

Mirror mode introduces several protobuf types across multiple files:

**`common.proto`:**
- `LedgerMode` enum — `LEDGER_MODE_NORMAL`, `LEDGER_MODE_MIRROR`
- `MirrorSourceConfig` — oneof with `HttpMirrorSourceConfig` and `PostgresMirrorSourceConfig`
- `LedgerInfo.mode` and `LedgerInfo.mirror_source` fields

**`raft_cmd.proto`:**
- `MirrorIngestOrder` — Raft command to ingest a translated v2 log entry
- `MirrorLogEntry` — Wrapper for a single v2 log entry, including its source date (oneof: `CreatedTransaction`, `SavedMetadata`, `DeletedMetadata`, `RevertedTransaction`, `FillGap`)
- `PromoteLedgerOrder` — Raft command to promote a mirror ledger to normal mode
- `MirrorSyncUpdate` — Streaming update from the mirror worker (progress reporting)

**`bucket.proto`:**
- `CreateLedgerRequest.mode` and `CreateLedgerRequest.mirror_source` fields
- `PromoteLedgerRequest` — gRPC request to promote a mirror ledger

## Adding New Command Models

1. Add the message definition to `misc/proto/raft_cmd.proto`
2. Run `just generate-proto`
3. Use the generic `NewCommand` function in `internal/pkg/commands/command.go`, which accepts variadic `*raftcmdpb.Order` args, to build proposals containing the new order type
4. Command data is unmarshaled via vtprotobuf's generated `UnmarshalVT` on the `Proposal` type, then dispatched through the `Order.Type` oneof in the FSM
5. Add a handler method in `internal/infra/state/machine.go`
6. Rebuild and test: `go build ./... && go test ./...`

### Technical Update Fields (Non-Order Pattern)

Not all FSM operations are modeled as orders. Internal operations that do not produce user-visible log entries are wrapped in `TechnicalUpdate` entries under `Proposal.batch.technical_updates` on the Raft wire. The FSM also reads the historical `Proposal.technical_updates` field for replay. The new wire format requires a full-stop upgrade; see [proposal payloads](../architecture/subsystems/consensus/proposal-payloads.md). Each update has its own coverage bitset and one payload selected by the `TechnicalUpdate.kind` oneof. This avoids polluting the `Order`/`LedgerApplyOrder` oneofs while preserving the same preload-coverage isolation.

Examples of this pattern:
- `MirrorSyncUpdate`
- `EventsSinkUpdate`
- `BackupOrder`
- `common.ClusterConfig`

These updates are processed by the FSM alongside orders but do not produce ledger `Log` entries and do not carry client idempotency keys.

## Read-only protobuf views

`AsReader()` returns a borrowed view, protecting cached configuration and accepted
business payloads from mutation through read access. Singular messages and
message collections expose reader interfaces; scalar slices and bytes are
copied defensively. `Mutate()` returns an owned deep clone through `CloneVT()`.
A borrowed view is live, not a snapshot or synchronization boundary: an owner
that retains the raw message must not mutate it while readers use it.

Oneof readers expose typed arm getters, never protoc's mutable group wrapper.
For example, `ProposalReader.GetBatch()` returns `ExecutionBatchReader`, and
`GetSetClusterPolicy()` returns `SetClusterPolicyProposalReader`. Nested getters
retain the same reader and defensive-copy rules. Use `WhichPayload()` to
compare with `Proposal_PayloadReaderCase_Batch`,
`Proposal_PayloadReaderCase_SetClusterPolicy`, or
`Proposal_PayloadReaderCase_Unset`. Each generated `<Message>_<Group>ReaderCase`
uses the arm's protobuf field number; zero means unset. Selection is independent
of the payload value: false, zero, empty, selected nil messages and typed-nil
wrappers retain their selected case. Arm getters safely return nil or protoc's
scalar default for an absent, inactive or typed-nil arm. A nil message's
`AsReader()` returns a nil interface. Name collisions between generated case
declarations and schema/reader declarations fail generation explicitly.

The discriminator and message/scalar arm getters add constant-time type checks
and pointer conversions without heap allocation. Existing defensive-copy
exceptions still cost proportionally to the copied bytes or slice length;
`Mutate()` intentionally copies the reachable graph. Collection-reader slice
interface boxing can still allocate when the compiler cannot inline traversal;
zero allocation is not a blanket guarantee for arbitrary collection chains.
With the pinned Go 1.27.3 toolchain on darwin/arm64, the existing transaction
`BenchmarkReader_GetChain` uses 24 B/one allocation both before and after this
change. The new policy-arm benchmark uses zero allocations; full Proposal batch
traversal across orders and postings uses 48 B/two allocations. The optimized
traversal allocation assertion remains zero. Imported message arms
require the corresponding generated reader API in their Go package, just like
ordinary message fields.

This changes the internal Go reader API only. Raw protobuf dispatch, descriptors,
serialization, persisted state, the service protocol revision and the proposal
payload upgrade boundary are unaffected. Update reader consumers from mutable
group switches to the generated discriminator and typed getters, then regenerate
with `just generate-proto`; never edit generated facades manually.

Regression coverage lives in `tools/protoc-gen-reader/main_test.go` (descriptor
generation and executable cross-package fixtures), the protobuf packages'
`reader_oneof_test.go` files (actual Order/Proposal variants, clone isolation and
allocation assertions), and account-type reader validation tests. The existing
reader immutability and allocation tests remain applicable.
