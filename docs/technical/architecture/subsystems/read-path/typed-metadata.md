# Typed Metadata

## Contract

`MetadataValue` is a self-describing protobuf `oneof`. Account, transaction,
and ledger metadata can carry strings, signed or unsigned integers, booleans,
datetimes, or `NullValue`. The value persisted in the primary store is the
client-written business value. Changing a metadata field declaration never
rewrites that primary value, and API entity reads return it verbatim.

A per-ledger `MetadataSchema` declares a type for individual keys. A declaration
is an **index and query contract**, not a storage-conversion contract:

- metadata index rows are encoded under the type bound to their local index
  version;
- query conditions are checked against the type bound to the version being
  served;
- schema changes do not scan entity values in the FSM, and any attached index
  is re-encoded by each replica's indexbuilder;
- no field-level conversion state exists.

Account and transaction metadata indexes are supported. Ledger metadata can be
declared and is returned by the schema API, but `indexes.MetadataID` currently
does not expose a ledger-metadata index target.

## Types and representation

| Declared type | `MetadataValue` representation | Index encoding |
|---|---|---|
| `string` | `string_value` | string tag + terminated bytes |
| `int8`, `int16`, `int32`, `int64` | `int_value` (`int64`) | order-preserving signed integer |
| `uint8`, `uint16`, `uint32`, `uint64` | `uint_value` (`uint64`) | big-endian unsigned integer |
| `bool` | `bool_value` | boolean tag + byte |
| `datetime` | `datetime_value` (`int64` microseconds since Unix epoch) | signed integer encoding |
| conversion failure | `null_value` with the original string form | null tag + original bytes |

Sub-width integer declarations use the 64-bit protobuf branch and enforce the
declared range during index coercion. Datetime accepts RFC3339/RFC3339Nano
strings, supports pre-1970 values, truncates sub-microsecond precision through
`UnixMicro`, and renders as UTC RFC3339Nano. Float, byte-array, object, and array
metadata values are intentionally unsupported.

`commonpb.ConvertMetadataValue` implements the deterministic conversion matrix:

- strings parse into the requested numeric, boolean, or datetime type;
- signed and unsigned integers convert across numeric domains when in range;
- integers convert to booleans using zero/non-zero semantics;
- datetimes convert to strings or in-range integer values, but not booleans;
- booleans convert to strings and `0`/`1` integers, but not datetimes;
- `NullValue` retries conversion from its preserved `original` string;
- an impossible or out-of-range conversion returns another `NullValue` rather
  than failing the indexer.

This conversion is used to derive index keys. It does not mutate the source
metadata or change entity-read responses.

## Initial ledger metadata

`CreateLedgerRequest.metadata` seeds the ledger metadata keyspace atomically
with ledger creation, in both normal and mirror modes. HTTP accepts scalar
values and explicit protobuf JSON oneof objects. A plain JSON `null` or an
absent key is omitted; an explicit `nullValue` is stored as a present value.
Initial values are not coerced to the initial schema declarations. Creation
permission includes initial metadata; later saves retain their separate
metadata-write scope. See [atomic creation](../api/atomic-ledger-creation.md)
and [explicit metadata values](../api/http-api.md#explicit-metadata-values).

## Schema lifecycle

`CreateLedgerRequest.initial_schema` installs declarations when the ledger is
created. Later changes use one-key operations:

- `SetMetadataFieldType` adds or replaces a declaration. The FSM updates
  `LedgerInfo.metadata_schema`, bumps an attached index's
  `forward_encoding_version`, and emits `SetMetadataFieldTypeLog`.
- `RemoveMetadataFieldType` removes a declaration, drops an attached index from
  the registry, and emits `RemovedMetadataFieldTypeLog` with the dropped index
  identity when applicable.

Both operations leave existing account, transaction, and ledger metadata values
untouched. Removing a declaration does not convert values to strings.

The apply path remains deterministic: it clones the ledger configuration,
updates cached primary projections and emits audit evidence, without scanning
stored entity values or starting a leader-side converter. Its cloning and
serialization work grows with the ledger configuration's size, not the number
of stored metadata rows. `Proposal` has no metadata-conversion batch or
completion payloads.

## Index versioning and schema rewrite

The indexbuilder consumes the schema log independently on every replica. The
cluster-wide registry version records that a rewrite is required; the read
store's `IndexVersionState` determines the local keyspace served by queries.

For an already served metadata index, a retype performs this lifecycle:

1. allocate a single-use pending version above the local high-water mark and
   bind it to the new declared type;
2. keep queries on `CurrentVersion` and its old `CurrentType`;
3. scan current reverse-map entries, fetch each raw value from the canonical
   primary store, coerce it to `PendingType`, and write the pending forward,
   existence, and reverse-map rows;
4. dual-write live metadata changes into current and pending versions, using
   each version's own type binding;
5. after the scan and log-alignment gate complete, atomically promote pending
   to current, retaining the old version, then flush the read store before the
   promotion is served and retire the old version once no read needs it (see
   below).

The read store has no WAL: a hard kill rewinds it to its last Pebble flush.
Transitions the fold performs inline (a born-empty index's initial version,
a drop's tombstone) survive that rewind semantically, because the rewound
fold re-walks their logs before alignment lets a query through. A promotion
does not: the backfill or rewrite that completes it runs beside the fold, so
after a rewind the fold catches up while the promotion is still being redone,
and the node serves the superseded binding at states where it had already
served the promoted one. Every promotion is therefore flushed to stable
storage before it becomes servable — the builder marks the promoted version
in flight before committing, and `Store.FlushPromotions` clears the mark once
Pebble's flush has completed. While the mark is up, `PinnedVersionResolver`
(and `InspectIndex` through it) serves the version the switch replaced: the
switch retains it in the state — its version, binding, activation, and the
fold cursor at the switch as the last log its keyspace received — and leaves
its keyspace on disk, so a read the promoted version cannot serve yet, or is
pinned below its activation, gets the replaced version under its own binding,
exactly as during the rewrite. An initial build has no replaced version and
reads as `INDEX_BUILDING` while in flight, as it did throughout its backfill.
The mark is read live while the state comes from the read's snapshot, so a
flush completing during a read changes what the resolver returns; a query
compilation therefore resolves each index once and validates, merges and
compiles every condition on it against that one version.
The replaced version is retired — `Previous*` zeroed and its keyspace
range-deleted in one batch — once the promotion is flushed and no live read
lease sits between the two versions' activations, the only positions it can
still be served at; a second switch on the same index waits for that
retirement. A mark is withdrawn only when its
batch does not commit; a flush that fails after the commit keeps the mark, the
replaced version keeps serving, and the builder retries the flush on every
tick until it succeeds. Ordinary fold commits carry no mark and trigger no
flush. Marks are in-memory only: a reopened store holds exactly what was
flushed, so nothing is in flight after a restart, and a version still retained
at boot is retired on the first loop wake.

If a retype arrives during a creation backfill, the builder abandons the
partially populated pending version, allocates a fresh `HighWater+1` version,
and resets the persisted `BackfillKey` cursor to replay from the beginning.
Reusing the partial keyspace would mix encodings at identical event sequences.
The new pending state and the cursor deletion are written into the fold batch
that ingested the schema log, so a single commit makes both durable together;
a failure to stage either one aborts that batch instead of committing half the
reset. After restart, `CurrentVersion == 0` keeps this state owned exclusively
by the historical-log backfill; only a state with non-zero current and pending
versions is resumed as a reverse-map schema rewrite. Nothing else would fill
the prefix below a surviving cursor, which is why the reset cannot be a
separate direct write.

`IndexVersionState.RewriteProgress` remains an encoded opaque tail but is not
currently mutated by the indexbuilder. Both initial-backfill and schema-rewrite
cursors live under `BackfillKey`.

See [indexer.md](../indexer/indexer.md) for the full rewrite, dual-write,
known-absent insert, switch, and recovery mechanics.

## Write and read semantics

### Entity writes and reads

The schema does not coerce metadata at admission or FSM apply. gRPC values keep
their selected `MetadataValue` branch. HTTP infers a branch from supported JSON
scalars and also accepts explicit protobuf JSON oneof objects for string,
signed and unsigned integer, datetime, boolean, and typed null values. An empty
object `{}` stores a present value with no branch. A plain JSON `null` or an
absent key is omitted from a metadata write; deletion uses the dedicated DELETE
operation. Fractional numbers, arrays, and malformed or unknown typed objects
are rejected. See [explicit metadata values](../api/http-api.md#explicit-metadata-values).

Account, transaction, and ledger reads return the primary values verbatim. A
field declared `int64` can therefore still be returned as `string_value` if the
client stored a string. A client can store `NullValue` explicitly on an entity;
derived index inspection can also report it when coercion fails, without
writing that derived value back into the entity.

Numscript remains string-oriented. Its metadata operations write strings and
read string representations at the language boundary; declarations still do
not rewrite the stored values.

### Query compilation

Account and transaction metadata filters require both a declared schema field
and a registered, locally ready index. Ledger-list filters instead compare raw
stored types from one main-store snapshot without a declaration or index; see
[ledger list filters](query-filter.md#8-ledger-list-filters). The compiler resolves the local `CurrentVersion` and validates the
condition against that version's bound type, not blindly against the newest
schema declaration. During a rewrite, old-type queries therefore continue to
scan the complete old keyspace. The new type becomes visible atomically with
the version switch.

Signed conditions are accepted for signed and datetime fields. A non-negative
signed condition can be coerced to the unsigned condition form for an unsigned
field. String and boolean conditions require matching bound types. Existence
conditions are valid for every declared type.

### Index inspection

`InspectIndex` first fixes the main-store snapshot and waits for a read-store
certificate covering its Raft horizon. It resolves `CurrentVersion` through a
pin-aware resolver, which serves the retained previous version — or rejects — when the current one is zero, not yet activated at the pin, or still in flight, and scans that
version from the aligned index snapshot while ignoring membership events after
the main snapshot's native sequence. Distinct values, facets, and summary
statistics therefore describe the same historical state and one consistent
encoding. The HTTP adapter uses the declared type as a rendering hint so signed
datetime index values are shown as RFC3339 strings.

### Progress and barriers

Indexed reads automatically wait for the projection's Raft certificate at the
fixed main-snapshot horizon. That certificate does not wait for a schema rewrite
to switch versions. `PendingVersion != 0` is the local rewrite signal exposed
through index status; there is no field-level conversion status or
schema-rewrite barrier.

## API surface

| Layer | Operation | Current response/behavior |
|---|---|---|
| gRPC | `GetMetadataSchemaStatus` | Maps account, transaction, and ledger keys to `declared_type` only. The historical method name remains, but no status field exists. |
| gRPC | `BucketService.Apply` with `SetMetadataFieldTypeRequest` / `RemoveMetadataFieldTypeRequest` | Change one declaration without rewriting primary values. |
| HTTP | `GET /v3/{ledgerName}/metadata-schema` | Returns camelCase `declaredType` entries. |
| HTTP | `PUT` / `DELETE /v3/{ledgerName}/metadata-schema/{targetType}/{key}` | Set or remove one declaration. |
| CLI | `ledgerctl ledgers get-schema` | Displays key and declared type columns only. |
| CLI | `ledgerctl ledgers set-metadata-type` / `remove-metadata-type` | Manage declarations. |

## Key files

| File | Responsibility |
|---|---|
| `misc/proto/common.proto` | Typed values, declared types, and schema maps. |
| `misc/proto/bucket.proto` | Schema RPC requests and declared-type response. |
| `misc/proto/raft_cmd.proto` | Set/remove schema orders. |
| `internal/domain/processing/processor_metadata_schema.go` | Schema and index-registry updates without an entity-value scan. |
| `internal/proto/commonpb/metadata_convert.go` | Deterministic index coercion matrix. |
| `internal/application/indexbuilder/schema_resolver.go` | Resolves raw values and coercion for a bound version. |
| `internal/application/indexbuilder/backfill.go` | Pending-version schema rewrite and atomic switch. |
| `internal/query/compile.go` | Bound-type condition validation and encoding. |
| `internal/application/ctrl/controller_default.go` | Declared-type response and inspect readiness gate. |
