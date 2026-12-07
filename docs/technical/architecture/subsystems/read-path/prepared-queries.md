# Prepared Queries

## Overview

Prepared queries are **named, parameterizable query templates** registered cluster-wide per ledger. A client creates a prepared query once, optionally with a filter expression, then references it by name at execution time. A query without a filter matches every entity in its target. The server compiles non-nil filters against the current ledger schema, runs the query against the read store, and streams the result back.

The motivation is twofold:

1. **Pre-validation**: the filter expression is parsed and checked at creation time, against the ledger's declared metadata schema. Invalid queries are rejected before any client ever tries to execute them.
2. **Stable accelerators**: a named query is a fixed shape, which lets the indexer build and maintain accelerators (e.g. the bloom filter integration landed by EN-1321) that wouldn't be possible for ad-hoc queries.

The fuller design rationale lives in [`drafts/prepared-queries.md`](../../../../drafts/prepared-queries.md). This page documents the current implementation.

## Lifecycle

Three Raft orders mutate the prepared-query registry, each producing a corresponding audit log:

| Order | Log payload | FSM processor |
|-------|-------------|----------------|
| `CreatePreparedQueryOrder` | `CreatedPreparedQueryLog` | `processCreatePreparedQuery` |
| `UpdatePreparedQueryOrder` | `UpdatedPreparedQueryLog` (carries before + after filter) | `processUpdatePreparedQuery` |
| `DeletePreparedQueryOrder` | `DeletedPreparedQueryLog` | `processDeletePreparedQuery` |

All three are submitted as `ledger.Request` variants through
`BucketService.Apply` — EN-1954 removed the dedicated `CreatePreparedQuery`,
`UpdatePreparedQuery` and `DeletePreparedQuery` RPCs, so a mixed batch of
prepared-query mutations is atomic, idempotent under one batch key, and signable
as a whole. `ListPreparedQueries` and `ExecutePreparedQuery` are reads and stay
dedicated RPCs. The HTTP routes are unchanged: they already delegated to the same
Apply backend.

Source: `internal/domain/processing/processor_prepared_query.go`.

Storage is per-ledger under the attributes zone, keyed by `PreparedQueryKey{LedgerName, Name}` (`internal/domain/keys.go:384`). The canonical key layout is the standard 64-byte padded ledger name followed by the query name string.

There is no explicit version field. An update can replace the target and filter
atomically. Its audit log records the previous and new filter and, for an
explicit-target update, both targets. Older orders without a target retain the
stored target and their historical audit encoding. Clients see only the current
definition via `ListPreparedQueries`; the audit chain is the historical source.

## Filter expressions

Prepared queries carry a `QueryFilter` proto built from a textual filter language. The parser lives in `internal/pkg/filterexpr/parser.go`:

```
Filter   := OrExpr
OrExpr   := AndExpr ('or' AndExpr)*
AndExpr  := UnaryExpr ('and' UnaryExpr)*
UnaryExpr:= 'not' UnaryExpr | Primary
Primary  := '(' Filter ')' | Condition
Condition: metadata[key] == value
         | metadata[key] in (v1, v2, ...)
         | metadata[key] between (lo, hi)
         | address == "foo:*"
         | source == ...
         | destination == ...
         | exists metadata[key]
         | exists transaction <reference>
```

The structural operators `and`, `or`, `not`, `in`, and `between` cannot be bare values. Field/noun words (`metadata`, `address`, `source`, `destination`, `ledger`, `exists`) and boolean literals (`true`, `false`) can be bare values in the positions the grammar permits. Every keyword can be a parameter name after `$`. A bare identifier is plain-alphanumeric (`[a-zA-Z_][a-zA-Z0-9_]*`); any key or value containing a special character (`-`, `:`, `.`, `/`, spaces, …) must be quoted (e.g. `metadata["x-request-id"] == "user:42"`). The one structured exception is the asset reference in `has asset BASE/PRECISION` (e.g. `USD/2`), whose `/` is part of the grammar. Nesting depth is capped at 200 tokens to keep parsing bounded.

The parser produces a `*commonpb.QueryFilter` — a typed proto that the FSM stores verbatim. The compiler (`internal/query/compile.go:90`) turns that proto into an iterator tree at execution time, gated through `requireIndexReady` so an index in mid-rewrite returns `ErrIndexBuilding` rather than producing partial results.

## Validation

Two layers, following the project-wide pattern (see [admission / validation.md](../admission/validation.md)):

**Admission (structural)** — protobuf `common.input_rules` on `PreparedQuery.name`, `UpdatePreparedQueryOrder.name`, and `DeletePreparedQueryOrder.name` generate checks for a non-empty name, printable ASCII, and a 256-byte maximum. `Order.ValidateInputWith` reaches those fields and invokes registered hooks on prepared-query messages to check filters against their executable targets. A malformed filter is rejected before the order reaches Raft.

**FSM safeguard** — `domain.ValidatePreparedQueryName` remains in the Create, Update, and Delete handlers for committed or replayed orders. Changing that helper alone does not change admission validation; update the protobuf rules and regenerate validators when changing the input contract.

**FSM (behavioural)** — `processCreatePreparedQuery` (`processor_prepared_query.go:28-59`):

- Ledger must exist (rejects `ErrLedgerNotFound` otherwise).
- Name must not already be in use (rejects on duplicate — there is no implicit upsert; clients must explicitly `Update`).
- A non-nil filter must pass `domain.ValidateFilterForTarget`: every condition is valid on the query's target, the tree is at most `MaxFilterDepth=100` deep, and every leaf passes `domain.ValidateFilterLeaf`. That leaf check rejects a missing value or field reference, a builtin field the condition does not serve, and a `has asset` precision above 255 (`domain.MaxHasAssetPrecision`). The compiler applies the same leaf check at every node it dispatches, so a stored filter never fails to compile on its own shape. Nil is the match-all definition; an empty filter object or empty textual expression is invalid.
- The filter is not compiled at write time. Errors that depend on the ledger's declared-metadata schema, index state, or runtime parameters surface at execution.

HTTP creation treats an omitted `filter` and explicit JSON `null` as match-all.
HTTP update requires both `target` and `filter`. Omitting `filter` is rejected;
use explicit JSON `null` to remove the stored filter. Apply/gRPC represents that
removal with a nil protobuf filter because protobuf has no separate JSON-null
value for this field.

A validation error at FSM time is hash-bound as an `AuditFailure`, so a checker run can re-derive the rejection from the audit chain.

## Execution

`ExecutePreparedQueryRequest` carries the ledger name, the query name, an execution mode (`LIST` or `AGGREGATE_VOLUMES`), any runtime parameters, and the `LIST` paging inputs (`page_size`, `cursor`, `reverse`). The executor:

1. Rejects `reverse` outside `LIST` with InvalidArgument before any read: an aggregate has no order to invert.
2. Opens the fixed main-store snapshot, then reads both the ledger schema and prepared query from that snapshot. This prevents a concurrent query/schema update or deletion from being combined with entities from a newer state. Because the stored definition determines whether an index will be used, the executor briefly reserves the event-history floor before opening the snapshot and releases it immediately when the loaded shape needs no index alignment.
3. Verifies the requested mode is compatible with the query's `target` (e.g. `AGGREGATE_VOLUMES` only makes sense for accounts).
4. For `AGGREGATE_VOLUMES` with an **exactly nil filter**, releases the
   event-history reservation and calls `AggregateAllVolumes` through the same
   main-store handle. This shares the direct unfiltered aggregation's single
   ledger-wide volume scan. It opens no read-index snapshot and skips filter
   compilation and account enumeration. Metadata-only accounts contribute no
   volume rows. Totals are exact and may exceed 2^256.
5. Otherwise, opens the read-index snapshot and waits for alignment only when
   `AlignmentOwed` is true: the filter tree contains a read-index leaf or the
   target is LOGS. It then calls `Compile(pq.GetFilter(), compileOptions)` with
   the shared named [compilation inputs](query-pipeline.md#named-compilation-inputs)
   and executes the iterator. `LIST` streams matching entities through the
   standard cursor pipeline; `AGGREGATE_VOLUMES` scans volumes per candidate
   account through `AggregateVolumes`. Empty or parameterized non-nil filters
   do not qualify for the shortcut.
   A `LIST` with `reverse` compiles through `CompileReverse` instead, which
   also covers a nil filter with the per-target reverse universe, and pages
   with `PaginateReverse`. An aligned read trims either direction to the
   main-store horizon (`readstore.Filter`).

**List page size.** The shared `internal/query` pagination policy defaults zero
to 100 and clamps values above 1000 to 1000. HTTP and service gRPC normalize
`LIST` inputs before passing them downstream, and the executor enforces the same
policy before collecting IDs, enriching entities or materializing the response.
`PreparedQueryCursor.page_size` reports this effective size in both directions.
An HTTP `pageSize` query parameter overrides the body when supplied, including
an empty or zero value (which selects 100). Negative, fractional or overflowing uint32
inputs are invalid rather than narrowed. `AGGREGATE_VOLUMES` ignores page size
and still aggregates all matching accounts.

**List order and cursor.** `LIST` returns entities in ascending entity order
(account address, transaction id, log id) and in descending order with
`reverse`. `cursor` is a page token (`pkg/pagecursor`) whose key is the
decimal id for TRANSACTIONS and LOGS targets and the address for ACCOUNTS. The
response's `PreparedQueryCursor` carries the `next` and `previous` tokens, and
`has_more` is set iff `next` is. A back token is read in the opposite order from
the same exclusive key and returned in the requested order (see
[Pagination](query-pipeline.md#pagination)). A token is relative to the
requested order, so each page of a descending walk must repeat `reverse`.

The standard controller read route establishes a `ReadIndexAndWait` horizon
before execution. `stale` skips that quorum barrier but retains a fixed local
horizon; checkpoint reads use their frozen horizon. The fast path keeps this
main-store snapshot contract and does not depend on read-index progress.
Both aggregation paths sum per-asset volumes **at request time**, without a
materialised aggregate table.

Source: `internal/query/executor.go`.

## Acceleration via the bloom layer

Commit `c1f79db80` (EN-1321) wired prepared-query keys into the standard bloom-filter infrastructure (see [attributes / bloom.md](../attributes/bloom.md)). A `MayContain` lookup on the prepared-query bloom now short-circuits the "query doesn't exist" path at preload time, putting prepared queries on the same footing as every other attribute kind.

Commit `7662d2bae` (`optimized-prepared-queries`) added monotonic-skip and probe-based optimisations to the `AndIterator` used by the filter compiler, which the prepared-query execution path benefits from directly. EN-1597 later reshaped the seek semantics — `AndIterator.SeekGE` now force-seeks every child, and the ahead-child skip lives in the converge loop with `seekFloor`/`seekCeil` covering re-seeks of exhausted children; see [iterator-seek-contract.md](iterator-seek-contract.md) for the current behavior.

These accelerators are correctness-neutral: turning them off (e.g. by a saturated bloom) only slows execution.

## Scope and naming

**Per-ledger uniqueness.** Two ledgers can each have a prepared query named `top-customers`; the key is `(LedgerName, Name)`. There is no global namespace.

**No cross-ledger queries.** A prepared query targets one ledger by construction. Cross-ledger reads are a separate read-path concern handled at the controller level (see [`project_cross_ledger_queries`](../../../../../AGENTS.md)).

**`ListPreparedQueries` is unpaged.** It takes only the ledger and returns every prepared query of that ledger in one response; it carries no cursor. Listing is a single-ledger scan.

## Canonical `QueryFilter` JSON shape (REST) — v2-aligned query DSL

`QueryFilter` is a protobuf oneof; naively routing it through `protojson` leaks the
proto-internal oneof/wrapper names onto the public REST surface (`and.filters[]`,
`not.filter`, `field.field.metadata`, `stringCond`, `hardcodedExact`, and the
`QUERY_TARGET_*` enum prefix). To keep the REST wire aligned with the rest of the
Formance platform, `QueryFilter` carries a **hand-written JSON codec**
(`internal/proto/commonpb/query_filter.go`) that mirrors the shared Formance query
DSL (`go-libs/pkg/query`, as used by ledger v2). `PreparedQuery.MarshalJSON`
(`internal/proto/commonpb/common.pb.json.go`) uses it plus a string target enum;
the HTTP decoder (`internal/adapter/http/prepared_query_filter.go`) decodes through
the same codec.

The canonical shape (each node has **exactly one** top-level `$`-operator key):

- **Combinators**: `{"$and": [QueryFilter, ...]}`, `{"$or": [QueryFilter, ...]}`
  (both non-empty arrays), `{"$not": QueryFilter}`.
- **Leaf conditions** — single-key operator over a one-field body:
  - `{"$match": {"<field>": <value>}}` — equality; for `address`/`source`/`destination`
    a trailing `:` means prefix, otherwise exact.
  - `{"$gt"|"$gte"|"$lt"|"$lte": {"<field>": <value>}}` — range bound; a closed range
    is an `$and` of a lower + an upper bound on the same field (the decoder folds it
    back into one range condition).
  - `{"$exists": {"metadata": "<key>"}}` — metadata key present.
  - `{"$exists": {"asset": "<assetRef>"}}` — account has held the asset (`BASE` or
    `BASE/PRECISION`, e.g. `USD/2`); this is how `AccountHasAssetCondition` is expressed.

Fields: `metadata[<key>]`, `address`/`source`/`destination`, `reference`,
`reverted` (bool), `ledger`, `id`, `timestamp`, `insertedAt`, `revertedAt`,
`date`. A value is a JSON literal or a parameter reference `{"$param": "<name>"}`
(prepared-query parameters). An address prefix is expressed with a trailing `:` under
`$match` (e.g. `{"$match": {"address": "users:"}}`); a parameterised prefix has no
DSL form (a param value cannot carry the trailing `:` marker), and the byte-level
`AddressMatch_ParamPrefix`/`HardcodedPrefix` proto arms are not producible through
the JSON/REST surface. Typed metadata uint64 bounds remain decimal strings so
the decoder can distinguish them from int64 bounds and preserve values above 2^53.

The codec is bidirectional and lossless when decoded with its query target;
`id` means the log ID on `LOGS` and the transaction ID on `TRANSACTIONS`.
`{"$match":{"id":"7"}}` selects one entity, including inside `$or`.
The legacy `logId` range spelling remains accepted for existing Console clients.
The codec fails loudly on an unknown operator, an
empty `$and`/`$or`, an operator body without exactly one field, an unsupported field,
an empty `$param` name, and a proto oneof arm it does not recognise — so a new proto
arm cannot silently drop a filter. The full DSL is documented under `QueryFilter` in
`openapi.yml`. Round-trip and error-path tests live in
`internal/proto/commonpb/query_filter_test.go`; the REST wire is asserted in
`tests/e2e/business/prepared_query_rest_shape_test.go`.

The codec itself accepts any non-empty `$param` name, but creating or updating a
prepared query refuses a name the textual grammar cannot read back as a single
`$name` reference: it must match `[a-zA-Z_][a-zA-Z0-9_]*`.
The textual grammar accepts keywords after `$`, including `$address`, while
retaining their structural meaning elsewhere. A param arm set with an
empty name is refused too. The same admission gate refuses a `logId`
condition with no range. A range that is set but has no bound stays valid: it
is a supported unbounded scan. These checks live in
`domain.ValidateFilterAdmissionShape`. `QueryFilter` declares a custom protobuf
input validator; admission registers the domain check and generated
`ValidateInputWith` calls it through the prepared-query message. The hook runs
at admission only. The FSM still re-runs `ValidateFilterForTarget`, which
accepts both shapes, so a voter on this
release applies an entry an older voter admitted exactly as that voter does.
A prepared query stored before the gate can still hold invalid names or ranges.
The formatter renders them as `$<invalid param "...">` and `<field> <uint?>` (also
the rendering of an unbounded range, which has no textual form), which
the parser refuses, so `ledgerctl ledgers configuration export` keeps working
and a later `apply` fails loudly instead of re-creating a wider filter.

Existing clients may continue binding a parameter named `address`; no request
field, protobuf number, or protocol revision changes. During a rolling RC
upgrade, an older server may still reject creation or update of this definition
at admission. Both versions apply an admitted committed definition identically:
the FSM validation and persisted filter encoding are unchanged.

The textual String token has no escapes, so the formatter single-quotes a
string value that contains `"`. A value that contains both quote kinds has no
textual form; it renders as `<unrepresentable string "...">`, which the parser
refuses.

This shape is shared by every filtered endpoint that accepts the structured JSON
form: new conditions extend it as new `$match`/`$gt`/… over new field names, and
the textual grammar gains the same field name in the same change
(`TestDualFormatFieldParity`). Audit conditions decode from this shape only on the
audit-entries endpoint, where the audit target resolves the bare audit field names;
the encoder has no target and refuses them, and prepared queries are never
audit-targeted. See [query-filter.md](query-filter.md).

**REST prepared-query targets are `ACCOUNTS`, `TRANSACTIONS` and `LOGS`** (EN-1503).
For each target `query.Execute` hydrates exactly one `PreparedQueryCursor` result
field: `account_data`, `transaction_data` or `log_data`. The LOGS path reuses the
direct `ListLogs` machinery — the compiled LOGS iterator yields per-ledger logIDs,
`ReadLedgerLogsCompiled` resolves them to global sequences through the log read-index
and reads the log payloads from Pebble (`query.EnrichLogs`). Consequently the
log-only filter fields (`date`, `ledger`) are valid only when the target is
`LOGS`; the REST create decode rejects them for `ACCOUNTS`/`TRANSACTIONS`, and the
compile layer is the backstop (it rejects those conditions on non-LOGS targets at
execute time). Update clients send the intended target with the replacement
filter, so public `id` is decoded before the order enters Raft. The FSM
validates the filter against the target carried by the order and atomically
stores both. Historical targetless orders retain the stored target and validate
against it during replay. Admission rejects new targetless requests and never
reads the stored target.

## Recent changes

| Commit | Effect |
|--------|--------|
| `c1f79db80` (EN-1321) | Wire prepared queries into the per-attribute bloom registry. |
| `7662d2bae` | Monotonic-skip and probe-based `AndIterator` optimisations for filter execution. |
| `dedb005bc` (fix/376) | Fix protojson oneOf/enum encoding for prepared-query payloads. |
| EN-1465 | v2-aligned `QueryFilter` JSON codec (`$and`/`$match`/…), replacing the protojson leak; string target enum on `PreparedQuery`. |
| EN-1503 | `LOGS` becomes a usable prepared-query target over REST: `PreparedQueryCursor.log_data` field + LOGS enrichment in `query.Execute` (`EnrichLogs`), `LOGS` accepted by `parsePreparedQueryTarget`, target-aware `rejectLogOnlyConditions`. |

## What's not (yet) here

- **History**: there is no public read API for prior versions of a prepared query. The audit chain has them, but client tooling does not surface them.
- **Cross-ledger aggregation**: see the design notes referenced above.
- **Plan stability across schema changes**: today a `SetMetadataFieldType` on a key used by a prepared query is permitted and the next execution will compile against the new schema. There is no "validate against pre-existing queries" check on schema changes.
