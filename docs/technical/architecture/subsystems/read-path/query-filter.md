# Query Filtering — the canonical QueryFilter surface

## 1. Overview

Every migrated filtered endpoint accepts one `filter` query parameter. That
parameter has two interchangeable serializations:

- a **textual** `filterexpr` grammar; and
- a **structured** v2 JSON DSL.

Both serializations compile to the same `*commonpb.QueryFilter` and pass the
per-target validity gate `domain.ValidateFilterForTarget`. Over HTTP a caller
may send either form; the parser sniffs the first non-whitespace byte to decide
how to decode (`filterexpr.DecodeDualFormat`, `internal/pkg/filterexpr/decode.go`).
gRPC consumes the structured proto only — the client pre-parses the textual form
into a `*commonpb.QueryFilter` before the call.

```mermaid
flowchart LR
    IN["filter value"] --> DEC{"first non-ws byte<br/>filterexpr.DecodeDualFormat<br/>decode.go:57"}
    DEC -->|"{"| J["structured v2 JSON DSL"]
    DEC -->|"&quot;"| Q["quoted textual filterexpr"]
    DEC -->|else| T["raw textual filterexpr"]
    J --> QF["*commonpb.QueryFilter"]
    Q --> QF
    T --> QF
    QF --> G{"ValidateFilterForTarget"}
    G -->|valid| OK["compile → query"]
    G -->|invalid on target| E["400 FILTER_COMPILATION_ERROR"]
```

## 2. Parameter classification

Every query parameter on every filtered endpoint plays exactly one role. The
master table below classifies them; the **Status** column records each endpoint's
relationship to the canonical `filter` surface (`canonical`, `option-only`, or the
`body-driven` prepared-query path). Every list/aggregation endpoint that selects by
account, transaction, or log is now on the canonical surface.

| Endpoint | Canonical `filter` | Typed coercion | Pagination | Endpoint/output options | Status |
|----------|---|---|---|---|---|
| `GET /v3/` | filter (LEDGERS) | — | `pageSize`, `cursor`, `reverse` | — | canonical |
| `GET /v3/{ledger}/accounts` | filter (ACCOUNTS) | — | `after`(addr), `pageSize`, `reverse` | — | canonical |
| `GET /v3/{ledger}/transactions` | filter (TRANSACTIONS) | `startDate`,`endDate` | `after`(txID), `pageSize`, `reverse` | — | canonical |
| `GET /v3/{ledger}/logs` | filter (LOGS) | `startDate`,`endDate` | `after`(logID), `pageSize`, `reverse` | — | canonical |
| `GET /v3/_/audit-entries` | filter (AUDIT) | — | `after`(seq), `pageSize`, `reverse` | — | canonical |
| `GET /v3/{ledger}/volumes` | filter (ACCOUNTS) | — | — | `useMaxPrecision`, `collapseColors`, `groupByPrefixes` | canonical |
| `GET /v3/{ledger}/accounts/{addr}` | — | — | — | `collapseColors` | option-only |
| `GET /v3/_/indexes/status` | — | — | — | `ledger` | option-only |
| `GET /v3/_/indexes` | — | — | — | `scope` | option-only |
| `.../indexes/{id}/inspect` | — | — | `cursor`, `pageSize` | `mode` | option-only |
| `analyze-accounts` / `analyze-transactions` | — | — | — | `variableThreshold` | option-only |
| prepared-query `execute` | — (stored; see note) | — | `cursor`, `pageSize`, `reverse` | `parameters`, `mode` | body-driven |

The four roles:

- **canonical filter** — a dual-format `QueryFilter` (textual or structured JSON)
  compiled against the endpoint's target and gated by `ValidateFilterForTarget`.
- **typed coercion** — an RFC3339 date shorthand (`startDate`/`endDate`) coerced
  into a builtin timestamp/date range.
- **pagination** — opaque/typed cursor controls (`after`/`cursor`/`reverse`/`pageSize`),
  default entity-list page 100, capped at 1000. Index inspection has its
  own cap of 10000; see [index statistics](../indexer/indexes.md#statistics-computed-on-demand).
- **endpoint/output option** — shapes output or scope, not selection.

> **The prepared-query `filter` is not a request parameter.** A prepared query's
> `filter` is defined once on the create/update path
> (`CreatePreparedQueryRequest.query` / `UpdatePreparedQueryRequest.filter`,
> `misc/proto/bucket.proto`) and stored server-side. The `execute` body
> (`internal/adapter/http/handlers_execute_prepared_query.go`) carries **no**
> `filter` — only `parameters` (bind values for the stored definition),
> pagination (`cursor`, `pageSize`, `reverse`) and `mode`. A `filter` sent at execute time
> is silently ignored.

## 3. Textual vs structured expressiveness

The two serializations cover the **same fields under the same names**. A bare
field name is resolved against the query target in both decoders
(`filterexpr.Parse` and `commonpb.DecodeQueryFilterJSON`), and both reject the
same names off their target. `TestDualFormatFieldParity`
(`internal/pkg/filterexpr/parity_test.go`) locks the pairing: every row decodes to
the identical proto in both forms, and `filterexpr.Format` emits text that parses
back to that proto. A new filter field must be added to both decoders, to
`Format`, and to that table in the same change.

| Field | Target | Textual | Structured JSON |
|---|---|---|---|
| `metadata[<key>]` | accounts, transactions, ledgers | `metadata[k] == v`, `>`, `between`, `exists`, `in` | `$match`, `$gt`…, `$exists` |
| `name` | ledgers | `name == "customer"`, `name contains "customer"` | `{"$match":{"name":"customer"}}`, `{"$contains":{"name":"customer"}}` |
| `address` / `source` / `destination` | accounts, transactions | `==`, `^=`, `in` | `$match` (trailing `:` = prefix) |
| `has asset` | accounts | `has asset USD/2` | `{"$exists":{"asset":"USD/2"}}` |
| `balance[<asset>]`, `balance[<asset>,<color>]` | accounts | `==`, `!=`, `>`, `>=`, `<`, `<=`, `between` | `$match`, `$gt`, `$gte`, `$lt`, `$lte`; nonzero uses `$or` |
| `reference` | transactions | `reference == "ref-1"`, `in (…)`, `$param` | `{"$match":{"reference":"ref-1"}}` |
| `reverted` | transactions | `reverted == true` | `{"$match":{"reverted":true}}` |
| `id` | transactions | `id == 3`, `>`, `between` | `{"$match":{"id":3}}`, `$gt`… |
| `timestamp`, `insertedAt`, `revertedAt` | transactions | `insertedAt >= "2023-11-14T22:13:20Z"` | `{"$gte":{"insertedAt":"…"}}`, `$match` |
| `logId` | logs | `logId == 7`, `>`, `between` | `{"$match":{"logId":7}}`, `$gt`… |
| `date` | logs | `date >= "…"` | `{"$gte":{"date":"…"}}`, `$match` |
| `ledger` | logs | `ledger == main`, `$param` | `{"$match":{"ledger":"main"}}` |
| audit fields (§7) | audit | `outcome == failure`, `seq between 1 and 9` | `{"$match":{"outcome":"failure"}}`, `$gte`… |

For textual metadata comparisons, quotes preserve the literal type. For
example, `metadata[code] == "true"` matches a string, whereas
`metadata[enabled] == true` compares a boolean. The same rule applies to
`!=` and `in`. Use bare signed 64-bit numbers for integer comparisons and range
bounds; quoted bounds are strings and are rejected. Quote numeric identifiers
that are stored as strings, including identifiers outside the signed 64-bit
range. This affects newly parsed text; stored
Protobuf filters are not rewritten.

On the uint fields, `$match` is an equality: it decodes to the closed range from the
value to itself, the proto textual `==` builds. A closed range written as two bounds
(`id > 3 and id < 9`, or a JSON `$and` of `$gt` and `$lt`) folds into one range
condition in both decoders.

A bound of a non-audit uint range (`id`, `timestamp`, `insertedAt`,
`revertedAt`, `logId`, `date`) may be a parameter in both forms: textual
`id >= $from` and structured `{"$gte":{"id":{"$param":"from"}}}` decode to the
same `ParamMin`, resolved when a prepared query executes. `Format` renders a
parameter bound as `$name`, so a parameterized range survives the
`ledgers configuration export` / `apply` round-trip; a literal and a parameter
bound can be mixed (`id >= 3 and id <= $hi`). The audit fields take literal
operands only: audit reads have no parameter-resolution context.

The remaining asymmetries are operator-level, not field-level:

| Capability | Textual | Structured JSON | Why |
|---|---|---|---|
| Byte-level address prefix | `address ^= "users"` | only a prefix ending `:` → `{"$match":{"address":"users:"}}` | the JSON DSL has no prefix operator (`$like` was dropped, EN-1465) |
| Audit `idempotency_key` prefix | `idempotency_key ^= "import-"` | *(none)* | same |

These asymmetries remain available to direct read filters. Prepared-query create
and update additionally require the filter to survive the public JSON codec
without changing the protobuf definition. Textual input alone is not proof
that a filter can be saved: arbitrary byte-level prefixes, parameterised
prefixes, and exact addresses ending in `:` are refused at admission. See the
[prepared-query validation contract](prepared-queries.md#validation) and
[JSON representation restrictions](prepared-queries.md#canonical-queryfilter-json-shape-rest--v2-aligned-query-dsl).

For `TRANSACTIONS` and `LOGS`, `id` is the public exact and range field. The
query target resolves it to the transaction or log ID condition. For example,
`id == 7` and `{"$match":{"id":"7"}}` select the same entity, including
inside `or`/`$or` and `not`/`$not`. Numeric IDs are unsigned decimal values;
quote JSON values above 2^53 to preserve precision. `id between 1 and 9`
corresponds to an inclusive `$gte`/`$lte` pair. Existing `logId` JSON range
filters remain accepted while Console migrates to `id`; new filters should use
`id`.

## 4. Removed aliases → canonical replacements

The following convenience aliases have been **removed** (not deprecated — they no
longer exist):

- `prefix=` (accounts) → `filter=address ^= "users:"` (textual) or the structured
  `{"$match":{"address":"users:"}}`.
- `prefix=` (volumes, EN-1541) → the same `filter=address ^= "users:"`. The
  dual-format `filter`, compiled for the Accounts target, is now the sole account
  selector on `GET /v3/{ledger}/volumes`; the aggregation options
  (`useMaxPrecision`, `collapseColors`, `groupByPrefixes`) are unaffected.
- `reference=` (transactions) → `filter=reference == "ref-1"` (textual) or the
  structured `{"$match":{"reference":"ref-1"}}`.

URL-encoded, the two reference replacements are:

```http
GET /v3/{ledger}/transactions?filter=reference%20%3D%3D%20%22ref-1%22
GET /v3/{ledger}/transactions?filter=%7B%22%24match%22%3A%7B%22reference%22%3A%22ref-1%22%7D%7D
```

## 5. Combination semantics

Multiple filter inputs combine with a **pure AND** (`combineFilters`,
`internal/adapter/http/list_filter.go`). There is no conflict detection and no
cross-condition normalization. `startDate`/`endDate` AND-combine with the `filter`
parameter. `$or`/`$not` exist only *inside* a single filter expression — they do
not compose across separate query parameters.

A combinator over **zero** operands follows the algebra: `And{}` is vacuously
true and selects the whole target universe (the same rows as no filter at all),
`Or{}` is vacuously false and selects nothing. The compilers
(`compileAnd`/`compileOr` and their descending twins) and the audit compiler
(`compileAuditAnd`) all agree on this. The zero-operand form is reachable over
direct protobuf read requests only: both serializations of the REST surface
require at least one operand per combinator (`decodeCombinator`,
`internal/proto/commonpb/query_filter.go`), and prepared-query admission rejects
zero-operand combinators even when submitted through Apply.

On ACCOUNTS, "the universe" is the main store's volume ∪ metadata rows
(`NewPebbleAccountIterator`). A conjunction that acquires a universe operand
intersects its other operands with it, and `not` acquires one the same way —
`compileNot` builds `NotIterator(universe, child)` — independently of any empty
combinator. `has asset` selects only accounts holding a volume cell at the pin,
which the universe already contains, so `has asset X and And{}` selects the same
accounts as `has asset X`.

## 6. Typed date coercion

`startDate`/`endDate` are RFC3339-only convenience shorthands that map to a
builtin timestamp/date range. Stored dates have microsecond precision. Round
either RFC3339 bound up to the first stored microsecond on or after it before
applying the inclusive lower and exclusive upper comparisons. A bound already
on a microsecond is unchanged. These shorthands are not the only way to express a date bound:
the DSL `date`/`timestamp` fields **also** accept RFC3339 (EN-1544) *and* raw
microseconds. Pre-epoch values are rejected (EN-1542). Do not read this section as
"the structured DSL lacks date coercion" — it does not; only the top-level
`startDate`/`endDate` query parameters are restricted to RFC3339.

## 7. Audit

The audit target has its own bare field vocabulary
(`commonpb.LookupAuditField`, shared by both decoders): `outcome`, `ledger`,
`caller_subject`, `order_type`, `idempotency_key` (strings: `==`/`in`, or
`$match`), and `seq`, `proposal_id`, `log_seq`, `timestamp` (uints, `timestamp`
also RFC3339: `==`/ranges/`between`, or `$match`/`$gt`…). On
`QUERY_TARGET_AUDIT` these names win over the colliding transaction/log meanings
of `ledger` and `timestamp` (EN-1549): `ledger == main` and
`{"$match":{"ledger":"main"}}` are both the audit ledger condition there. Audit
conditions take no `$param` (audit reads have no parameter context), and only the
textual form has the `idempotency_key ^=` prefix match.

The JSON **encoder** (`QueryFilter.MarshalJSON`) has no target, so it refuses audit
conditions rather than emit a node that would decode back to the wrong arm through
the target-independent `UnmarshalJSON`. No JSON-encoded filter is audit-targeted:
prepared queries are never audit queries.

---

**Source of truth.** The per-target validity table is
`internal/proto/commonpb/common_queryfilter_validity.pb.go`; the parse entry point
is `internal/pkg/filterexpr/decode.go`.

## Account balance predicates

Account selection supports metadata predicates alone, balance predicates alone,
and boolean combinations of both. Balance leaves use the separately declared
`balance` account index; metadata-only filters do not require it. For example:

```text
metadata[category] == customer and balance[USD/2] != 0
balance[USD/2,"BLUE"] >= 100
```

`balance[ASSET]` selects the default (empty) color. An explicit color selects
only that color; predicates never sum colors. Colors follow posting validation
(uppercase ASCII letters, at most 32 bytes). Operands are exact signed decimal
integers or prepared-query parameters bound to integers or decimal strings.
Equality, inequality, ordered comparisons and `between` are supported. The structured
forms use the same field names, for example
`{"$gt":{"balance[USD/2,BLUE]":"100"}}`; use decimal strings to preserve large
values. `!=` is an OR of the lower and upper ranges.

A balance leaf matches only accounts with a persisted cell for the selected
asset and color. An absent cell does not match `== 0` or `!= 0`. A zero-valued
retained cell matches `== 0`. Boolean NOT complements the result against the
account universe, so `not (balance[USD/2] == 0)` includes accounts without that
cell. Bounds and membership resolve at the request's pinned index horizon.

## 8. Ledger list filters

`GET /v3/` and gRPC `ListLedgers.options.filter` select active ledgers before
name ordering and pagination. HTTP accepts both representations through the
shared decoder and target-validation gate; gRPC accepts the same structured
`QueryFilter` protobuf. Only `name`, `metadata[<key>]`, and boolean composition
are supported on the `LEDGERS` target. This target is not a prepared-query target.

Name equality uses textual `name == "customer-ledger"` or structured
`{"$match":{"name":"customer-ledger"}}`. Partial matching uses textual
`name contains "customer"` or structured
`{"$contains":{"name":"customer"}}`. Both are case-sensitive literal string
operations; `%`, `_`, and `:` have no wildcard or prefix meaning. An empty
substring matches every active name. Other name operators and non-string or
parameter operands are rejected. `$contains` applies only to ledger names.

For example, before URL encoding:

```text
name contains "customer" and metadata[environment] == "production"
```

```json
{"$and":[{"$contains":{"name":"customer"}},{"$match":{"metadata[environment]":"production"}}]}
```

Ledger metadata has no secondary index and no shared schema across ledgers.
Selection compares raw stored types from the listing's main-store snapshot,
without declarations or coercion. Strings and booleans require the same stored
type: `"true"` does not match `true`, and `"42"` does not match integer `42`.
Numeric bounds compare signed integers, unsigned integers, and datetime
microseconds without overflow. Textual numeric equality/between and JSON
`$gte`/`$lte` pairs express closed ranges; JSON metadata `$match` accepts strings
and booleans. Use signed 64-bit literal numeric bounds in both HTTP forms.
Direct protobuf unsigned bounds can cover the full uint64 domain. Literal
bounds on a different nonnumeric type simply do not match. Parameters are
unsupported because a ledger list has no binding context.

`metadata[key] exists` / `{"$exists":{"metadata":"key"}}` selects a present,
non-null, typed value. Missing keys, explicit `NullValue`, and empty value
objects do not match. A protobuf `ExistsCondition.include_null` additionally
includes explicit nulls. Boolean `not` complements against all active ledgers,
including those with missing keys; numeric inequality in text is expressed by
that shared complement. AND/OR follow the shared combinator rules, including
the direct-protobuf empty-combinator semantics described above.

Filtering and enrichment use the same main snapshot. A filtered read propagates
metadata-read failures instead of returning a successful incomplete selection.
There is no index build or projection wait. The scan costs O(L × (M + C)) for L
examined ledgers, M metadata entries per ledger and C filter nodes; compilation
retains O(C) predicates. HTTP retains the existing materialized name sort;
gRPC stops after the page/lookahead unless reverse traversal requires collection.
The existing listing scan and snapshot lifetime remain the resource boundary.
Cancellation is checked between candidate rows. Revisit this scan strategy if
ledger count or per-ledger metadata makes it insufficient for the workload.

Without a filter, the existing name order and deleted-ledger exclusion remain.
Resend the same `filter` and `reverse` with each `next`/`previous` token. Tokens
encode position and direction only; they do not carry the filter or retain a
snapshot between requests. Read consistency and checkpoint semantics are
unchanged.

This is additive for existing clients. Upgrade every serving member before
using the new filter: older HTTP members reject the query parameter, older gRPC
members reject `options.filter`, and older clients do not know the new name arm.
No state migration, storage reset, or protocol-revision change is required.
For v2 SQL `$like` migration, use a literal substring with `$contains`; v2
wildcard patterns are not interpreted as v3 patterns.
