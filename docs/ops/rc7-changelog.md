# Ledger v3.0.0-rc.7 changelog

## Account incarnations and storage schema 5

- RC.7 requires a fresh cluster. Previous RC data directories and backups
  cannot initialize or restore RC.7. Existing client requests to the fresh
  cluster see only data written there after cutover. See the [operator cutover
  procedure and rollback boundary](upgrades.md#rc7-operator-cutover-procedure).
- Account responses expose insertion and update dates from the current account
  incarnation. This change adds response fields. Existing gRPC clients can
  still call the account RPCs and decode their responses.
- The service gRPC protocol revision stays at 40 for this change.
- Account persistence modes are removed. Every account retains its volumes,
  metadata and dates at zero balance. Account types now define address patterns
  and segment constraints only; HTTP/configuration account-type objects omit
  `persistence`, and `ledgerctl account-types add` no longer accepts `--persistence`.
  HTTP creation/add-account-type and JSON/YAML configuration imports reject
  non-null obsolete `persistence` settings rather than silently changing the
  requested retention guarantee. Remove these settings before submitting.
- Protobuf removes AccountTypePersistence, AccountType.persistence and ephemeral/
  transient account annotations and errors. Remaining field and enum tags are
  compacted: AccountType.segment_types is 3; AccountIncarnation dates are 1–3;
  LedgerLog omits new_kept_volumes; LedgerStats has seven fields. Existing gRPC
  clients must regenerate bindings to decode the new layouts and error values.
  HTTP stats omit ephemeralEvictedCount and transientUsedCount. Service methods
  remain callable and protocol revision stays 40. Use the existing fresh-storage
  RC.7 cutover and never reuse earlier development-build storage.

## Indexed account balance filters

- Account queries accept balance comparisons independently of metadata filters
  or combined with them. Create the `account:balance`
  index and wait for its local build before using balance predicates. Existing
  metadata-only queries require no new index or configuration.
- `balance[USD/2]` selects the default color; `balance[USD/2,BLUE]` selects BLUE.
  Missing cells do not match a balance comparison; retained zero cells do.
  See the [filter contract](../technical/architecture/subsystems/read-path/query-filter.md).
- The protobuf additions preserve existing field numbers and wire types.
  Existing clients retain their prior behavior; regenerate bindings to construct
  the new condition. The service protocol revision remains 40. No storage reset
  is needed for this additive index: existing ledgers build it by replaying logs.
- Upgrade every replica before storing balance-filtered prepared queries. Once
  such an order commits, returning to a binary without the predicate is
  unsupported because audited history retains it. See the
  [upgrade requirements](upgrades.md#account-balance-filtering).

## Prepared-query filter admission

- Creating or updating a prepared query now requires its filter to encode as
  structured JSON and decode for its target into the same definition. Unsafe
  filters return `FILTER_COMPILATION_ERROR` (`400` over HTTP or `InvalidArgument`
  over gRPC) before saving, including through atomic Apply. This prevents a
  saved filter from breaking query lists, log responses, or JSON event sinks.
- Clients must use representable filters, such as `address ^= "users:"`.
  Arbitrary byte-level or parameterised address prefixes, exact addresses
  ending in `:`, empty combinators, and unbounded numeric ranges cannot be saved.
  Direct read filters retain their existing behavior. See the
  [complete restrictions](../technical/architecture/subsystems/read-path/prepared-queries.md#canonical-queryfilter-json-shape-rest--v2-aligned-query-dsl).
- The service gRPC protocol revision remains 40. Use the existing
  [fresh-storage cutover](upgrades.md#rc7-incompatible-epoch-exception); this
  change does not repair invalid filters or log entries from earlier builds.

## Backup and restore compatibility

- RC.7 backup writes checkpoint manifests with `formatVersion: 2`. Restore
  rejects earlier manifests and manifests with legacy exports or policy sidecars.
- RC.7 removes the legacy incremental Raft backup order and cannot replay
  histories containing it. The [RC.7 backup cutover](upgrades.md#rc7-incompatible-epoch-exception)
  starts on fresh data and Raft WAL volumes. RC.6 business data, audit history,
  and cluster state stay on the retained source volumes. RC.7 uses consecutive
  field numbers for internal backup jobs and Raft completion orders. Use fresh
  volumes when replacing an earlier RC.7 development build with this layout.
- Fresh RC.7 volumes use storage schema 5. Startup refuses volumes from earlier
  schemas, including an RC.6 Pod restarted with an unchanged mutable image tag.
- The operator requires a fresh PVC-backed Cluster when no StatefulSet or
  matching Pod can establish the image of a hostPath workload.
- The operator rejects unverifiable image tags such as `latest` when an
  RC.1–RC.6 StatefulSet or orphaned PVC could otherwise be opened by an RC.7
  binary. For hostPath storage without workload objects, use fresh directories.
- RC.7 removes the `ClusterService.IncrementalBackup` RPC and its request
  and response types. Older clients receive `Unimplemented`. Switch to
  `Backup`, or use `StartBackup` and poll `GetBackupStatus`. In scripts,
  replace `ledgerctl store incremental-backup` and its `ibk` alias with
  `ledgerctl store backup --sync` to wait for completion.
- Backup status and history omit `kind` and `segmentsUploaded`. Clients built
  against the earlier RC.7 development schema must regenerate their bindings.
  Each backup publishes
  a complete checkpoint and reuses content-addressed objects already present.
- `ledgerctl store backup` now acknowledges a committed Start and exits with
  the backup ID. Use `ledgerctl backup status <id>` to inspect the job or
  `ledgerctl store backup --sync` to wait for completion. Automation that
  previously treated command success as a completed backup must add `--sync`
  or poll status. The operator's BackupRun Jobs use `--sync`.
- The gRPC protocol revision stays at 40.

## Store check RPC availability

- `BucketService.CheckStore` returns `FailedPrecondition` by default. Enable
  the [experimental store checker](correctness.md#enable-the-experimental-store-checker)
  on the target node before running `ledgerctl store check` or calling the
  RPC directly. For an Operator-managed Cluster, add `storeCheck` to
  `spec.experimental`. The `OPS_READ` policy and gRPC protocol
  revision 40 remain in effect.

## Application Bloom filter opt-in

- The Operator applies sizing from `spec.bloom` when `spec.experimental`
  includes `bloom`. Increase `spec.clusterPolicyRevision` when changing the opt-in or
  sizing on an existing Cluster. See the [Bloom sizing procedure](deployment-profiles.md#enable-application-bloom-filters-only-with-a-cardinality-plan).

## Cluster API

- `GetClusterState` now reports the leader's own `Nodes[].serviceAddress` as
  its peer service address (`--grpc-peer-port`), like every other row.
  Earlier RCs reported the public gRPC port for the leader's own row only.
  Clients that read this field to reach the public API must derive the
  public address from their own configuration.

## Protobuf schema

- RC.7 removes the unused script content hash and the idempotency hash version
  marker. Regenerated bindings omit `Script.content_hash`. Older protobuf
  bindings decode a missing content hash as empty. The RC.7 client cutover
  requirements still apply.
- RC.7 removes reservation metadata from its production protobuf descriptors
  and compacts `IdempotencyKeyValue` and `ErrorReason`. Idempotency tags for
  creation time, failure, log count, and expiration are now 3–6. Start with
  fresh volumes when switching from a build with the previous layout, and
  restore only from backups written with the new layout.
- `ErrorReason` values 61–71 move down by one, and values 73–75 move down by
  two. The names stay the same. Older bindings can interpret affected binary
  enum values as different reasons. Regenerate gRPC bindings for RC.7 and
  update any client code that uses numeric reason values.

## Apply readiness

- Query checkpoint creation now admits requests while a replica's audit
  projection is unavailable. A fresh Apply whose batch commits but whose
  checkpoint cannot be served reports `CHECKPOINT_COMMITTED_NOT_READY`.
  [Query checkpoint readiness and keyed replay](../technical/architecture/subsystems/read-path/query-checkpoints.md#readiness-and-error-contract)
  describe the response behavior.

## Numscript

- `SaveNumscript` compiles source before proposing the save. Unsupported asset
  scaling and `scoped()` are refused in compiled branches even when the
  script enables them. An unsuccessful save leaves the version and `latest`
  unchanged. The same feature policy applies to inline scripts. See the
  [scope of the compiler check](../technical/architecture/subsystems/scripting/numscript-library.md#syntax-validation).
- For inline orders without a transaction-reference skip, admission can
  reject unsupported asset scaling, a static compiler capacity limit, or a
  missing or invalid required argument before proposing the batch. The error
  can take precedence over a refusal from an earlier order. This adds no audit
  entry and leaves the idempotency key available for a corrected request.
- An invalid external variable value can now return `NUMSCRIPT_COMPILE_ERROR`
  with `NumscriptCompileInvalidVariableValue`. For example, an account literal
  supplied for a `monetary` argument previously returned
  `NUMSCRIPT_EXECUTION_ERROR` with `NumscriptInvalidMonetaryLiteral`.
- At apply, the VM uses current covered values. A concurrent balance change
  can change the result on the same attempt, including an audited
  `INSUFFICIENT_FUNDS` retained under the key. A change that directs execution
  to an uncovered key still returns retryable `STALE_INPUTS_RESOLUTION`.
- Live Numscript execution now requires the `EXECUTION_READY` preparation
  journal outcome. The [cutover guide](upgrades.md#rc7-operator-cutover-procedure)
  explains why WAL from earlier development builds must stay with their source
  cluster.

- An unkeyed inline script that fails to parse, compile, or bind its
  arguments is rejected even when admission predicts a reference skip.
- Missing or invalid `meta()` values return `NUMSCRIPT_EXECUTION_ERROR`
  when apply observes the same failure. The FSM audits that refusal and retains
  it under the idempotency key when present. Previously a keyed request could
  repeatedly receive retryable `PRELOAD_UNAVAILABLE`.
  Clients now receive `NUMSCRIPT_METADATA_NOT_FOUND` or
  `NUMSCRIPT_BAD_META_VALUE` with `account` and `key`. The former `scope`
  or `source` fact is absent.
- VM execution reports an asset mismatch as `NUMSCRIPT_ASSET_MISMATCH` with
  `expected` and `got`, and a negative balance as `NUMSCRIPT_NEGATIVE_BALANCE`
  with `account` and `amount`. Both retain `NUMSCRIPT_EXECUTION_ERROR`.
- Asset colors, account interpolation, mid-script calls, `get_amount()` and
  `get_asset()` no longer require a feature pragma.
- `save` preserves an account's negative balance when setting aside funds.
  It cannot increase the room left within an overdraft limit. A script that
  spends beyond the remaining room receives `INSUFFICIENT_FUNDS`.
- A negative balance read into a `monetary` origin can now produce an
  audited FSM refusal and a retained keyed outcome where preparation
  previously returned retryable `PRELOAD_UNAVAILABLE`.
- Repeated postings to the same accounts use the same coverage keys. The
  preparation journal counts reads and no longer adds two entries per
  posting.


### Execution plan limits

- Apply can return `EXECUTION_PLAN_TOO_LARGE` for repeated reads even when
  distinct attribute coverage fits, or when the serialized Raft proposal
  exceeds the byte limit. The response may include a `unit` for its
  `size` and `limit` values. A fresh refusal leaves the idempotency key
  free. A retained outcome takes precedence. See
  [preparation limits](../technical/architecture/subsystems/fsm/preload.md#ordered-preparation-reads).

## Audit index configuration

- `ledger run` removes `--disable-audit-index`. Remove the flag from launch
  arguments. A fresh bucket starts with an empty audit index registry.
  Manage indexes with the [bucket index commands](../technical/architecture/subsystems/indexer/audit-indexes.md).
- Ledger indexes created by the Operator carry the Ledger CR UID. The Operator
  recovers ownership from the registry after losing a response or status update.
  Ownership recovery works with an empty audit index registry.

## Event sink delivery

- Sinks deliver one versioned audit envelope per selected committed proposal.
  The envelope includes the public audit entry and its ordered logs. Empty
  `eventTypes` selects all entries, including audited refusals. An explicit type
  list selects the entire proposal when any committed log matches.
- Sink positions use audit sequences. Update HTTP and broker consumers to decode
  `AuditEvent`, and configure NATS streams for `{topic}.audit`. Configure a new
  table per bucket stream for ClickHouse and Databricks. The new defaults and
  format are documented in the [event sink contract](../technical/architecture/subsystems/events-mirror/events.md).
- Primary history stores one log row per global sequence. The key supplies the
  sequence, and the value retains the ledger log date. A single private `AuditEntry` value stores
  the header, committed log range, new volume counts, and effects digest. This storage change preserves the canonical audit hash
  encoding and the public `AuditEntryView`. The FSM removes the separate applied-proposal index in
  the RC.7 fresh-storage epoch.
- HTTP, gRPC and sink log payloads retain the sequence and date. Start RC.7 with
  the same build on all nodes. Use fresh volumes when switching from an earlier
  RC.7 development build with grouped logs or wrapped audit records.

## Audit index status

- Bucket audit indexes report `auditStatus` in HTTP and `audit_status` in
  gRPC. The object contains the local incarnation's timestamp, indexed audit
  sequence and certified Raft applied index. Scripts that previously polled
  the synthesized `currentVersion` must check the incarnation and the
  nonzero certificate. Ledger index status and the protocol revision stay
  the same. See [local build status](../technical/architecture/subsystems/indexer/audit-indexes.md#local-build-status).

## Public audit view

- Audit detail responses and sink envelopes expose per-order summaries with
  order position and log sequence. Audit list responses
  omit the summaries. Signed proposals expose `signingKeyId`.
- HTTP and sink JSON remove `items[].serializedOrder` and `signature`.
  Regenerate gRPC and Protobuf sink bindings to use `AuditEntryView` and
  `AuditOrderView`. Its two fields are `order_index` (tag 1) and
  `log_sequence` (tag 2). The service protocol revision remains 40.
- Stored order bytes, signed payloads, and signatures remain available to the
  checker through the authoritative audit records. See the
  [public audit view](../technical/architecture/subsystems/api/historical-secret-projection.md).

## Cluster policy audit

- Each cluster policy applied at a higher revision writes one audit entry with
  no orders, ledgers or logs. Its sequence places the change among business
  entries. Same-revision reconciliation and rejected policies write no entry.
  Policy changes now advance the entry timestamp clock, also during
  maintenance mode.
- `AuditEntryView.outcome` adds the `cluster_policy` arm (tag 15, a
  `ClusterPolicy`); HTTP and sink JSON expose it as `clusterPolicy`. Clients
  can still call `ListAuditEntries` and `GetAuditEntry`; bindings built before
  this change decode a policy entry with no outcome set. Regenerate gRPC and
  Protobuf sink bindings. Sinks with an empty `eventTypes` deliver policy
  entries; an explicit type list never matches them. The service protocol
  revision remains 40.
- Audit filters accept `outcome == cluster_policy`. `ledgerctl audit list`
  shows these entries as `POLICY revision <n>`.
- The store checker verifies the stored policy row against the last audited
  policy, every keyed entry's idempotency `expires_at` against the TTL in force,
  and the limit cited by metadata-limit and checkpoint-limit rejections. It
  reports `CLUSTER_POLICY_MISMATCH` and, after a chain break,
  `CLUSTER_POLICY_VERIFICATION_INCOMPLETE`; neither enum value is deprecated.
- Policy admission waits for the committed audit key. See the
  [cluster policy contract](../technical/architecture/audit-vs-technical-state.md#cluster-policy).

## Index names

- `ledgerctl` requires scoped names such as `transaction:timestamp` and
  `account:asset`. Use a full name such as `transaction:metadata:external:id`
  for a metadata index in a ledger's initial index list. The interactive list
  displays the full name in one column.
- HTTP index mutations and index-by-ID reads accept the same names. Index
  creation returns the scoped name in `data.id`. Update clients to send and
  compare scoped names. Typed registry rows and gRPC use `IndexID`.
