# Event delivery audit evidence and ownership

For RC.7, the delivery unit is an audit envelope. Record its audit sequence,
ordered log sequences, filter decision and remote acknowledgment. Use a
multi-log proposal with exactly one matching event type and require delivery of
its whole envelope. Repeat with an unfiltered audited rejection and verify that
the transport receives an empty log list. A sink rejecting an envelope retains
the preceding acknowledged audit cursor, even when it partially transmitted a
batch. Check the JSON and Protobuf view for order positions and associated
log sequences, omitted serialized orders and signed proof, and credential
redaction in committed logs.

The [manifest](event-delivery-contracts.json) covers the boundary from already
committed audit entries and their logs to selected envelope representations, external sink
acknowledgement and the corresponding per-sink cursor. A focused domain is
useful because optional sinks have different completion and representation
contracts that the existing lifecycle and retry domains do not inventory.
It adds scope to the native workflow, not a runner, schema or product guarantee.

## Evidence contract

A committed `AccountMetadataUpdated` ledger log maps to
`ACCOUNT_METADATA_UPDATED` and retains its ledger, date and global log
sequence. Trace `logEventType` and `matchesAuditEvent` to see whether it
selects the proposal. The log represents account metadata without a transaction
ID. Public LedgerLog JSON places account addresses directly under `data`.
Each analytical sink retains that representation inside its envelope JSON.
If another log in the proposal matches the allow-list, the envelope still
includes the metadata log.

For each hypothesis identify the exact audited SHA, compiled sink implementation,
reachable sink configuration, committed source log, selection decision, output
representation, external effect and acknowledgement, returned error/success,
local cursor, proposed cursor and applied cursor. Follow the registered factory
and manager wiring rather than assuming a direct constructor fixture is an
admitted production path. Inspect callers and guards outside the listed files
only far enough to establish or disprove the delivery claim, loading their
routed documentation as needed.

Use [events.md](../architecture/subsystems/events-mirror/events.md), the
`Sink.Publish` contract, concrete implementations, tests and pinned dependencies
together. A comment, test name or green result alone does not establish remote
delivery. An observation must distinguish the claimed defect from an allowed
filter, unavailable sink, best-effort status report or at-least-once replay.
P0/P1/P2 require a concrete reachable failure and impact under the native
[audit contract](../contributing/ai-audit.md). Unsupported product expectations
become questions. Every raw finding remains a hypothesis until the independent
[challenge](../contributing/ai-audit-challenge.md) at the same SHA tries to
disprove it; preserve finding identity and severity through qualification.

The outer workflow refreshes prior work and supplies deduplication context.
Providers remain read-only leaf workers: they do not invoke audit, challenge or
Jira launchers, publish issues, implement fixes or edit tracked reproducers.
Creating this manifest does not authorize running an audit or publishing Jira.

## Source map and proof boundaries

| Boundary | Existing paths and required proof |
| --- | --- |
| Audit scan and selection | `internal/query/audit.go`, `internal/application/events/emitter.go`, `audit_event.go`: trace `ReadAuditEntries`, the committed log range and `matchesAuditEvent`. An empty filter selects every entry. A matching log selects the whole proposal with all logs. |
| Envelope and payload | `misc/proto/events.proto`, `internal/application/events/audit_event.go`, `pkg/proto/v3/ledgerpb/{log,log_payload,ledger_log,posting}.go`, `internal/adapter/json/`: compare the source to the JSON or Protobuf contract, including the audit view codec in `pkg/proto/v3/ledgerpb/audit.pb.json.go`. The global sequence differs from ledger-local log and transaction IDs. |
| Structured skipped outcome | For an `OrderSkipped` source log, derive `reason` and stable `code` from the selected typed `FailureDetails` arm, then compare these with rendered public `facts` through event conversion and each supported output representation. Capture the original audit-bound order and its skipped projection as evidence; `Error()` wording and the former `context` field are not outcome identifiers. |
| Analytical row | `sink_clickhouse.go` and `sink_databricks.go` store `audit_sequence`, `date` and full envelope JSON in the text column `data`. Check the audit sequence, date and exact JSON amounts, colors, identities and metadata against the source envelope. |
| Sink reachability | `internal/application/events/registry.go`, `manager.go`, `internal/domain/processing/processor_events_sink.go`: establish installed build tags, the name-keyed existence and batch-size guards, factory and emitter options. `internal/application/admission/validate_order.go` supplies source-business-input preconditions, not SinkConfig validation. These paths do not widen the domain to startup validation or lifecycle reconciliation. |
| Delivery to cursor | `internal/application/events/emitter.go`, `internal/infra/state/machine_technical_updates.go`, `internal/infra/state/batch.go`, `internal/query/sink.go`: trace publication, `EventsSinkUpdate` and named cursor/status writes and reads. Distinguish proposal acceptance from completed apply and durable state. |
| Existing probes | `internal/application/events/*_test.go`, `tests/e2e/cluster/events_sinks*_test.go`: inspect the assertion actually reached and the chosen fixture, tags and dependencies. Emitter reopen within one process does not prove OS crash recovery. |

Broad events globs include manager and shutdown tests as counterevidence, not
authorization to repeat the concurrency audit. Likewise the technical-update
file contains other subsystems; only the event handoff belongs here.

### Per-sink acknowledgement

| Sink | Publication path and evidence required | Limits |
| --- | --- | --- |
| HTTP (default build) | `HTTPSink.Publish` serializes and POSTs each event; `post` accepts 2xx from the configured endpoint only; the client follows no redirect and reports every 3xx as a failure. Inspect every response and the matching body, `X-Event-Version`, `X-Audit-Sequence` and configured endpoint. | An earlier POST may succeed before a later one fails; 2xx does not prove receiver business processing. Optional HMAC binds the transmitted body; credential storage, redaction and trust policy are excluded. |
| NATS (`nats`) | `NATSSink.Publish` waits on JetStream `Publish` for each serialized event. Inspect JetStream acknowledgement and the configured `{topic}.audit` subject. | A broker acknowledgement is not consumer acknowledgement. Do not require dedup headers or exactly-once delivery without a repository contract. |
| Kafka (`kafka`) | `KafkaSink.Publish` submits through an async producer, then awaits each per-message delivery channel; `dispatchDeliveries` correlates Successes/Errors through message metadata. Inspect effective Sarama acknowledgement and record size settings, plus the topic record-batch limit. Verify that a message over the default producer limit is rejected at the default and acknowledged with a larger configured limit on a topic that accepts it. | Input-channel acceptance alone is not success. A nil result does not promise downstream consumption or all-replica durability. Ledger uses the constant record key `ledger` and the `event_version` header. |
| ClickHouse (`clickhouse`) | `PrepareBatch`, per-event projection/`Append`, then `Send`. Inspect the pinned driver and effective settings before deciding what successful Send acknowledges. | Prepared/appended rows are not completion. `ReplacingMergeTree` deduplicates by `audit_sequence` within the stream table eventually; use `FINAL` or grouping for exact counts. |
| Databricks (`databricks`) | Build one parameterized multi-row INSERT of the audit envelopes; await `ExecContext` through the pinned SQL Warehouse driver. | Do not assume transaction/rollback guarantees, ClickHouse replacement semantics or exactly-once inserts. Configuration-only tests cannot prove remote completion. |

No finding may promote local enqueue, notification, error-status clearing or a
cursor proposal into stronger acknowledgement than the selected transport
actually provides. If stronger durability is a desired feature absent from the
current contract, record the unmet proof as a question.

Startup status is a separate observation from delivery acknowledgement. The
manager proposes an error for failed construction or emitter startup, unless a
prior delivery error is still authoritative. It waits for an empty Raft update
to apply before reading status so accepted delivery and startup errors cannot
remain hidden behind that read. After a successful start it clears only an
observed startup error, before the emitter can publish.
An unchanged retry must not repeatedly propose the same message. A configured
sink with cursor zero and no error is pending; a delivery error from a prior
emitter must remain until successful publication. Trace the persisted status,
read API, CLI and Operator views before calling the sink healthy. A nonzero
cursor records audit scan progress. Filtered entries alone can advance it.

### Cursor and partial effects

`processAuditBatch` scans after its audit cursor. If the scan contains selected
entries, `publishBatch` waits for the entire selected batch before proposing the
last scanned audit sequence with `ClearError`. This includes filtered entries
in the scanned interval. A scan containing only filtered entries can propose
progress without publishing. The apply handler commits the named cursor and
status through the main-store write session. Trace the proposed and applied
values separately.

Record residual state at each failure point. If publication fails after an
accepted prefix, those external effects may remain while the pending selected
batch is unacknowledged by the cursor. If publication succeeds but the cursor
outcome is failed or unknown, the external effects remain and later attempts can
redeliver. Error reports are best-effort and deduplicated. Neither a stale error
nor its absence certifies the cursor or the remote effect. Multiple ambiguous
attempts may produce repeated duplicates: there is no unconditional one-batch
duplicate-count bound or atomic transaction between a sink and Raft.

## Ownership and deduplication

For RC.7 ClickHouse, inspect the JSON in `data`. Use `FINAL` or group by
`audit_sequence` when counting logical entries after replay. The default table
is `ledger_audit_events`. Databricks writes the same envelope JSON and binds the
audit sequence as decimal text for casting to `DECIMAL(20,0)`. Compare each
output to its representation and retain exact numeric values without
intermediate floating-point conversion.

`TestClickHousePublishExactAmounts` captures the Publish/native-driver boundary.
`TestClickHouseSinkIntegration_ExactAmountsAndCursorRecovery` covers exact JSON
amounts, rejection and replay with a real ClickHouse server. Its proposer fixture
applies cursor updates directly. This proves neither Raft consensus nor
process-crash recovery.

The [existing-table migration](../../ops/clickhouse-account-metadata.md),
its [SQL](../../ops/clickhouse-account-metadata.sql) and the
`scripts/clickhouse-account-metadata` converter apply to legacy ClickHouse
tables with typed JSON subcolumns. Verify row preservation, conversion failure
and exact `UInt256` values separately from RC.7 delivery.

Attribute a symptom to the mechanism and required correction, not every domain
whose files it touches. Keep one logical root cause across formats, sinks and
repeated runs, with the additional affected surfaces as evidence.

| Neighbor or workstream | Boundary |
| --- | --- |
| `accounting-invariants` | Owns balancing, amounts and business outcomes. This domain checks faithful representation of already committed outcomes, not whether the original transaction was correct. |
| `persistence-restore-replay` | Owns storage, snapshots, archive retention and cross-cluster restore/reconstruction, including sink-cursor restore policy. Here the boundary is external delivery versus its cursor handoff; inspect persistence only to locate the actual handoff. |
| `idempotency-retries-partial-failures` | Owns API keys, generic attempt identity, shared technical submitter and retry policy. Here partial batches and uncertain ACKs are examined only for concrete sink completion and cursor effects. Allowed redelivery is not an idempotency defect. |
| `concurrency-lifecycle-shutdown` | Owns goroutine/resource lifetime, cancellation, generation fencing, sink replacement, Stop/Close, and stale proposals across leadership loss. Kafka delivery correlation in an active sink belongs here only when independent of those lifecycle mechanisms. |
| `api-boundary-contracts` | Owns HTTP/gRPC/CLI adaptation and shared output codecs. A shared LedgerLog JSON defect remains one API-rooted issue; event-specific envelope, projection, routing and sink insertion are owned here. |
| `configuration-startup-contracts` | Owns source precedence, startup validation, defaults and consumer wiring. Establish the selected sink settings as preconditions; do not repeat a parameter defect as delivery failure. |
| `operator-reconciliation-durability` | Owns CR-to-Ledger sink reconciliation, ownership and repeated external configuration effects. The event path starts with the configured sink. |
| `raft-membership-leadership`, `process-boundary-recovery` | Own consensus/leadership safety and real process death/re-exec. Reading the replicated cursor establishes delivery recovery position, not those broader guarantees. |
| `read-consistency-projections`, `test-reachability-enforcement` | Own generic scan/query consistency, index/GC projections, and repository test collection/enforcement. Use their mechanisms as context without a new general scan, event-GC or CI campaign. |
| Parallel `mirror-ingestion-contracts` | Owns source fetching, v2 translation/CEL, MirrorIngest and source-log continuity. This domain begins at committed logs; a mirror-generated committed log is tested here only as an event input. |
| Parallel `authentication-authorization-boundaries` and EN-1632 | Authentication, authorization, secrets, sink/mirror credential reads, redaction, rotation and storage are excluded. Synthetic signing bytes can be inspected for payload fidelity without reopening credential exposure. |

## Discovery snapshot and refresh

Snapshot: 2026-09-10, `release/v3.0` base
`f76499637a5af0d92a2cfabbdacf8247256fa4bb`. No equivalent manifest was present;
API, configuration and operator domains already existed. The mirror and
authentication domains were being prepared independently. Refresh PR/ticket
state, manifests and available qualified results in trusted outer preparation
before a later audit; this list is not a permanent status assertion.

- EN-1632 and EN-1634 were in review; [PR #1963](https://github.com/formancehq/ledger/pull/1963)
  and [PR #1970](https://github.com/formancehq/ledger/pull/1970) were open.
  EN-1796 was cancelled. Exclude this credential/read-view campaign.
- EN-1318 / [PR #1934](https://github.com/formancehq/ledger/pull/1934) was merged:
  startup retry and constructor cleanup are existing protections, owned by
  lifecycle/retry domains.
- EN-1285 / [PR #1552](https://github.com/formancehq/ledger/pull/1552) was merged:
  ClickHouse replacement semantics already address ordinary redelivery counts.
- [EN-636](https://formance-team.atlassian.net/browse/EN-636) was in progress:
  testing whether network or pod failures can lose Ledger events. Its broad
  description is not a native manifest or a confirmed root cause; check its
  current results before a later delivery campaign and route process/lifecycle
  mechanisms to their owning domains.
- [PR #1844](https://github.com/formancehq/ledger/pull/1844) was open for operator
  NATS sink reconciliation; do not duplicate its control-plane work.
- EN-1790 / [PR #1947](https://github.com/formancehq/ledger/pull/1947) was merged:
  use the current LedgerLog JSON representation rather than the old wrapper.
- The filtered-entry failure regression in
  `emitter_integration_test.go` and technical-proposal retry/buffer tests must
  be inspected before alleging a previously unguarded cursor skip or retry.

## Permitted diagnostics and limits

The manifest suggests focused existing tests for a separately authorized audit.
Run them under the repository-pinned Nix tooling and native validation/cache
policy, with isolated test stores, local receivers and deterministic failure
barriers. Do not mutate live brokers, warehouses, deployment configuration or
real credentials. A new reproducer is a later engineering task; a read-only
provider may describe one or use permitted temporary diagnostics without
changing tracked content.

NATS tests use an embedded server. Kafka and ClickHouse tags register Docker
setup in package `TestMain`, even for narrow selectors. Databricks currently has
configuration, local publication and cursor-failure tests. Remote warehouse acknowledgement requires a separate integration test.
Any future credentialed warehouse test needs separate authorization. List tests
actually selected, skipped setup and unavailable remote evidence; never label
an untagged root build as optional-sink delivery verification. Synthetic driver
responses prove local error propagation only, not the actual remote ACK contract.

For this manifest-only change, validate JSON shape with the existing launcher
predicate and verify every scope glob/document path, without invoking a real
provider. Run canonical baseline and exact-base PR checks. Those checks validate
the artifact and repository candidate; they are not an event-system audit.
