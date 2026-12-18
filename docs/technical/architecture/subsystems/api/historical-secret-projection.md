# Historical secret projection

Public audit reads return the typed `AuditEntryView`. A detail response
includes one summary per order with its zero-based position, stable order
type, optional ledger name and log sequence. The order type uses the same
tokens as the audit filter. An unrecognized or undecodable order is reported
as `unknown`. Log sequence zero means the order produced no committed log.
List responses include the order count and omit the per-order summaries.

Signed proposals expose the signing key ID. Serialized orders, signed request
payloads and signature bytes stay in the authoritative audit record. Hash and
hash-version fields identify the stored chain. Verification of original
signed evidence requires access to the stored audit record.

The controller projects before returning audit data to local and forwarded
gRPC callers, HTTP handlers, and readers of live or checkpoint state. The
audit envelope sent to event sinks uses the same view as the detail response.

Public `GetLog` and `ListLogs` return detached log projections. URLs and DSNs
use registered format-specific redactors. All historical projections remove
unknown protobuf fields. Apply response signatures are added after storage.

The view changes the public response types in RC.7 at service revision 40.
Regenerate the gRPC bindings and update JSON readers during the RC.7 cutover.
The projection leaves stored audit evidence, chain hashing, replay and
checkpoint restore unchanged.
