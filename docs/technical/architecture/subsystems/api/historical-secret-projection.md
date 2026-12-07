# Historical secret projection

Public `GetLog`, `ListLogs`, `GetAuditEntry`, and `ListAuditEntries` results pass
through a detached sensitive-field projection at the controller read boundary.
This covers local and forwarded gRPC reads, live and checkpoint reads, and the
HTTP routes that consume the same controller. The projection descends into
serialized audit orders and signed request batches, where protobuf field
annotations cannot reach nested bytes. Unknown protobuf fields are removed
because their confidentiality is not known. URLs and DSNs use registered
format-specific redactors. Global `ListLogs` includes system payload variants
that may carry sensitive configuration; its projection also removes unknown fields
that could contain credentials from a newer schema.

If a stored serialized order or signed batch cannot be decoded or safely
encoded for projection, the public response omits those opaque bytes (and the
signature for an omitted batch). The stored audit record remains unchanged.

Response signatures are added to `Apply` response logs after storage, so
historical `GetLog` and `ListLogs` reads do not contain signed log payloads.

The persisted audit chain, system logs, accepted orders, hashes, checker input,
and restore data retain their original bytes. A projected credential-bearing
audit order is no longer a hash preimage. When a signed batch changes, its
signature bytes are omitted because they cannot verify the projected payload.
Entries without sensitive fields or unknown protobuf fields keep their original
serialized order and signed payload bytes. Unknown fields are removed even
when no annotated credential is present; this can also rewrite evidence bytes
and cause signature omission. Public audit reads do not provide the original
signed evidence for projected credential-bearing entries. A client cannot
verify those entries through the public API; verification requires access to
the original stored audit record, for which no public evidence-export endpoint
is available.

This is a response-only RC behavior change. Protobuf field numbers, wire types,
persisted formats, Raft entries, snapshot and backup formats, and service
protocol revision remain unchanged. Rolling upgrades require no data migration;
older servers may still return unredacted historical responses until replaced.
