# Storage

The persistence layer (`internal/storage/dal`, `internal/storage/wal`, `internal/storage/spool`, `internal/storage/pebblecfg`). One Pebble database backs the main store (WAL enabled); separate Pebble databases back the read and usage stores (WAL disabled,
rebuildable projections). The spool sits between Raft commit and FSM apply.

The [main-store key map](storage-drivers.md#key-schema) separates the bucket
zone (`0x09`) from `ZoneClusterRetained` (`0x06`, governance and allocation state), `ZoneClusterTransient` (`0x07`, backup jobs), and
`ZoneClusterPersistent` (`0x08`, durable cluster-local identity, topology,
applied index and Bloom blocks). Cross-cluster restore clears the transient and persistent
zones and re-seeds the persistent zone for the destination; ordinary restart and
in-cluster snapshot installation retain it. See the [restore classification](../backup/README.md#global-key-lifetimes).

## Documents

| Document | Description |
|----------|-------------|
| [storage.md](storage.md) | WAL replacement after received snapshots, Raft apply-ack compaction boundary, runtime stores, persistence, and crash recovery. |
| [control-state.md](control-state.md) | Schema-5 signing boundary, historical schema-3 migration, unified flag-derived configuration, separate capability activation, backup compatibility and rollback. |
| [follower-sync.md](follower-sync.md) | Checkpoint streaming, session lifetime, SHA-256 verification, retries, and WAL reclamation after snapshot install. |
| [storage-drivers.md](storage-drivers.md) | Pebble storage driver characteristics, configuration, and write session ownership. |
| [SST prehash](storage-drivers.md#sst-prehash-for-backups) | Background SHA-256 of completed Pebble tables for backup preparation. |
| [spool.md](spool.md) | Committed entry buffer between Raft and FSM synchronization. |
| [range-bounds.md](range-bounds.md) | Exclusive upper bounds on sequence-keyed prefix scans, and the `+1` overflow guards that go with them. |

## Related

- [Consensus](../consensus/) — Raft layer that writes the WAL and consumes the spool.
- [FSM](../fsm/) — apply path that turns committed entries into Pebble writes.
- [Attributes](../attributes/) — caches in front of the Pebble main store.
