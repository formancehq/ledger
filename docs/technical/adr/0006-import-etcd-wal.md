# 0006 — Import etcd’s WAL implementation

**Status** — Accepted (2026-12-16).

## Context and requirements

Ledger uses etcd’s write-ahead log (WAL) to persist Raft state. Two recovery
changes motivate maintaining the WAL implementation locally.

1. **Replay must preserve Raft log truncation across restarts.** When a newer
   leader overwrites a suffix at or below the opening snapshot index, replay
   can skip the overwriting entry and the truncation it implies. An older
   entry above the snapshot index can then reappear. The WAL reader has the
   ordered entry and snapshot records it needs to reconstruct the surviving
   suffix. [Upstream replay fix](https://github.com/etcd-io/etcd/pull/22443)
2. **Recovery must pair a durable Raft commit with the membership it covers.**
   When the commit and the corresponding `ConfState` are published through
   separate durable writes, a crash between those writes can leave recovery
   with a newer commit and an older configuration. Ledger publishes the
   `HardState`, `ConfState`, and membership coverage index in one typed WAL
   record for ordinary membership changes. A forced removal uses the same
   local record without HardState, leaving the Raft commit intact.
   [Ledger membership durability change](https://github.com/formancehq/ledger/pull/2800)

## Decision

Import the small `server/storage/wal` package from etcd into Ledger as a
pinned copy. Keep upstream framing, checksums, tests, and Apache-2.0
attribution. The package is small enough to review when updating the upstream
base. Keeping the dependency as-is would tie the replay correction to an
upstream release. A wrapper sees the result after the WAL has interpreted the
record order. The local package also lets Ledger publish the combined membership record
and synchronize it even when the Raft Ready only advances the commit.

The initial import uses `server/v3.7.5` and preserves its on-disk record format.
It also carries the Ledger fix that preserves errors from syncing the WAL’s
parent directory during creation. The replay truncation correction and
membership recovery are tracked separately from the import.
[WAL import PR](https://github.com/formancehq/ledger/pull/2806)

## Consequences

Ledger owns the diff against the pinned upstream source and must review
upstream WAL fixes when updating it. Keep the upstream version and local
adaptations in the [import README](../../../internal/storage/wal/etcdwal/README.md).
Run both the imported suite and Ledger’s WAL tests on updates. The replay
change needs a regression that opens at a snapshot after an overwritten
suffix. The membership change needs coverage for torn records, segment
rotation, and recovery after snapshot installation.
