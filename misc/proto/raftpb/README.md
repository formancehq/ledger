# Upstream Raft schema

`raft.proto` is a verbatim copy of the `raftpb/raft.proto` file from
[etcd Raft v3.7.0](https://github.com/etcd-io/raft/blob/v3.7.0/raftpb/raft.proto).
It is licensed under [Apache 2.0](../../../internal/storage/wal/etcdwal/LICENSE).

Buf uses this source to resolve imports. Ledger generates its own membership
messages against the schema and uses `raftpb` from the pinned Go module for the
nested types. Update this copy when the upstream schema changes. `just
generate-proto` checks that the copy matches the Go module byte for byte.
