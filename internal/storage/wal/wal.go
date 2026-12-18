package wal

import (
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

//go:generate mockgen -write_source_comment=false -write_package_comment=false -source wal.go -destination wal_generated.go -typed -package wal . WAL
type WAL interface {
	raft.Storage
	// CreateSnapshot, UpdateSnapshotConfState and ApplySnapshot persist a
	// snapshot file, so each can return ErrWALDirectoryMissing. That one is
	// terminal: the caller must stop the node rather than retry.
	// A nil configuration carries forward the live ConfState once the
	// snapshot index covers it.
	CreateSnapshot(i uint64, r *raftpb.ConfState, data []byte) error
	// SnapshotForRaft returns ErrSnapshotTemporarilyUnavailable until the
	// snapshot index covers the configuration sent to peers.
	SnapshotForRaft() (*raftpb.Snapshot, error)
	// UpdateSnapshotConfState persists an unlogged emergency configuration.
	UpdateSnapshotConfState(cs *raftpb.ConfState) error
	// VerifyAppliedConfState checks live Raft against durable membership coverage.
	VerifyAppliedConfState(cs *raftpb.ConfState, index uint64) error
	// MembershipIndex is the index covered by the configuration in InitialState.
	MembershipIndex() uint64
	Compact(u uint64) error
	Append(state *raftpb.HardState, entries []*raftpb.Entry) error
	// ApplySnapshot replaces the log with a received snapshot, its HardState,
	// and the entries from the same Ready that follow it.
	ApplySnapshot(snapshot *raftpb.Snapshot, hardState *raftpb.HardState, suffix []*raftpb.Entry) error
	Close() error
	// MarkClusterJoined creates the CLUSTER_JOINED marker in the WAL data
	// directory. The marker proves this node has been accepted by the
	// cluster — it is consumed by the operator's StatefulSet entrypoint to
	// decide whether a non-zero pod must restart with --join (when the
	// marker is absent) or as a pure restart (when present). It is written
	// after the initial bootstrap snapshot lands for pod-0, and after the
	// leader accepts the JoinAsLearner RPC for the other pods.
	MarkClusterJoined() error
}
