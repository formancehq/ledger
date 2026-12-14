package wal

import (
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
)

//go:generate mockgen -write_source_comment=false -write_package_comment=false -source wal.go -destination wal_generated.go -typed -package wal . WAL
type WAL interface {
	raft.Storage
	// Snapshot writes can return ErrWALDirectoryMissing. That error is
	// terminal: the caller must stop the node rather than retry.
	// A nil configuration carries forward the durable ConfState.
	CreateSnapshot(i uint64, r *raftpb.ConfState, data []byte) error
	UpdateSnapshotConfState(cs *raftpb.ConfState) error
	UpdateSnapshotConfStateAt(cs *raftpb.ConfState, index uint64) error
	RecoverConfState() error
	Compact(u uint64) error
	Append(state *raftpb.HardState, entries []*raftpb.Entry) error
	// AppendCommitted saves newly committed membership with the same HardState
	// record as the commit index. Append alone writes entries and HardState.
	AppendCommitted(state *raftpb.HardState, entries []*raftpb.Entry) error
	// HasPendingConfState reports durable membership that Raft has yet to apply.
	HasPendingConfState() bool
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
