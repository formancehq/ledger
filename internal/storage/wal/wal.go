package wal

import (
	"errors"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"

	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// ErrWALDirectoryMissing reports that the configured path no longer contains
// the active WAL segment directory opened by this process.
var ErrWALDirectoryMissing = errors.New("WAL directory is missing")

// ErrWALSnapshotPersistence reports an uncertain snapshot write. The WAL
// refuses further mutations until restart and recovery.
var ErrWALSnapshotPersistence = errors.New("WAL snapshot persistence failed")

//go:generate mockgen -write_source_comment=false -write_package_comment=false -source wal.go -destination wal_generated.go -typed -package wal . WAL
type WAL interface {
	raft.Storage
	// ErrWALDirectoryMissing and ErrWALSnapshotPersistence are terminal.
	// The caller must stop the node and recover on restart.
	// A nil configuration carries forward the live ConfState once the
	// snapshot index covers it.
	// A nil peer list carries forward the durable peer routes.
	CreateSnapshot(i uint64, r *raftpb.ConfState, peers []*raftcmdpb.PeerAddress) error
	SnapshotMetadata() *raftpb.SnapshotMetadata
	PeerRoutes() []*raftcmdpb.PeerAddress
	PendingForcedRemovals() []*raftcmdpb.RemovedMemberEntry
	IsRemoved(nodeID uint64, instanceID []byte) (bool, error)
	// PersistForcedConfState persists an emergency configuration and the retired
	// incarnation without adding a Raft log entry.
	PersistForcedConfState(cs *raftpb.ConfState, retired *raftcmdpb.RemovedMemberEntry) error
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
