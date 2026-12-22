package wal

import (
	"fmt"
	"slices"

	"go.etcd.io/raft/v3/raftpb"

	"github.com/formancehq/ledger/v3/internal/infra/membership"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/walmembershippb"
	wal "github.com/formancehq/ledger/v3/internal/storage/wal/etcdwal"
)

func raftSnapshotFromRecord(record *walmembershippb.SnapshotRecord) (*raftpb.Snapshot, error) {
	data, err := wal.EncodeSnapshotRoutes(record.GetRoutes())
	if err != nil {
		return nil, fmt.Errorf("encoding routes from WAL snapshot: %w", err)
	}

	return &raftpb.Snapshot{
		Metadata: &raftpb.SnapshotMetadata{
			Index: record.Index, Term: record.Term, ConfState: record.GetConfState(),
		},
		Data: data,
	}, nil
}

func decodeSnapshotRoutes(snap *raftpb.Snapshot) (*walmembershippb.SnapshotRoutes, error) {
	routes, err := wal.DecodeSnapshotRoutes(snap.GetData())
	if err != nil {
		return nil, err
	}
	if err := validatePeerRoutes(snap.GetMetadata().GetConfState(), routes.GetPeers()); err != nil {
		return nil, err
	}

	return routes, nil
}

func snapshotRecord(snap *raftpb.Snapshot, routes *walmembershippb.SnapshotRoutes) *walmembershippb.SnapshotRecord {
	meta := snap.GetMetadata()

	return &walmembershippb.SnapshotRecord{
		Index: meta.Index, Term: meta.Term, ConfState: meta.GetConfState(), Routes: routes,
	}
}

func validatePeerRoutes(cs *raftpb.ConfState, peers []*raftcmdpb.PeerAddress) error {
	var previous uint64
	for _, peer := range peers {
		id := peer.GetNodeId()
		if id <= previous || !confStateHasPeer(cs, id) {
			return fmt.Errorf("invalid or duplicate route for Raft member %d", id)
		}
		if err := membership.ValidateInstanceID(peer.GetInstanceId()); err != nil {
			return fmt.Errorf("invalid identity for route to Raft member %d: %w", id, err)
		}
		if err := membership.ValidateCapabilities(peer.GetCapabilities()); err != nil {
			return fmt.Errorf("invalid capabilities for route to Raft member %d: %w", id, err)
		}
		previous = id
	}

	return nil
}

func confStateHasPeer(cs *raftpb.ConfState, id uint64) bool {
	return slices.Contains(cs.GetVoters(), id) || slices.Contains(cs.GetVotersOutgoing(), id) ||
		slices.Contains(cs.GetLearners(), id) || slices.Contains(cs.GetLearnersNext(), id)
}
