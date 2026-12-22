package wal

import (
	"bytes"
	"fmt"
	"slices"

	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/infra/membership"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/walmembershippb"
)

// Ledger uses this prefix to identify its routing payload within Snapshot.Data.
const snapshotRoutesPrefix = "ledger-peer-routes\x00"

func EncodeSnapshotRoutes(routes []*raftcmdpb.PeerAddress) ([]byte, error) {
	return proto.MarshalOptions{}.MarshalAppend([]byte(snapshotRoutesPrefix), &walmembershippb.SnapshotRoutes{Peers: routes})
}

func decodeSnapshotRoutes(snap *raftpb.Snapshot) ([]*raftcmdpb.PeerAddress, error) {
	payload, ok := bytes.CutPrefix(snap.GetData(), []byte(snapshotRoutesPrefix))
	if !ok {
		return nil, nil
	}
	routes := &walmembershippb.SnapshotRoutes{}
	if err := proto.Unmarshal(payload, routes); err != nil {
		return nil, fmt.Errorf("decoding snapshot routes: %w", err)
	}
	if err := validatePeerRoutes(snap.GetMetadata().GetConfState(), routes.GetPeers()); err != nil {
		return nil, err
	}

	return routes.GetPeers(), nil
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
