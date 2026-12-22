package wal

import (
	"cmp"
	"fmt"
	"slices"

	"go.etcd.io/raft/v3/confchange"
	"go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/infra/membership"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// membershipAtCommit computes the configuration of the newly committed suffix
// using the same config transitions as RawNode.ApplyConfChange. The live Raft
// tracker and its replication progress stay owned by the orchestrator.
func membershipAtCommit(cs *raftpb.ConfState, routes []*raftcmdpb.PeerAddress, removed removalHistory, entries []*raftpb.Entry, after, through uint64) (*raftpb.ConfState, []*raftcmdpb.PeerAddress, removalHistory, uint64, error) {
	if after >= through {
		return nil, nil, removalHistory{}, 0, nil
	}
	start, _ := slices.BinarySearchFunc(entries, after+1, func(entry *raftpb.Entry, index uint64) int {
		return cmp.Compare(entry.GetIndex(), index)
	})
	for i, entry := range entries[start:] {
		if entry.GetIndex() > through {
			break
		}
		switch entry.GetType() {
		case raftpb.EntryConfChange, raftpb.EntryConfChangeV2:
			return applyCommittedConfChanges(cs, routes, removed, entries[start+i:], through)
		}
	}

	return nil, nil, removalHistory{}, 0, nil
}

func applyCommittedConfChanges(cs *raftpb.ConfState, routes []*raftcmdpb.PeerAddress, removed removalHistory, entries []*raftpb.Entry, through uint64) (*raftpb.ConfState, []*raftcmdpb.PeerAddress, removalHistory, uint64, error) {
	progress := tracker.MakeProgressTracker(1, 0)
	cfg, peers, err := confchange.Restore(confchange.Changer{Tracker: progress}, raftpb.EnsureConfState(proto.CloneOf(cs)))
	if err != nil {
		return nil, nil, removalHistory{}, 0, fmt.Errorf("restoring saved ConfState: %w", err)
	}
	progress.Config, progress.Progress = cfg, peers
	byID := make(map[uint64]*raftcmdpb.PeerAddress, len(routes))
	for _, route := range routes {
		byID[route.GetNodeId()] = route
	}
	var retirements []*raftcmdpb.RemovedMemberEntry
	var last uint64
	for _, entry := range entries {
		if entry.GetIndex() > through {
			break
		}
		change, isMembership, err := membership.UnmarshalConfChangeV2(entry)
		if err != nil {
			return nil, nil, removalHistory{}, 0, fmt.Errorf("decoding membership entry %d: %w", entry.GetIndex(), err)
		}
		if !isMembership {
			continue
		}
		changer := confchange.Changer{Tracker: progress, LastIndex: entry.GetIndex()}
		switch autoLeave, joint := change.EnterJoint(); {
		case change.LeaveJoint():
			cfg, peers, err = changer.LeaveJoint()
		case joint:
			cfg, peers, err = changer.EnterJoint(autoLeave, change.GetChanges()...)
		default:
			cfg, peers, err = changer.Simple(change.GetChanges()...)
		}
		if err != nil {
			return nil, nil, removalHistory{}, 0, fmt.Errorf("replaying membership entry %d: %w", entry.GetIndex(), err)
		}
		progress.Config, progress.Progress = cfg, peers
		err = membership.WalkConfChangeContexts(change, func(kind raftpb.ConfChangeType, id uint64, ctx *membership.ConfChangeContext) error {
			switch kind {
			case raftpb.ConfChangeRemoveNode:
				if ctx != nil {
					retirements = append(retirements, &raftcmdpb.RemovedMemberEntry{
						NodeId: id, InstanceId: ctx.InstanceID, Reason: "consensus", Replicated: true,
					})
				}
			case raftpb.ConfChangeAddNode, raftpb.ConfChangeAddLearnerNode, raftpb.ConfChangeUpdateNode:
				if _, exists := peers[id]; ctx != nil && exists {
					byID[id] = &raftcmdpb.PeerAddress{
						NodeId: id, RaftAddress: ctx.RaftAddress, ServiceAddress: ctx.ServiceAddress,
						InstanceId: ctx.InstanceID, Capabilities: ctx.Capabilities,
					}
				}
			}

			return nil
		})
		if err != nil {
			return nil, nil, removalHistory{}, 0, err
		}
		for id := range byID {
			if _, exists := peers[id]; !exists {
				delete(byID, id)
			}
		}
		last = entry.GetIndex()
	}

	routes = make([]*raftcmdpb.PeerAddress, 0, len(byID))
	for _, route := range byID {
		routes = append(routes, route)
	}
	slices.SortFunc(routes, func(a, b *raftcmdpb.PeerAddress) int {
		return cmp.Compare(a.GetNodeId(), b.GetNodeId())
	})

	removed, err = removed.with(retirements)
	if err != nil {
		return nil, nil, removalHistory{}, 0, err
	}

	return progress.ConfState(), routes, removed, last, nil
}
