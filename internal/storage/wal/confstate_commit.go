package wal

import (
	"cmp"
	"fmt"
	"slices"

	"go.etcd.io/raft/v3/confchange"
	"go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
	"google.golang.org/protobuf/proto"
)

// membershipAtCommit computes the configuration of the newly committed suffix
// using the same config transitions as RawNode.ApplyConfChange. The live Raft
// tracker and its replication progress stay owned by the orchestrator.
func membershipAtCommit(cs *raftpb.ConfState, entries []*raftpb.Entry, after, through uint64) (*raftpb.ConfState, uint64, error) {
	if after >= through {
		return nil, 0, nil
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
			return replayConfState(cs, entries[start+i:], after, through)
		}
	}

	return nil, 0, nil
}

func replayConfState(cs *raftpb.ConfState, entries []*raftpb.Entry, after, through uint64) (*raftpb.ConfState, uint64, error) {
	progress := tracker.MakeProgressTracker(1, 0)
	cfg, peers, err := confchange.Restore(confchange.Changer{Tracker: progress}, raftpb.EnsureConfState(proto.CloneOf(cs)))
	if err != nil {
		return nil, 0, fmt.Errorf("restoring saved ConfState: %w", err)
	}
	progress.Config, progress.Progress = cfg, peers
	last := after
	for _, entry := range entries {
		if entry.GetIndex() <= after {
			continue
		}
		if entry.GetIndex() > through {
			break
		}
		change, err := decodeMembershipChange(entry)
		if err != nil {
			return nil, 0, fmt.Errorf("decoding membership entry %d: %w", entry.GetIndex(), err)
		}
		if change == nil {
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
			return nil, 0, fmt.Errorf("replaying membership entry %d: %w", entry.GetIndex(), err)
		}
		progress.Config, progress.Progress = cfg, peers
		last = entry.GetIndex()
	}

	return progress.ConfState(), last, nil
}

func decodeMembershipChange(entry *raftpb.Entry) (*raftpb.ConfChangeV2, error) {
	switch entry.GetType() {
	case raftpb.EntryConfChange:
		var cc raftpb.ConfChange
		if err := proto.Unmarshal(entry.GetData(), &cc); err != nil {
			return nil, err
		}

		return cc.AsV2(), nil
	case raftpb.EntryConfChangeV2:
		var cc raftpb.ConfChangeV2
		if err := proto.Unmarshal(entry.GetData(), &cc); err != nil {
			return nil, err
		}

		return &cc, nil
	default:
		return nil, nil
	}
}
