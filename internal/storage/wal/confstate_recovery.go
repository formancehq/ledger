package wal

import (
	"cmp"
	"errors"
	"fmt"
	"slices"

	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/confchange"
	"go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// The local snapshot file and its WAL record carry this extension. Strip it
// before exposing a raftpb.Snapshot to Raft or sending it to a peer.
const confStateIndexField protowire.Number = 100000

func putConfStateIndex(message proto.Message, index uint64) {
	reflect := message.ProtoReflect()
	data := protowire.AppendTag(reflect.GetUnknown(), confStateIndexField, protowire.VarintType)
	reflect.SetUnknown(protowire.AppendVarint(data, index))
}

func takeConfStateIndex(message proto.Message) (*uint64, error) {
	reflect := message.ProtoReflect()
	var (
		index *uint64
		other []byte
	)
	for data := reflect.GetUnknown(); len(data) > 0; {
		num, typ, size := protowire.ConsumeField(data)
		if size < 0 {
			return nil, protowire.ParseError(size)
		}
		if num == confStateIndexField {
			_, _, tagSize := protowire.ConsumeTag(data)
			value, valueSize := protowire.ConsumeVarint(data[tagSize:size])
			if typ != protowire.VarintType || valueSize < 0 || index != nil {
				return nil, errors.New("invalid local ConfState index field")
			}
			index = new(value)
		} else {
			other = append(other, data[:size]...)
		}
		data = data[size:]
	}
	reflect.SetUnknown(other)

	return index, nil
}

func (s *DefaultWAL) saveSnapshotFile(snap *raftpb.Snapshot, index uint64) error {
	file := &raftpb.Snapshot{Metadata: snap.GetMetadata(), Data: snap.GetData()}
	putConfStateIndex(file, index)

	return s.snapshotter.Save(file)
}

func snapshotRecord(snap *raftpb.Snapshot, index uint64) *walpb.Snapshot {
	record := &walpb.Snapshot{
		Index: new(snap.GetMetadata().GetIndex()), Term: new(snap.GetMetadata().GetTerm()),
		ConfState: snap.GetMetadata().GetConfState(),
	}
	putConfStateIndex(record, index)

	return record
}

// HardState records carry a local membership checkpoint as an unknown
// bytes field. Only the persisted copy contains it.
const committedMembershipField protowire.Number = 100000

type committedMembership struct {
	index uint64
	state *raftpb.ConfState
	field []byte
}

func newCommittedMembership(index uint64, state *raftpb.ConfState) (*committedMembership, error) {
	record := &walpb.Snapshot{Index: new(index), ConfState: state}
	payload, err := proto.Marshal(record)
	if err != nil {
		return nil, err
	}
	field := protowire.AppendTag(nil, committedMembershipField, protowire.BytesType)
	field = protowire.AppendBytes(field, payload)

	return &committedMembership{index: index, state: state, field: field}, nil
}

func encodeCommittedMembership(state *raftpb.HardState, membership *committedMembership) *raftpb.HardState {
	if membership == nil {
		return state
	}
	persisted := proto.CloneOf(state)
	fields := persisted.ProtoReflect().GetUnknown()
	persisted.ProtoReflect().SetUnknown(append(fields, membership.field...))

	return persisted
}

func takeCommittedMembership(state *raftpb.HardState) (*committedMembership, error) {
	message := state.ProtoReflect()
	var membership *committedMembership
	var other []byte
	for fields := message.GetUnknown(); len(fields) != 0; {
		number, kind, size := protowire.ConsumeField(fields)
		if size < 0 {
			return nil, protowire.ParseError(size)
		}
		if number == committedMembershipField {
			_, _, tagSize := protowire.ConsumeTag(fields)
			payload, payloadSize := protowire.ConsumeBytes(fields[tagSize:size])
			if kind != protowire.BytesType || payloadSize < 0 || membership != nil {
				return nil, errors.New("invalid WAL HardState membership field")
			}
			var record walpb.Snapshot
			if err := proto.Unmarshal(payload, &record); err != nil {
				return nil, fmt.Errorf("decoding WAL HardState membership: %w", err)
			}
			if record.Index == nil || record.GetConfState() == nil || record.GetIndex() > state.GetCommit() {
				return nil, errors.New("invalid membership checkpoint in WAL HardState")
			}
			membership = &committedMembership{
				index: record.GetIndex(), state: record.GetConfState(), field: fields[:size:size],
			}
		} else {
			other = append(other, fields[:size]...)
		}
		fields = fields[size:]
	}
	message.SetUnknown(other)

	return membership, nil
}

func membershipAtCommit(cs *raftpb.ConfState, entries []*raftpb.Entry, after, through uint64) (*committedMembership, error) {
	start, _ := slices.BinarySearchFunc(entries, after+1, func(entry *raftpb.Entry, index uint64) int {
		return cmp.Compare(entry.GetIndex(), index)
	})
	for i := start; i < len(entries) && entries[i].GetIndex() <= through; i++ {
		switch entries[i].GetType() {
		case raftpb.EntryConfChange, raftpb.EntryConfChangeV2:
			recovered, index, err := replayConfState(cs, entries[i:], after, through)
			if err != nil {
				return nil, err
			}

			return newCommittedMembership(index, recovered)
		default:
		}
	}

	return nil, nil
}

// RecoverConfState applies committed membership entries beyond the local
// snapshot's membership index before the node constructs RawNode or replays
// the FSM. The emergency force-removal intent is repaired against the saved
// ConfState first, because it identifies a local mutation outside the log.
func (s *DefaultWAL) RecoverConfState() error {
	s.walWriteMu.Lock()
	defer s.walWriteMu.Unlock()

	s.mu.RLock()
	index := s.confStateIndex
	commit := s.hardState.GetCommit()
	snapIndex := s.snapshot.GetMetadata().GetIndex()
	cs := s.snapshot.GetMetadata().GetConfState()
	entries := s.entries
	s.mu.RUnlock()

	if index == nil {
		// Legacy snapshots can contain membership newer than their snapshot
		// index. Their historical suffix cannot be replayed safely without
		// knowing which changes the saved ConfState already incorporates.
		if len(cs.GetVoters()) == 0 {
			return nil
		}
		baseline := max(commit, snapIndex)

		return s.updateSnapshotConfState(cs, &baseline)
	}
	if *index < snapIndex || *index > max(commit, snapIndex) {
		return fmt.Errorf("ConfState index %d outside durable range [%d, %d]", *index, snapIndex, max(commit, snapIndex))
	}
	if *index >= commit {
		return nil
	}

	recovered, last, err := replayConfState(cs, entries, *index, commit)
	if err != nil {
		return err
	}
	if last == *index {
		return nil
	}

	return s.updateSnapshotConfState(recovered, &last)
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
