package wal

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"
)

func TestRecoverConfStatePreservesUnloggedRemoval(t *testing.T) {
	t.Parallel()
	for _, lostFile := range []bool{false, true} {
		name := "snapshot file"
		if lostFile {
			name = "snapshot record fallback"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			path := t.TempDir()
			logger := logging.Testing()
			w, err := New(path, logger, noop.Meter{})
			require.NoError(t, err)
			require.NoError(t, w.CreateSnapshot(0, &raftpb.ConfState{Voters: []uint64{1, 2}}, nil))
			added := membershipLogEntry(t, 1, raftpb.ConfChangeAddNode, 3)
			require.NoError(t, w.Append(&raftpb.HardState{Term: new(uint64(1)), Commit: new(uint64(1))}, []*raftpb.Entry{added}))
			require.NoError(t, w.UpdateSnapshotConfStateAt(&raftpb.ConfState{Voters: []uint64{1, 2, 3}}, 1))
			require.NoError(t, w.UpdateSnapshotConfState(&raftpb.ConfState{Voters: []uint64{1, 2}}))

			// A maintenance snapshot may lag the ConfState update. Its
			// authority must still cover the entry that first added 3.
			snap, err := w.Snapshot()
			require.NoError(t, err)
			require.Zero(t, snap.GetMetadata().GetIndex())
			require.Empty(t, snap.ProtoReflect().GetUnknown())

			learner := membershipLogEntry(t, 2, raftpb.ConfChangeAddLearnerNode, 4)
			uncommitted := membershipLogEntry(t, 3, raftpb.ConfChangeAddNode, 5)
			require.NoError(t, w.Append(&raftpb.HardState{Term: new(uint64(1)), Commit: new(uint64(2))}, []*raftpb.Entry{learner, uncommitted}))
			require.NoError(t, w.Close())
			if lostFile {
				require.NoError(t, os.Remove(filepath.Join(path, snapDir, snapFileName(0, 0))))
			}

			reopened, err := New(path, logger, noop.Meter{})
			require.NoError(t, err)
			require.NoError(t, reopened.RecoverConfState())
			_, cs, err := reopened.InitialState()
			require.NoError(t, err)
			require.Equal(t, []uint64{1, 2}, cs.GetVoters(), "replaying the older add would resurrect voter 3")
			require.Equal(t, []uint64{4}, cs.GetLearners())
			require.Equal(t, uint64(2), *reopened.confStateIndex)
			require.NoError(t, reopened.Close())

			reopened, err = New(path, logger, noop.Meter{})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, reopened.Close()) })
			require.Equal(t, uint64(2), *reopened.confStateIndex)
			require.NoError(t, reopened.RecoverConfState())
			_, retained, err := reopened.InitialState()
			require.NoError(t, err)
			require.Equal(t, cs.GetVoters(), retained.GetVoters())
			require.Equal(t, cs.GetLearners(), retained.GetLearners())
		})
	}
}

func TestRecoverLegacyConfStateUsesSavedConfiguration(t *testing.T) {
	t.Parallel()
	w, err := New(t.TempDir(), logging.Testing(), noop.Meter{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, w.Close()) })
	require.NoError(t, w.CreateSnapshot(0, &raftpb.ConfState{Voters: []uint64{1}}, nil))
	entry := membershipLogEntry(t, 1, raftpb.ConfChangeAddNode, 2)
	require.NoError(t, w.Append(&raftpb.HardState{Term: new(uint64(1)), Commit: new(uint64(1))}, []*raftpb.Entry{entry}))
	// The saved legacy configuration already accounts for this entry and
	// a later unlogged removal. A snapshot index of zero cannot tell them apart.
	w.confStateIndex = nil
	require.NoError(t, w.RecoverConfState())
	require.Equal(t, uint64(1), *w.confStateIndex)
	_, cs, err := w.InitialState()
	require.NoError(t, err)
	require.Equal(t, []uint64{1}, cs.GetVoters())
}

func membershipLogEntry(t *testing.T, index uint64, kind raftpb.ConfChangeType, id uint64) *raftpb.Entry {
	t.Helper()
	payload, err := proto.Marshal(&raftpb.ConfChangeV2{Changes: []*raftpb.ConfChangeSingle{{Type: new(kind), NodeId: new(id)}}})
	require.NoError(t, err)

	return &raftpb.Entry{Index: new(index), Term: new(uint64(1)), Type: new(raftpb.EntryConfChangeV2), Data: payload}
}
