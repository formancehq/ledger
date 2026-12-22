package wal

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"

	wal "github.com/formancehq/ledger/v3/internal/storage/wal/etcdwal"
)

func TestReceivedSnapshotReplacementSurvivesSegmentRollover(t *testing.T) {
	dir := t.TempDir()
	w := newTestWALAt(t, dir)
	cs := &raftpb.ConfState{Voters: []uint64{1, 2, 3}}
	require.NoError(t, w.Append(hs(3, 1, 1), []*raftpb.Entry{ent(1, 3, nil)}))
	require.NoError(t, w.ApplySnapshot(&raftpb.Snapshot{Metadata: snapshotMeta(1, 3, cs)}, nil, nil))

	// A full-segment entry forces etcd WAL to consume its preallocated .tmp file.
	data := make([]byte, wal.SegmentSizeBytes)
	require.NoError(t, w.Append(hs(4, 1, 2), []*raftpb.Entry{ent(2, 4, data)}))
	require.GreaterOrEqual(t, countWALFiles(t, w.etcdWalDir), 2)
	require.NoError(t, w.Close())

	restarted := newTestWALAt(t, dir)
	state, _, err := restarted.InitialState()
	require.NoError(t, err)
	require.Equal(t, uint64(2), state.GetCommit())
	last, err := restarted.LastIndex()
	require.NoError(t, err)
	require.Equal(t, uint64(2), last)
	entries, err := restarted.Entries(2, 3, 0)
	require.NoError(t, err)
	require.Equal(t, data, entries[0].GetData())
}

func TestReceivedSnapshotWALReplacementCrashStates(t *testing.T) {
	for _, stage := range []string{
		"before candidate publication",
		"replacement prepared",
		"old directory retired",
		"candidate lost after retire",
		"new directory published",
	} {
		t.Run(stage, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestWALReplacementCrashChild$") // #nosec G702 -- Re-executes this test binary with a fixed selector.
			child.Env = append(os.Environ(), "LEDGER_WAL_CRASH_STAGE="+stage, "LEDGER_WAL_CRASH_DIR="+dir)
			output, err := child.CombinedOutput()
			require.NoError(t, err, string(output))

			restarted := newTestWALAt(t, dir)
			state, cs, err := restarted.InitialState()
			require.NoError(t, err)
			covered := restarted.MembershipIndex()
			require.Equal(t, uint64(6), state.GetTerm())
			require.Equal(t, uint64(2), state.GetVote())
			require.Equal(t, uint64(5), state.GetCommit())
			last, err := restarted.LastIndex()
			require.NoError(t, err)
			require.Equal(t, uint64(5), last)
			term, err := restarted.Term(5)
			require.NoError(t, err)
			require.Equal(t, uint64(6), term)
			if stage == "before candidate publication" || stage == "replacement prepared" || stage == "candidate lost after retire" {
				require.Equal(t, uint64(0), restarted.SnapshotMetadata().GetIndex(), "old WAL remains selected before the switch")
				_, err := restarted.Snapshot()
				require.ErrorIs(t, err, raft.ErrSnapshotTemporarilyUnavailable)
				require.Equal(t, []uint64{1, 2}, cs.GetVoters())
				require.Equal(t, uint64(2), covered)
			} else {
				loaded, err := restarted.Snapshot()
				require.NoError(t, err)
				require.Equal(t, uint64(4), loaded.GetMetadata().GetIndex())
				require.Equal(t, []uint64{1, 2, 3}, cs.GetVoters())
				require.Equal(t, uint64(4), covered)
			}
			_, err = os.Stat(filepath.Join(dir, replacementWALDir))
			require.ErrorIs(t, err, os.ErrNotExist)
			_, err = os.Stat(filepath.Join(dir, previousWALDir))
			require.ErrorIs(t, err, os.ErrNotExist)
		})
	}
}

func TestApplySnapshotSwitchFailureClosesWALOnce(t *testing.T) {
	dir := t.TempDir()
	w := newTestWALAt(t, dir)
	// A nonempty destination prevents the first directory rename after the
	// old WAL has been closed.
	previous := filepath.Join(dir, previousWALDir)
	require.NoError(t, os.Mkdir(previous, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(previous, "occupied"), nil, 0600))
	err := w.ApplySnapshot(&raftpb.Snapshot{Metadata: snapshotMeta(1, 1,
		&raftpb.ConfState{Voters: []uint64{1}})}, nil, nil)
	require.ErrorContains(t, err, "switching WAL directory")
	require.NoError(t, w.Close())
	require.NoError(t, w.Close())
}

func TestWALReplacementCrashChild(t *testing.T) {
	stage := os.Getenv("LEDGER_WAL_CRASH_STAGE")
	if stage == "" {
		return
	}
	dir := os.Getenv("LEDGER_WAL_CRASH_DIR")
	w := newTestWALAt(t, dir)
	require.NoError(t, w.CreateSnapshot(0, &raftpb.ConfState{Voters: []uint64{1, 2}}, nil))
	cs := &raftpb.ConfState{Voters: []uint64{1, 2, 3}}
	require.NoError(t, w.Append(hs(6, 2, 2), []*raftpb.Entry{
		ent(1, 1, nil), membershipLogEntry(t, 2, raftpb.ConfChangeAddNode, 4), ent(3, 3, nil),
		ent(4, 3, nil), ent(5, 3, nil),
	}))
	require.NoError(t, w.Append(hs(6, 2, 5), []*raftpb.Entry{
		ent(3, 2, nil), ent(4, 2, nil), ent(5, 6, nil),
	}))
	require.NoError(t, w.VerifyAppliedConfState(&raftpb.ConfState{Voters: []uint64{1, 2, 4}}, 2))
	require.NoError(t, w.PersistForcedConfState(&raftpb.ConfState{Voters: []uint64{1, 2}}, nil))
	snap := &raftpb.Snapshot{Metadata: snapshotMeta(4, 2, cs), Data: testSnapshotRouteData(t, "received")}
	if stage == "before candidate publication" {
		candidate := filepath.Join(dir, replacementWALDir)
		require.NoError(t, os.Mkdir(candidate, 0700)) // #nosec G703 -- The parent test process passes its temporary WAL directory.
	} else {
		routes, err := decodeSnapshotRoutes(snap)
		require.NoError(t, err)
		require.NoError(t, w.prepareReplacementWAL(snapshotRecord(snap, routes), hs(6, 2, 5), []*raftpb.Entry{ent(5, 6, nil)}, nil, nil, removalHistory{}, 0))
	}
	if stage == "old directory retired" || stage == "candidate lost after retire" || stage == "new directory published" {
		require.NoError(t, os.Rename(filepath.Join(dir, etcdWalDir), filepath.Join(dir, previousWALDir))) // #nosec G703 -- The parent test process passes its temporary WAL directory.
		require.NoError(t, syncDirectory(dir))
	}
	if stage == "candidate lost after retire" {
		require.NoError(t, os.RemoveAll(filepath.Join(dir, replacementWALDir))) // #nosec G703 -- The parent test process passes its temporary WAL directory.
	}
	if stage == "new directory published" {
		require.NoError(t, os.Rename(filepath.Join(dir, replacementWALDir), filepath.Join(dir, etcdWalDir))) // #nosec G703 -- The parent test process passes its temporary WAL directory.
		require.NoError(t, syncDirectory(dir))
	}
	// Exit without WAL Close or purge shutdown. The
	// parent must recover the durable bytes in a different OS process.
	os.Exit(0)
}

func TestWALReplacementMissingActiveFailsClosed(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w := newTestWALAt(t, dir)
	require.NoError(t, w.Append(hs(2, 1, 1), []*raftpb.Entry{ent(1, 2, nil)}))
	require.NoError(t, w.Close())
	require.NoError(t, os.Rename(filepath.Join(dir, etcdWalDir), filepath.Join(dir, replacementWALDir)))
	_, err := New(dir, w.logger, w.meter)
	require.ErrorContains(t, err, "replacement WAL exists without an active or previous WAL")
}

func TestConsecutiveReceivedSnapshotsReplaceSameWALPath(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w := newTestWALAt(t, dir)
	cs := &raftpb.ConfState{Voters: []uint64{1, 2, 3}}
	require.NoError(t, w.Append(hs(3, 1, 3), []*raftpb.Entry{
		ent(1, 1, nil), ent(2, 2, nil), ent(3, 3, nil),
	}))
	require.NoError(t, w.ApplySnapshot(&raftpb.Snapshot{Metadata: snapshotMeta(3, 3, cs)}, nil, nil))
	require.NoError(t, w.Append(hs(4, 2, 4), []*raftpb.Entry{ent(4, 4, nil)}))
	require.NoError(t, w.ApplySnapshot(&raftpb.Snapshot{Metadata: snapshotMeta(4, 4, cs)}, nil, nil))
	require.NoError(t, w.Close())

	restarted := newTestWALAt(t, dir)
	last, err := restarted.LastIndex()
	require.NoError(t, err)
	require.Equal(t, uint64(4), last)
	state, gotCS, err := restarted.InitialState()
	require.NoError(t, err)
	require.Equal(t, uint64(4), state.GetTerm())
	require.Equal(t, uint64(2), state.GetVote())
	require.Equal(t, uint64(4), state.GetCommit())
	require.Equal(t, cs.GetVoters(), gotCS.GetVoters())
	_, err = os.Stat(filepath.Join(dir, replacementWALDir))
	require.ErrorIs(t, err, os.ErrNotExist)
	_, err = os.Stat(filepath.Join(dir, previousWALDir))
	require.ErrorIs(t, err, os.ErrNotExist)
}
