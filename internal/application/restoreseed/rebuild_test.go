package restoreseed

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/node"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/wal"
)

func finalizedRestore(t *testing.T) (string, node.RestoredMarker) {
	t.Helper()
	data := t.TempDir()
	primary, err := dal.OpenDirect(t.TempDir(), logging.NopZap())
	require.NoError(t, err)
	batch := primary.OpenWriteSession()
	require.NoError(t, state.SetAppliedIndex(batch, 47))
	require.NoError(t, state.StoreLastAppliedTimestamp(batch, 123))
	require.NoError(t, batch.Commit())
	require.NoError(t, attributes.PrepareForBackup(primary))
	require.NoError(t, primary.Flush())
	require.NoError(t, primary.Checkpoint(filepath.Join(data, "checkpoints", "0")))
	require.NoError(t, primary.Close())
	id, err := StageCold(t.Context(), data)
	require.NoError(t, err)
	marker := node.RestoredMarker{
		LastAppliedIndex: 47, LastAppliedTimestamp: 123,
		StorageSchemaVersion: dal.CurrentStorageSchemaVersion, ReadIndexGeneration: id,
	}
	published, err := node.WriteRestoredMarker(data, marker)
	require.NoError(t, err)
	require.True(t, published)

	return data, marker
}

func TestRebuildAfterInterruptedVolumeCopy(t *testing.T) {
	t.Parallel()
	data, marker := finalizedRestore(t)
	walDir, volume := t.TempDir(), t.TempDir()
	w, err := wal.New(walDir, logging.NopZap(), noop.NewMeterProvider().Meter("test"))
	require.NoError(t, err)
	filesBefore, err := filepath.Glob(filepath.Join(data, "checkpoints", "0", "*.sst"))
	require.NoError(t, err)
	require.NotEmpty(t, filesBefore)
	primary := filesBefore[0]
	before, err := os.Stat(primary)
	require.NoError(t, err)
	// Interrupt the separate-volume copy after a complete SST, before rename.
	src := seedPath(data)
	require.NoError(t, os.WriteFile(filepath.Join(src, "00001.sst"), []byte("old index"), 0o600))
	require.NoError(t, os.Symlink(t.TempDir(), filepath.Join(src, "zzz")))
	require.ErrorContains(t, copyAcrossDevices(src, volume, marker.ReadIndexGeneration), "unexpected file type")
	require.NoDirExists(t, filepath.Join(volume, "readindex"))
	partial := filepath.Join(volume, ".restore-"+marker.ReadIndexGeneration+".tmp", "00001.sst")
	require.FileExists(t, partial)
	require.NoError(t, w.Close())

	require.NoError(t, Rebuild(t.Context(), data, walDir))
	next, err := node.ReadRestoredMarker(data)
	require.NoError(t, err)
	require.NotNil(t, next)
	require.NotEmpty(t, next.ReadIndexGeneration)
	require.NotEqual(t, marker.ReadIndexGeneration, next.ReadIndexGeneration)
	marker.ReadIndexGeneration = next.ReadIndexGeneration
	require.Equal(t, &marker, next)
	replacement := t.TempDir()
	require.NoError(t, Install(data, replacement, next.ReadIndexGeneration))
	target := filepath.Join(replacement, "readindex")
	require.True(t, matchesGeneration(target, next.ReadIndexGeneration))
	files, err := os.ReadDir(target)
	require.NoError(t, err)
	require.Len(t, files, 1)
	require.FileExists(t, partial)
	require.NoDirExists(t, filepath.Join(data, stageDir))
	after, err := os.Stat(primary)
	require.NoError(t, err)
	require.True(t, os.SameFile(before, after))
	require.NoError(t, checkPrimary(data, next))
}

func TestRebuildRejectsStartedOrMismatchedRestore(t *testing.T) {
	t.Parallel()
	data, marker := finalizedRestore(t)
	walDir := t.TempDir()
	verify := func(want string) {
		t.Helper()
		require.ErrorContains(t, Rebuild(t.Context(), data, walDir), want)
		got, err := node.ReadRestoredMarker(data)
		require.NoError(t, err)
		require.Equal(t, &marker, got)
		require.True(t, matchesGeneration(seedPath(data), marker.ReadIndexGeneration))
	}
	marker.LastAppliedTimestamp++
	_, err := node.WriteRestoredMarker(data, marker)
	require.NoError(t, err)
	verify("checkpoint boundary does not match RESTORED")
	marker.LastAppliedTimestamp--
	_, err = node.WriteRestoredMarker(data, marker)
	require.NoError(t, err)
	require.NoError(t, os.Mkdir(filepath.Join(data, "live"), 0o700))
	verify("no live primary")
	require.NoError(t, os.Remove(filepath.Join(data, "live")))
	w, err := wal.New(walDir, logging.NopZap(), noop.NewMeterProvider().Meter("test"))
	require.NoError(t, err)
	one := uint64(1)
	require.NoError(t, w.Append(&raftpb.HardState{Term: &one, Vote: &one}, nil))
	require.NoError(t, w.Close())
	verify("after Raft bootstrap")
}
