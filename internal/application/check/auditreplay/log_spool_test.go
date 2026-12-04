package auditreplay

import (
	"io"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestAuditReplaySpoolsLogsOutsidePebbleAndReleasesFile(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	replayer, _, err := newInDirectory(t.Context(), logging.Testing(), DefaultConfig(), dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, replayer.Close()) })
	var expected []*commonpb.Log
	for i, name := range []string{"alpha", "beta"} {
		logs, err := replayer.Replay(&commonpb.Timestamp{Data: uint64(i + 1)}, []*raftcmdpb.Order{createLedgerOrder(name)})
		require.NoError(t, err)
		require.Len(t, logs, 1)
		expected = append(expected, logs[0].CloneVT())
	}
	result, err := replayer.Finish(t.Context())
	require.NoError(t, err)
	defer func() {
		require.NoError(t, result.Close())
		require.NoDirExists(t, dir)
	}()
	require.NoError(t, replayer.Close(), "the result now owns the scratch state")

	for _, prefix := range [][]byte{{dal.ZoneHistory, dal.SubHistoryLog}, {dal.ZoneCache}} {
		rows, err := result.Reader().OpenScan(prefix, dal.PrefixUpperBound(prefix))
		require.NoError(t, err)
		require.False(t, rows.First(), "replay must not write expected logs or cache generations to its ordered state")
		require.NoError(t, rows.Error())
		require.NoError(t, rows.Close())
	}
	files, err := filepath.Glob(filepath.Join(dir, "expected-logs-*"))
	require.NoError(t, err)
	require.Len(t, files, 1)
	for _, want := range expected {
		got, err := result.Next()
		require.NoError(t, err)
		require.True(t, want.EqualVT(got))
	}
	_, err = result.Next()
	require.ErrorIs(t, err, io.EOF)
	require.NoError(t, result.CloseLogs())
	require.NoFileExists(t, files[0])

	policy, err := attributes.New().Ledger.Get(result.Reader(), []byte("beta"))
	require.NoError(t, err)
	require.Equal(t, "beta", policy.GetName())
}

func TestLogSpoolDoesNotTreatTruncatedTailAsComplete(t *testing.T) {
	t.Parallel()

	spool, err := openLogSpool(t.TempDir())
	require.NoError(t, err)
	defer func() { require.NoError(t, spool.Close()) }()
	require.NoError(t, spool.Append([]*commonpb.Log{{Sequence: 1}, {Sequence: 2}}))
	result, err := spool.Finish(t.Context())
	require.NoError(t, err)
	// Remove one whole frame. Even when the next header begins at an exact
	// EOF, the expected record count makes this a storage error.
	info, err := spool.file.Stat()
	require.NoError(t, err)
	require.NoError(t, spool.file.Truncate(info.Size()/2))
	got, err := result.Next()
	require.NoError(t, err)
	require.EqualValues(t, 1, got.GetSequence())
	_, err = result.Next()
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
}
