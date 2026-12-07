package indexbuilder

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	metricnoop "go.opentelemetry.io/otel/metric/noop"

	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/signal"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

func TestRestoredReadIndexFoldsOnlyHistoryAfterSeed(t *testing.T) {
	t.Parallel()
	source := newTestBuilderWithStore(t)
	source.batchSize = DefaultBatchSize
	source.SetNotifications(signal.NewNotifications())
	const ledger, key = "restored-ledger", "role"
	id := indexes.MetadataID(commonpb.TargetType_TARGET_TYPE_ACCOUNT, key)
	value := commonpb.NewStringValue("admin")
	commitBootQueryState(t, source, 3, []*commonpb.Log{
		{Sequence: 1, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_CreateLedger{
			CreateLedger: &commonpb.CreatedLedgerLog{Name: ledger},
		}}},
		ledgerPayloadLog(2, ledger, 1, &commonpb.LedgerLogPayload_CreateIndex{
			CreateIndex: &commonpb.CreatedIndexLog{Id: id},
		}, 2),
		makeAcctSavedMetadataLog(3, ledger, 2, "carried", key, value),
	}, func(batch *dal.WriteSession) {
		require.NoError(t, state.SaveLedger(batch, ledger, &commonpb.LedgerInfo{Name: ledger}))
		_, err := source.attrs.Index.Set(batch, indexes.KeyFor(ledger, id).Bytes(), &commonpb.Index{
			Ledger: ledger, Id: id, ForwardEncodingVersion: 1,
		})
		require.NoError(t, err)
	})
	cursor, err := source.processLogs(t.Context(), 0, time.Time{})
	require.NoError(t, err)
	require.EqualValues(t, 3, cursor)

	indexDir := t.TempDir()
	seed := filepath.Join(indexDir, "readindex")
	require.NoError(t, source.readStore.CreateCheckpoint(seed))
	commitBootQueryState(t, source, 4, []*commonpb.Log{
		makeAcctSavedMetadataLog(4, ledger, 3, "caught-up", key, value),
	}, nil)
	require.NoError(t, source.pebbleStore.Flush())
	primaryPath, err := source.pebbleStore.CreateTemporaryCheckpoint("restored-index-tail")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, source.pebbleStore.RemoveTemporaryCheckpoint("restored-index-tail")) })
	primary, err := dal.OpenReadOnly(primaryPath, noopLogger{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, primary.Close()) })
	handle, err := primary.NewDirectReadHandle()
	require.NoError(t, err)
	require.NoError(t, readstore.PrepareRestoreSeed(seed, noopLogger{}, handle, 4, 4))
	require.NoError(t, handle.Close())

	// Reopen a copy as a fresh builder would, then advance one committed log.
	// Keep the primary writes stopped during the fold.
	restored, err := readstore.New(indexDir, noopLogger{}, readstore.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, restored.Close()) })
	resumed := NewBuilder(primary, restored, source.attrs, noopLogger{}, metricnoop.Meter{}, DefaultBatchSize)
	resumed.SetNotifications(signal.NewNotifications())
	start, head, err := resumed.bootInit(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 3, start)
	require.EqualValues(t, 4, head)
	require.True(t, liveMembership(t, resumed, ledger, key, 1, "carried", head))
	require.False(t, liveMembership(t, resumed, ledger, key, 1, "caught-up", head))

	end, err := resumed.processLogs(t.Context(), start, time.Time{})
	require.NoError(t, err)
	require.Equal(t, head, end)
	require.EqualValues(t, 1, resumed.logsIndexed.Load())
	require.True(t, liveMembership(t, resumed, ledger, key, 1, "carried", head))
	require.True(t, liveMembership(t, resumed, ledger, key, 1, "caught-up", head))
}
