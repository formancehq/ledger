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
	err = readstore.PrepareRestoreSeed(t.Context(), seed, noopLogger{}, handle, 4, 4)
	require.NoError(t, handle.Close())
	require.NoError(t, err)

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
	require.EqualValues(t, 3, resumed.lastAuditSequence.Load())
	require.EqualValues(t, 4, head)
	require.True(t, liveMembership(t, resumed, ledger, key, 1, "carried", head))
	require.False(t, liveMembership(t, resumed, ledger, key, 1, "caught-up", head))

	end, err := resumed.processLogs(t.Context(), start, time.Time{})
	require.NoError(t, err)
	require.Equal(t, head, end)
	require.EqualValues(t, 1, resumed.logsIndexed.Load())
	require.EqualValues(t, 4, resumed.lastAuditSequence.Load())
	require.True(t, liveMembership(t, resumed, ledger, key, 1, "carried", head))
	require.True(t, liveMembership(t, resumed, ledger, key, 1, "caught-up", head))
}

// A caught-up seed has no new log to trigger certificate publication. The
// shared worker must certify the destination Raft horizon for both projections
// without replaying the source ledger creation.
func TestRestoredSeedCertifiesNewHorizonWithoutNewLogs(t *testing.T) {
	t.Parallel()
	source := newTestBuilderWithStore(t)
	source.batchSize = DefaultBatchSize
	source.SetNotifications(signal.NewNotifications())
	source.readStore.SetAuditProjectionState(false)
	const ledger = "restored-ledger"
	commitBootQueryState(t, source, 7, []*commonpb.Log{
		{Sequence: 1, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_CreateLedger{
			CreateLedger: &commonpb.CreatedLedgerLog{Name: ledger},
		}}},
	}, func(batch *dal.WriteSession) {
		require.NoError(t, state.SaveLedger(batch, ledger, &commonpb.LedgerInfo{Name: ledger}))
	})
	cursor, err := source.processLogs(t.Context(), 0, time.Time{})
	require.NoError(t, err)
	require.EqualValues(t, 1, cursor)
	seed, release, err := source.readStore.CaptureBackupCheckpoint()
	require.NoError(t, err)
	t.Cleanup(release)

	// A technical Raft entry advances the primary horizon between captures.
	commitBootQueryState(t, source, 8, nil, nil)
	handle, err := source.pebbleStore.NewReadHandle()
	require.NoError(t, err)
	err = readstore.PrepareRestoreSeed(t.Context(), seed, noopLogger{}, handle, 1, 1)
	require.NoError(t, handle.Close())
	require.NoError(t, err)
	restored, err := readstore.New(filepath.Dir(seed), noopLogger{}, readstore.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, restored.Close()) })
	restored.SetAuditProjectionState(false)
	resumed := NewBuilder(source.pebbleStore, restored, source.attrs, noopLogger{}, metricnoop.Meter{}, DefaultBatchSize)
	resumed.SetNotifications(signal.NewNotifications())
	start, head, err := resumed.bootInit(t.Context())
	require.NoError(t, err)
	require.Equal(t, cursor, start)
	require.Equal(t, start, head)
	progress, err := restored.ReadRaftProgress()
	require.NoError(t, err)
	require.Zero(t, progress)
	auditProgress, err := restored.ReadAuditRaftProgress()
	require.NoError(t, err)
	require.Zero(t, auditProgress)

	end, err := resumed.processLogs(t.Context(), start, time.Time{})
	require.NoError(t, err)
	require.Equal(t, head, end)
	require.Zero(t, resumed.logsIndexed.Load())
	progress, err = restored.ReadRaftProgress()
	require.NoError(t, err)
	require.EqualValues(t, 8, progress)
	auditProgress, err = restored.ReadAuditRaftProgress()
	require.NoError(t, err)
	require.EqualValues(t, 8, auditProgress)
}
