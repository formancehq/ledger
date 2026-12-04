package indexbuilder

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/pkg/signal"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

// TestDeleteRecreateReSetSameValueIsIndexed pins that a live DeleteLedger
// hides the deleted incarnation's reverse-map rows from later lookups in the
// same fold batch.
//
// The service never emits this log sequence: CreateLedger rejects the name of
// a deleted ledger (ErrLedgerDeleted), so no CreatedLedger log follows a
// DeletedLedger log for the same name. The test writes the logs directly to
// pin the fold's defensive behavior should that contract ever loosen.
//
// The metadata write path resolves the previous encoded value
// through the batch overlay, then committed state; it skips the write when the
// value is unchanged. A DeleteLedger range tombstone queued in the uncommitted
// batch is invisible to a committed-state Get, so unless the overlay records
// the deleted range, a recreated same-name ledger whose index reuses the
// version would see the old value, skip the write, and lose the row once the
// tombstone commits.
//
// "committed predecessor" commits the first incarnation's row in an earlier
// batch, so the stale value comes from a committed-state Get. "same-batch
// predecessor" writes it in the same batch, so it comes from the overlay.
func TestDeleteRecreateReSetSameValueIsIndexed(t *testing.T) {
	t.Parallel()

	const (
		ledger  = "reused-name"
		metaKey = "role"
		account = "bob"
		// oldOnly is set by the deleted incarnation only; the purge must drop it.
		oldOnly = "alice"
		// reSetSeq is the recreated ledger's re-set of bob.
		reSetSeq = 8
	)

	id := indexes.MetadataID(commonpb.TargetType_TARGET_TYPE_ACCOUNT, metaKey)
	canonical := indexes.Canonical(id)
	value := commonpb.NewStringValue("admin")

	logs := []*commonpb.Log{
		{Sequence: 1, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_CreateLedger{CreateLedger: &commonpb.CreatedLedgerLog{Name: ledger}}}},
		ledgerPayloadLog(2, ledger, 1, &commonpb.LedgerLogPayload_CreateIndex{CreateIndex: &commonpb.CreatedIndexLog{Id: id}}, 20),
		makeAcctSavedMetadataLog(3, ledger, 2, account, metaKey, value),
		makeAcctSavedMetadataLog(4, ledger, 3, oldOnly, metaKey, value),
		{Sequence: 5, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_DeleteLedger{DeleteLedger: &commonpb.DeletedLedgerLog{Name: ledger}}}},
		{Sequence: 6, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_CreateLedger{CreateLedger: &commonpb.CreatedLedgerLog{Name: ledger}}}},
		ledgerPayloadLog(7, ledger, 1, &commonpb.LedgerLogPayload_CreateIndex{CreateIndex: &commonpb.CreatedIndexLog{Id: id}}, 70),
		makeAcctSavedMetadataLog(reSetSeq, ledger, 2, account, metaKey, value),
	}

	for _, tc := range []struct {
		name string
		// split is the number of logs folded (and committed) before the rest.
		// Zero folds every log in one batch.
		split int
	}{
		{name: "committed predecessor", split: 4},
		{name: "same-batch predecessor", split: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			b := newTestBuilderWithStore(t)
			b.batchSize = DefaultBatchSize
			b.notifications = signal.NewNotifications()

			var (
				cursor    uint64
				err       error
				firstVer  uint32
				remaining = logs
			)

			if tc.split > 0 {
				for _, log := range logs[:tc.split] {
					writeLogToFSM(t, b, log)
				}

				cursor, err = b.processLogs(context.Background(), 0, time.Time{})
				require.NoError(t, err)
				require.Equal(t, uint64(tc.split), cursor)

				firstVer, _ = b.versionFor(ledger, canonical)
				require.True(t, liveMembership(t, b, ledger, metaKey, firstVer, account, 99),
					"premise: the first incarnation serves bob")
				require.True(t, liveMembership(t, b, ledger, metaKey, firstVer, oldOnly, 99),
					"premise: the first incarnation serves alice")

				remaining = logs[tc.split:]
			}

			for _, log := range remaining {
				writeLogToFSM(t, b, log)
			}

			cursor, err = b.processLogs(context.Background(), cursor, time.Time{})
			require.NoError(t, err)
			require.Equal(t, uint64(len(logs)), cursor)

			current, pending := b.versionFor(ledger, canonical)
			require.NotZero(t, current)
			require.Zero(t, pending)

			if tc.split > 0 {
				require.Equal(t, firstVer, current,
					"premise: the recreated index reuses the deleted incarnation's version")
			}

			// The purge must actually drop the deleted incarnation's rows: an
			// entry only it wrote is gone, and bob is not live before the
			// recreated ledger's write, so his live entry comes from that write.
			require.False(t, liveMembership(t, b, ledger, metaKey, current, oldOnly, 99),
				"the deleted incarnation's alice entry must be purged")
			_, oldCloser, err := b.readStore.DB().Get(readstore.AccountReverseMapKeyV(dal.NewKeyBuilder(), ledger, oldOnly, metaKey, current))
			if err == nil {
				require.NoError(t, oldCloser.Close())
			}
			require.ErrorIs(t, err, pebble.ErrNotFound, "the deleted incarnation's alice reverse-map row must be purged")
			require.False(t, liveMembership(t, b, ledger, metaKey, current, account, reSetSeq-1),
				"bob must not be live before the recreated ledger re-sets him")

			require.True(t, liveMembership(t, b, ledger, metaKey, current, account, 99),
				"the recreated ledger's re-set value must be indexed")

			rmapKey := readstore.AccountReverseMapKeyV(dal.NewKeyBuilder(), ledger, account, metaKey, current)
			got, closer, err := b.readStore.DB().Get(rmapKey)
			if errors.Is(err, pebble.ErrNotFound) {
				t.Fatalf("reverse-map row for %s.%s at version %d is missing", account, metaKey, current)
			}
			require.NoError(t, err)
			require.Equal(t, readstore.EncodeMetadataValue(nil, value), got)
			require.NoError(t, closer.Close())
		})
	}
}

// TestRepeatedDeleteLedgerAloneInNonFinalBatchCommits pins that a fold batch
// whose only writes are a DeleteLedger's range deletes is not treated as empty.
//
// A repeated DeleteLedger writes no history-tracker delete: the first one
// already removed the tracker. Its range deletes are then the batch's only
// writes. If they were not counted, a non-final batch would be cancelled as
// empty and the cursor would move past the delete, so rows still present under
// the ledger name would survive it. The rows here are planted directly, as no
// supported log sequence leaves rows behind after the first delete.
func TestRepeatedDeleteLedgerAloneInNonFinalBatchCommits(t *testing.T) {
	t.Parallel()

	const (
		ledger  = "delete-me-ledger"
		metaKey = "role"
		account = "bob"
	)

	b := newTestBuilderWithStore(t)
	// One log per batch, so the repeated delete is alone in a batch that does
	// not complete the projection target.
	b.batchSize = 1
	b.notifications = signal.NewNotifications()

	deleteLog := func(seq uint64) *commonpb.Log {
		return &commonpb.Log{Sequence: seq, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_DeleteLedger{
			DeleteLedger: &commonpb.DeletedLedgerLog{Name: ledger},
		}}}
	}

	writeLogToFSM(t, b, &commonpb.Log{Sequence: 1, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_CreateLedger{
		CreateLedger: &commonpb.CreatedLedgerLog{Name: ledger},
	}}})
	writeLogToFSM(t, b, deleteLog(2))

	cursor, err := b.processLogs(context.Background(), 0, time.Time{})
	require.NoError(t, err)
	require.Equal(t, uint64(2), cursor)

	planted := readstore.AccountReverseMapKeyV(dal.NewKeyBuilder(), ledger, account, metaKey, 1)
	require.NoError(t, b.readStore.DB().Set(planted, readstore.EncodeMetadataValue(nil, commonpb.NewStringValue("admin")), pebble.NoSync))

	writeLogToFSM(t, b, deleteLog(3))
	// A later log keeps the repeated delete's batch from completing the target.
	writeLogToFSM(t, b, &commonpb.Log{Sequence: 4, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_CreateLedger{
		CreateLedger: &commonpb.CreatedLedgerLog{Name: "other-ledger"},
	}}})

	cursor, err = b.processLogs(context.Background(), cursor, time.Time{})
	require.NoError(t, err)
	require.Equal(t, uint64(4), cursor)

	_, closer, err := b.readStore.DB().Get(planted)
	if err == nil {
		require.NoError(t, closer.Close())
	}
	require.ErrorIs(t, err, pebble.ErrNotFound, "the repeated DeleteLedger must purge rows under the ledger name")
}
