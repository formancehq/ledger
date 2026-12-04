package query_test

import (
	"context"
	"fmt"
	"io"
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"

	libtime "github.com/formancehq/go-libs/v5/pkg/types/time"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/logrecord"
)

func TestReadLogBySequence(t *testing.T) {
	t.Parallel()
	s := newTestStore(t)

	registerLedger(t, s, "test-ledger")

	testLogs := createTestLogs("test-ledger")
	appendLogs(t, s, 0, testLogs...)

	handle, err := s.NewReadHandle()
	require.NoError(t, err)
	defer func() { require.NoError(t, handle.Close()) }()
	log, err := query.ReadLogBySequence(t.Context(), handle, 1)
	require.NoError(t, err)
	require.NotNil(t, log)
	require.Equal(t, uint64(1), log.GetSequence())

	log, err = query.ReadLogBySequence(t.Context(), handle, 999)
	require.NoError(t, err)
	require.Nil(t, log)
}

func TestReadLogsReconstructsSplitSigningRecords(t *testing.T) {
	t.Parallel()

	store := newTestStore(t)
	makeSplit := func(sequence uint64) *commonpb.Log {
		revoke := &commonpb.RevokedSigningKeyLog{KeyId: "root"}
		for i := range 2048 {
			revoke.CascadedKeyIds = append(revoke.CascadedKeyIds, fmt.Sprintf("key-%016x", i))
		}

		return &commonpb.Log{Sequence: sequence, Payload: &commonpb.LogPayload{
			Type: &commonpb.LogPayload_RevokeSigningKey{RevokeSigningKey: revoke},
		}}
	}
	expected := []*commonpb.Log{{Sequence: 1}, makeSplit(2), {Sequence: 3}, makeSplit(4)}
	batch := store.OpenWriteSession()
	defer func() { require.NoError(t, batch.Cancel()) }()
	require.NoError(t, batch.PublishFragmentedStorage())
	for _, log := range expected {
		key := dal.NewKeyBuilder().PutZonePrefix(dal.ZoneHistory, dal.SubHistoryLog).PutUint64(log.GetSequence()).Build()
		if log.GetPayload().GetRevokeSigningKey() == nil {
			require.NoError(t, batch.SetProto(key, log))

			continue
		}
		marker, err := logrecord.StageSigningCascade(log.GetSequence(), log, batch.SetBytes)
		require.NoError(t, err)
		require.NoError(t, batch.SetBytes(key, marker))
	}
	require.NoError(t, batch.Commit())
	reader, err := store.NewReadHandle()
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()

	point, err := query.ReadLogBySequence(t.Context(), reader, 2)
	require.NoError(t, err)
	require.True(t, expected[1].EqualVT(point))
	last, err := query.ReadLastLog(reader)
	require.NoError(t, err)
	require.True(t, expected[3].EqualVT(last))
	lastSequence, err := query.ReadLastSequence(reader)
	require.NoError(t, err)
	require.Equal(t, expected[3].GetSequence(), lastSequence)

	cursor, err := query.ReadLogsSince(t.Context(), reader, 1, dal.WithReuse())
	require.NoError(t, err)
	defer func() { require.NoError(t, cursor.Close()) }()
	var prior *commonpb.Log
	for _, want := range expected[1:] {
		log, err := cursor.Next()
		require.NoError(t, err)
		require.True(t, want.EqualVT(log), "cursor row %d", want.GetSequence())
		if prior != nil {
			require.Same(t, prior, log, "reuse keeps the same destination pointer")
		}
		prior = log
	}
	_, err = cursor.Next()
	require.ErrorIs(t, err, io.EOF)
}

func TestReadLastSequenceRejectsMissingSigningFragments(t *testing.T) {
	t.Parallel()

	store := newTestStore(t)
	log := &commonpb.Log{Sequence: 11, Payload: &commonpb.LogPayload{
		Type: &commonpb.LogPayload_RevokeSigningKey{RevokeSigningKey: &commonpb.RevokedSigningKeyLog{
			KeyId: "root", CascadedKeyIds: []string{"descendant"},
		}},
	}}
	batch := store.OpenWriteSession()
	defer func() { require.NoError(t, batch.Cancel()) }()
	require.NoError(t, batch.PublishFragmentedStorage())
	manifest, err := logrecord.StageSigningCascade(log.GetSequence(), log, func(_, _ []byte) error { return nil })
	require.NoError(t, err)
	key := dal.NewKeyBuilder().PutZonePrefix(dal.ZoneHistory, dal.SubHistoryLog).PutUint64(log.GetSequence()).Build()
	require.NoError(t, batch.SetBytes(key, manifest))
	require.NoError(t, batch.Commit())
	reader, err := store.NewReadHandle()
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()
	_, err = query.ReadLastSequence(reader)
	require.ErrorContains(t, err, "incomplete signing log")
}

func TestReadLastSequence(t *testing.T) {
	t.Parallel()
	s := newTestStore(t)

	registerLedger(t, s, "test-ledger")

	handle, err := s.NewDirectReadHandle()
	require.NoError(t, err)
	defer func() { _ = handle.Close() }()

	// Test with no logs - should return 0
	lastSequence, err := query.ReadLastSequence(handle)
	require.NoError(t, err)
	require.Equal(t, uint64(0), lastSequence)

	// Insert logs and verify last sequence
	testLogs := createTestLogs("test-ledger")
	appendLogs(t, s, 0, testLogs...)

	lastSequence, err = query.ReadLastSequence(handle)
	require.NoError(t, err)
	require.Equal(t, uint64(4), lastSequence) // Last log has sequence 4
}

func TestReadLastSequenceAfterSnapshot(t *testing.T) {
	t.Parallel()
	s := newTestStore(t)

	// Create some data
	registerLedger(t, s, "test-ledger")

	testLogs := createTestLogs("test-ledger")
	appendLogs(t, s, 0, testLogs...)

	// Create snapshot
	checkpointID, err := s.CreateSnapshot()
	require.NoError(t, err)
	require.Equal(t, uint64(1), checkpointID)

	// Verify data still accessible after snapshot
	handle, err := s.NewDirectReadHandle()
	require.NoError(t, err)
	defer func() { _ = handle.Close() }()

	lastSequence, err := query.ReadLastSequence(handle)
	require.NoError(t, err)
	require.Equal(t, uint64(4), lastSequence)
}

func TestReadLogsSince(t *testing.T) {
	t.Parallel()

	t.Run("EmptyStore", func(t *testing.T) {
		t.Parallel()
		s := newTestStore(t)

		handle, err := s.NewDirectReadHandle()
		require.NoError(t, err)
		defer func() { _ = handle.Close() }()

		cursor, err := query.ReadLogsSince(context.Background(), handle, 0)
		require.NoError(t, err)
		logs := collectLogs(t, cursor)
		require.Empty(t, logs)
	})

	t.Run("AllLogs", func(t *testing.T) {
		t.Parallel()
		s := newTestStore(t)

		registerLedger(t, s, "test-ledger")

		testLogs := createTestLogs("test-ledger")
		appendLogs(t, s, 1, testLogs...)

		handle, err := s.NewDirectReadHandle()
		require.NoError(t, err)
		defer func() { _ = handle.Close() }()

		// afterSequence=0 should return all logs
		cursor, err := query.ReadLogsSince(context.Background(), handle, 0)
		require.NoError(t, err)
		logs := collectLogs(t, cursor)
		require.Len(t, logs, 4)
		require.Equal(t, uint64(1), logs[0].GetSequence())
		require.Equal(t, uint64(4), logs[3].GetSequence())
	})

	t.Run("LogsAfterSequence", func(t *testing.T) {
		t.Parallel()
		s := newTestStore(t)

		registerLedger(t, s, "test-ledger")

		testLogs := createTestLogs("test-ledger")
		appendLogs(t, s, 1, testLogs...)

		handle, err := s.NewDirectReadHandle()
		require.NoError(t, err)
		defer func() { _ = handle.Close() }()

		// afterSequence=2 should return logs 3 and 4
		cursor, err := query.ReadLogsSince(context.Background(), handle, 2)
		require.NoError(t, err)
		logs := collectLogs(t, cursor)
		require.Len(t, logs, 2)
		require.Equal(t, uint64(3), logs[0].GetSequence())
		require.Equal(t, uint64(4), logs[1].GetSequence())
	})

	t.Run("LogsAfterLastSequence", func(t *testing.T) {
		t.Parallel()
		s := newTestStore(t)

		registerLedger(t, s, "test-ledger")

		testLogs := createTestLogs("test-ledger")
		appendLogs(t, s, 1, testLogs...)

		handle, err := s.NewDirectReadHandle()
		require.NoError(t, err)
		defer func() { _ = handle.Close() }()

		// afterSequence=4 (last log) should return empty
		cursor, err := query.ReadLogsSince(context.Background(), handle, 4)
		require.NoError(t, err)
		logs := collectLogs(t, cursor)
		require.Empty(t, logs)
	})

	t.Run("LogsAfterFarFutureSequence", func(t *testing.T) {
		t.Parallel()
		s := newTestStore(t)

		registerLedger(t, s, "test-ledger")

		testLogs := createTestLogs("test-ledger")
		appendLogs(t, s, 1, testLogs...)

		handle, err := s.NewDirectReadHandle()
		require.NoError(t, err)
		defer func() { _ = handle.Close() }()

		cursor, err := query.ReadLogsSince(context.Background(), handle, 999)
		require.NoError(t, err)
		logs := collectLogs(t, cursor)
		require.Empty(t, logs)
	})

	t.Run("IncrementalRead", func(t *testing.T) {
		t.Parallel()
		s := newTestStore(t)

		registerLedger(t, s, "test-ledger")

		testLogs := createTestLogs("test-ledger")
		appendLogs(t, s, 1, testLogs...)

		handle, err := s.NewDirectReadHandle()
		require.NoError(t, err)
		defer func() { _ = handle.Close() }()

		// Simulate emitter: read all, then read after cursor
		cursor, err := query.ReadLogsSince(context.Background(), handle, 0)
		require.NoError(t, err)
		logs := collectLogs(t, cursor)
		require.Len(t, logs, 4)

		lastSeq := logs[len(logs)-1].GetSequence()

		// Append more logs
		moreLogs := createTestLogsForLedger("test-ledger", 5)
		appendLogs(t, s, 2, moreLogs...)

		// Read only new logs
		cursor, err = query.ReadLogsSince(context.Background(), handle, lastSeq)
		require.NoError(t, err)
		newLogs := collectLogs(t, cursor)
		require.Len(t, newLogs, 4) // 4 new logs starting from sequence 5
		require.Equal(t, uint64(5), newLogs[0].GetSequence())
	})

	t.Run("LogPayloadTypes", func(t *testing.T) {
		t.Parallel()
		s := newTestStore(t)

		now := libtime.Now()

		registerLedger(t, s, "test-ledger")

		handle, err := s.NewDirectReadHandle()
		require.NoError(t, err)
		defer func() { _ = handle.Close() }()

		// Create logs with different payload types
		mixedLogs := []*commonpb.Log{
			{
				Sequence: 1,
				Payload: &commonpb.LogPayload{
					Type: &commonpb.LogPayload_CreateLedger{
						CreateLedger: &commonpb.CreatedLedgerLog{
							Name:      "new-ledger",
							CreatedAt: commonpb.NewTimestamp(now),
						},
					},
				},
			},
			{
				Sequence: 2,
				Payload: &commonpb.LogPayload{
					Type: &commonpb.LogPayload_Apply{
						Apply: &commonpb.ApplyLedgerLog{
							LedgerName: "test-ledger",
							Log: commonpb.NewLedgerLog(&commonpb.LedgerLogPayload{
								Payload: &commonpb.LedgerLogPayload_CreatedTransaction{
									CreatedTransaction: &commonpb.CreatedTransaction{
										Transaction: commonpb.NewTransaction().
											WithPostings(
												commonpb.NewPosting("world", "bank", "USD", big.NewInt(100)),
											).
											WithID(1).
											WithTimestamp(now),
									},
								},
							}).WithID(1).WithDate(now),
						},
					},
				},
			},
			{
				Sequence: 3,
				Payload: &commonpb.LogPayload{
					Type: &commonpb.LogPayload_DeleteLedger{
						DeleteLedger: &commonpb.DeletedLedgerLog{
							Name:      "new-ledger",
							DeletedAt: commonpb.NewTimestamp(now),
						},
					},
				},
			},
		}
		appendLogs(t, s, 1, mixedLogs...)

		cursor, err := query.ReadLogsSince(context.Background(), handle, 0)
		require.NoError(t, err)
		logs := collectLogs(t, cursor)
		require.Len(t, logs, 3)

		// Verify payload types are preserved
		require.NotNil(t, logs[0].GetPayload().GetCreateLedger())
		require.NotNil(t, logs[1].GetPayload().GetApply())
		require.NotNil(t, logs[2].GetPayload().GetDeleteLedger())
	})
}
