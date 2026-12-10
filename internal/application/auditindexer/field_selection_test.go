package auditindexer

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

func TestAuditFieldSelectionReplaysHistoricalEntries(t *testing.T) {
	t.Parallel()
	idx, main, rs := newIndexerForTest(t)
	for sequence := uint64(1); sequence <= 3; sequence++ {
		writeAuditEntry(t, main, &auditpb.AuditEntry{
			Sequence: sequence, Timestamp: &commonpb.Timestamp{Data: sequence},
			Idempotency: &commonpb.Idempotency{Key: "operator/create"},
		})
	}
	_, err := idx.ProcessOnce(t.Context())
	require.NoError(t, err)
	all := dumpAuditIndexKeys(t, rs)
	require.NotEmpty(t, all)

	for _, disabled := range []byte{
		readstore.AuditFieldBit(readstore.AuditFieldTimestamp),
		readstore.AuditFieldBit(readstore.AuditFieldIdempotencyKey),
		255, 0,
	} {
		// Recreate the worker as on restart: its persisted cursor is already at head.
		cfg := Config{BatchSize: 1, DisabledFields: disabled}
		next := New(cfg, main, rs, idx.logger, idx.meter)
		_, building := rs.AuditProjectionState()
		require.True(t, building)
		require.NoError(t, next.boot(t.Context()))
		marker, err := rs.ReadAuditDisabledFields()
		require.NoError(t, err)
		require.Equal(t, disabled, marker)
		var expected [][]byte
		for _, key := range all {
			if disabled&readstore.AuditFieldBit(key[2]) == 0 {
				expected = append(expected, key)
			}
		}
		require.Equal(t, expected, dumpAuditIndexKeys(t, rs))
		cursor, err := rs.ReadAuditProgress()
		require.NoError(t, err)
		require.Equal(t, uint64(3), cursor)
	}
	require.Equal(t, all, dumpAuditIndexKeys(t, rs), "reenabling includes all historical rows")
}

func TestAuditSelectionResetResumesAfterInterruption(t *testing.T) {
	t.Parallel()
	idx, main, rs := newIndexerForTest(t)
	for sequence := uint64(1); sequence <= 2; sequence++ {
		writeAuditEntry(t, main, &auditpb.AuditEntry{
			Sequence: sequence, Timestamp: &commonpb.Timestamp{Data: sequence},
			Idempotency: &commonpb.Idempotency{Key: "operator/create"},
		})
	}
	const horizon uint64 = 11
	setAppliedIndex(t, main, horizon)
	_, err := idx.ProcessOnce(t.Context())
	require.NoError(t, err)
	progress, err := rs.ReadAuditRaftProgress()
	require.NoError(t, err)
	require.Equal(t, horizon, progress)
	all := dumpAuditIndexKeys(t, rs)
	require.NotEmpty(t, all)

	disabled := readstore.AuditFieldBit(readstore.AuditFieldTimestamp)
	config := Config{BatchSize: 1, DisabledFields: disabled}
	next := New(config, main, rs, idx.logger, idx.meter)
	require.NoError(t, next.reset()) // Crash boundary before the first replay batch.
	marker, err := rs.ReadAuditDisabledFields()
	require.NoError(t, err)
	require.Equal(t, disabled, marker)
	require.Empty(t, dumpAuditIndexKeys(t, rs))
	cursor, err := rs.ReadAuditProgress()
	require.NoError(t, err)
	require.Zero(t, cursor)
	progress, err = rs.ReadAuditRaftProgress()
	require.NoError(t, err)
	require.Zero(t, progress)

	handle, err := main.NewReadHandle()
	require.NoError(t, err)
	defer func() { require.NoError(t, handle.Close()) }()
	_, advanced, err := next.processBatch(t.Context(), handle, cursor, 2, horizon)
	require.NoError(t, err)
	require.True(t, advanced)
	cursor, err = rs.ReadAuditProgress()
	require.NoError(t, err)
	require.Equal(t, uint64(1), cursor)
	progress, err = rs.ReadAuditRaftProgress()
	require.NoError(t, err)
	require.Zero(t, progress)

	restarted := New(config, main, rs, idx.logger, idx.meter)
	require.NoError(t, restarted.boot(t.Context()))
	var expected [][]byte
	for _, key := range all {
		if key[2] != readstore.AuditFieldTimestamp {
			expected = append(expected, key)
		}
	}
	require.Equal(t, expected, dumpAuditIndexKeys(t, rs))
	cursor, err = rs.ReadAuditProgress()
	require.NoError(t, err)
	require.Equal(t, uint64(2), cursor)
	progress, err = rs.ReadAuditRaftProgress()
	require.NoError(t, err)
	require.Equal(t, horizon, progress)
}

func TestAuditFieldReenableIncludesWritesWhileDisabled(t *testing.T) {
	t.Parallel()
	idx, main, rs := newIndexerForTest(t)
	disabled := readstore.AuditFieldBit(readstore.AuditFieldIdempotencyKey)
	idx = New(Config{DisabledFields: disabled}, main, rs, idx.logger, idx.meter)
	for sequence := uint64(1); sequence <= 2; sequence++ {
		writeAuditEntry(t, main, &auditpb.AuditEntry{Sequence: sequence, Idempotency: &commonpb.Idempotency{Key: "operator/create"}})
		_, err := idx.ProcessOnce(t.Context())
		require.NoError(t, err)
	}
	for _, key := range dumpAuditIndexKeys(t, rs) {
		require.NotEqual(t, readstore.AuditFieldIdempotencyKey, key[2])
	}
	idx = New(Config{}, main, rs, idx.logger, idx.meter)
	require.NoError(t, idx.boot(t.Context()))
	sequences, err := rs.AuditSeqsByString(readstore.AuditFieldIdempotencyKey, "operator/create")
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 2}, sequences)
}

func TestAuditSelectionChangeConcurrentCatchup(t *testing.T) {
	t.Parallel()
	idx, main, rs := newIndexerForTest(t)
	writeAuditEntry(t, main, &auditpb.AuditEntry{Sequence: 1, Timestamp: &commonpb.Timestamp{Data: 42}})
	_, err := idx.ProcessOnce(t.Context())
	require.NoError(t, err)
	idx = New(Config{DisabledFields: readstore.AuditFieldBit(readstore.AuditFieldTimestamp)}, main, rs, idx.logger, idx.meter)
	start := make(chan struct{})
	results := make(chan error, 2)
	for range 2 {
		go func() { <-start; _, err := idx.ProcessOnce(t.Context()); results <- err }()
	}
	close(start)
	for range 2 {
		require.NoError(t, <-results)
	}
	require.NotEmpty(t, dumpAuditIndexKeys(t, rs))
	for _, key := range dumpAuditIndexKeys(t, rs) {
		require.NotEqual(t, readstore.AuditFieldTimestamp, key[2])
	}
	cursor, err := rs.ReadAuditProgress()
	require.NoError(t, err)
	require.Equal(t, uint64(1), cursor)
}
