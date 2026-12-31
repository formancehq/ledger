package readstore

import (
	"bytes"
	"context"
	"io"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func seedTestPrimary(t *testing.T) *dal.Store {
	t.Helper()
	s, err := dal.OpenDirect(t.TempDir(), logging.NopZap())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	batch := s.OpenWriteSession()
	kb := dal.NewKeyBuilder()
	// Key 8 has a matching explicit sequence. Key 9 uses the current
	// key-only encoding. Key 6 deliberately contradicts its stored value.
	for seq, stored := range map[uint64]uint64{6: 7, 8: 8, 9: 0} {
		require.NoError(t, batch.SetProto(kb.Reset().PutDefaultBucketZonePrefix(dal.BucketZoneHistory, dal.SubHistoryLog).PutUint64(seq).Build(), &commonpb.Log{Sequence: stored, Payload: &commonpb.LogPayload{}}))
	}
	for seq := uint64(1); seq <= 8; seq++ {
		entry := &auditpb.AuditEntry{Sequence: seq, Outcome: &auditpb.AuditEntry_Success{Success: &auditpb.AuditSuccess{}}}
		if seq == 5 {
			entry.GetSuccess().MinLogSequence = 1
			entry.GetSuccess().MaxLogSequence = 8
		}
		if seq == 8 {
			entry.Outcome = &auditpb.AuditEntry_Failure{Failure: &auditpb.AuditFailure{}}
		}
		if seq == 6 {
			entry.GetSuccess().MinLogSequence = 9
			entry.GetSuccess().MaxLogSequence = 9
		}
		require.NoError(t, batch.SetProto(kb.Reset().PutDefaultBucketZonePrefix(dal.BucketZoneHistory, dal.SubHistoryAudit).PutUint64(seq).Build(), entry))
	}
	require.NoError(t, batch.Commit())

	return s
}

func seedTestCheckpoint(t *testing.T, logSeq, auditSeq uint64) string {
	t.Helper()
	s := newTestStore(t)
	batch := s.NewBatch()
	require.NoError(t, s.WriteProgress(batch, logSeq))
	require.NoError(t, s.WriteBusinessAuditProgress(batch, auditSeq))
	require.NoError(t, s.WriteRaftProgress(batch, 42))
	require.NoError(t, s.WriteAuditRaftProgress(batch, 40))
	for field := AuditFieldOutcome; field <= AuditFieldIdempotencyKey; field++ {
		require.NoError(t, WriteAuditFieldState(batch, field, AuditFieldState{CreatedAt: uint64(field), Sequence: auditSeq, AppliedIndex: 39}))
	}
	require.NoError(t, s.WriteBackfillCursor(batch, []byte("task"), []byte("pos")))
	require.NoError(t, batch.Commit())
	dir := filepath.Join(t.TempDir(), "readindex")
	require.NoError(t, s.CreateCheckpoint(dir))

	return dir
}

func TestRestoreSeedKeepsNativeCursorsButClearsSourceCertificates(t *testing.T) {
	t.Parallel()
	primary := seedTestPrimary(t)
	dir := seedTestCheckpoint(t, 8, 5)
	logger := logging.NopZap()
	require.NoError(t, ValidateBackupSeed(t.Context(), dir, logger, primary, 9, 6))

	// A retry can see an already prepared private checkpoint after a crash.
	for range 2 {
		require.NoError(t, PrepareRestoreSeed(t.Context(), dir, logger, primary, 9, 6))
	}
	s, err := OpenReadOnly(dir, logger)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	for _, tc := range []struct {
		key  Uint64Cursor
		want uint64
	}{{progressCursor, 8}, {businessAuditCursor, 5}, {readRaftCursor, 0}, {auditRaftCursor, 0}} {
		got, err := tc.key.Read(s.db)
		require.NoError(t, err)
		require.Equal(t, tc.want, got, "key %x", tc.key.key)
	}
	for field := AuditFieldOutcome; field <= AuditFieldIdempotencyKey; field++ {
		state, err := ReadAuditFieldState(s.db, field)
		require.NoError(t, err)
		require.Equal(t, AuditFieldState{CreatedAt: uint64(field), Sequence: 5}, state)
	}
	position, found := s.ReadBackfillCursor([]byte("task"))
	require.True(t, found)
	require.Equal(t, []byte("pos"), position)
}

func TestRestoreSeedRejectsUncoveredCursorsBeforeChangingCertificates(t *testing.T) {
	t.Parallel()
	primary := seedTestPrimary(t)
	deleteSeedAudit(t, primary, 3)
	for _, tc := range []struct {
		name       string
		log, audit uint64
		wantErr    string
	}{
		{"log ahead", 10, 5, "log cursor 10 exceeds full checkpoint head 9"},
		{"audit ahead", 8, 7, "audit cursor 7 exceeds full checkpoint head 6"},
		{"missing shared cursor", 8, 0, "log watermark without a shared audit cursor"},
		{"partial fold", 8, 6, "audit 6 ends at log 9, inconsistent with log watermark 8"},
		{"conflicting log sequence", 6, 5, "log cursor 6 has no matching record"},
		{"missing log", 7, 5, "log cursor 7 has no matching record"},
		{"log before first emitting audit", 8, 2, "audit prefix has no logs"},
		{"missing prior audit", 0, 4, "audit cursor 3 has no matching record"},
		{"missing audit", 8, 3, "audit cursor 3 has no matching record"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := seedTestCheckpoint(t, tc.log, tc.audit)
			require.ErrorContains(t, PrepareRestoreSeed(t.Context(), dir, logging.NopZap(), primary, 9, 6), tc.wantErr)
			s, err := OpenReadOnly(dir, logging.NopZap())
			require.NoError(t, err)
			defer func() { require.NoError(t, s.Close()) }()
			got, err := s.ReadRaftProgress()
			require.NoError(t, err)
			require.Equal(t, uint64(42), got)
			state, err := ReadAuditFieldState(s.db, AuditFieldOutcome)
			require.NoError(t, err)
			require.EqualValues(t, 39, state.AppliedIndex)
		})
	}
}

func TestRestoreSeedKeepsAuditProgressBeforeFirstLog(t *testing.T) {
	t.Parallel()
	primary := seedTestPrimary(t)
	dir := seedTestCheckpoint(t, 0, 4)
	require.NoError(t, PrepareRestoreSeed(t.Context(), dir, logging.NopZap(), primary, 9, 6))

	s, err := OpenReadOnly(dir, logging.NopZap())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	logSeq, err := s.ReadProgress()
	require.NoError(t, err)
	require.Zero(t, logSeq)
	auditSeq, err := s.ReadAuditProgress()
	require.NoError(t, err)
	require.EqualValues(t, 4, auditSeq)
}

func TestRestoreSeedReadsLogSequenceFromKey(t *testing.T) {
	t.Parallel()
	primary := seedTestPrimary(t)
	dir := seedTestCheckpoint(t, 9, 6)
	require.NoError(t, ValidateBackupSeed(t.Context(), dir, logging.NopZap(), primary, 9, 6))
	require.NoError(t, PrepareRestoreSeed(t.Context(), dir, logging.NopZap(), primary, 9, 6))
}

func TestRestoreSeedTrailingNonEmittingAudits(t *testing.T) {
	t.Parallel()
	primary := seedTestPrimary(t)
	logger := logging.NopZap()
	for _, seq := range []uint64{7, 8} {
		dir := seedTestCheckpoint(t, 9, seq)
		require.NoError(t, ValidateBackupSeed(t.Context(), dir, logger, primary, 9, 8))
		for _, watermark := range []uint64{0, 8} {
			bad := seedTestCheckpoint(t, watermark, seq)
			require.ErrorContains(t, ValidateBackupSeed(t.Context(), bad, logger, primary, 9, 8), "audit 6 ends at log 9")
			require.ErrorContains(t, PrepareRestoreSeed(t.Context(), bad, logger, primary, 9, 8), "audit 6 ends at log 9")
		}
	}
}

func deleteSeedAudit(t *testing.T, primary *dal.Store, seq uint64) {
	t.Helper()
	batch := primary.OpenWriteSession()
	require.NoError(t, batch.DeleteKey(dal.NewKeyBuilder().PutDefaultBucketZonePrefix(dal.BucketZoneHistory, dal.SubHistoryAudit).PutUint64(seq).Build()))
	require.NoError(t, batch.Commit())
}

type cancelSeedScan struct {
	dal.PebbleGetter

	cancel context.CancelFunc
	at     []byte
	reads  int
}

func (c *cancelSeedScan) Get(key []byte) ([]byte, io.Closer, error) {
	c.reads++
	if bytes.Equal(key, c.at) {
		c.cancel()
	}

	return c.PebbleGetter.Get(key)
}

func TestRestoreSeedCancelsDuringAuditPrefixScan(t *testing.T) {
	t.Parallel()
	primary := seedTestPrimary(t)
	dir := seedTestCheckpoint(t, 9, 8)
	logger := logging.NopZap()
	for _, check := range []func(context.Context, string, logging.Logger, dal.PebbleGetter, uint64, uint64) error{ValidateBackupSeed, PrepareRestoreSeed} {
		ctx, cancel := context.WithCancel(t.Context())
		reader := &cancelSeedScan{
			PebbleGetter: primary,
			cancel:       cancel,
			at:           dal.NewKeyBuilder().PutDefaultBucketZonePrefix(dal.BucketZoneHistory, dal.SubHistoryAudit).PutUint64(7).Build(),
		}
		err := check(ctx, dir, logger, reader, 9, 8)
		cancel()
		require.ErrorIs(t, err, context.Canceled)
		// Read the log and audit anchors and one preceding no-log entry.
		require.Equal(t, 3, reader.reads)
	}
}

func TestBackupSeedFailureClassification(t *testing.T) {
	t.Parallel()
	primary := seedTestPrimary(t)
	logger := logging.NopZap()
	check := func(dir string) error {
		return ValidateBackupSeed(t.Context(), dir, logger, primary, 9, 8)
	}
	require.ErrorIs(t, check(t.TempDir()), ErrReadIndexUnavailable)
	require.ErrorIs(t, check(seedTestCheckpoint(t, 8, 8)), ErrReadIndexUnavailable)

	deleteSeedAudit(t, primary, 7)
	err := check(seedTestCheckpoint(t, 9, 8))
	require.ErrorContains(t, err, "audit cursor 7 has no matching record")
	require.NotErrorIs(t, err, ErrReadIndexUnavailable)
}
