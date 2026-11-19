package readstore

import (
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
		require.NoError(t, batch.SetProto(kb.Reset().PutZonePrefix(dal.ZoneHistory, dal.SubHistoryLog).PutUint64(seq).Build(), &commonpb.Log{Sequence: stored, Payload: &commonpb.LogPayload{}}))
	}
	for seq := uint64(4); seq <= 6; seq++ {
		entry := &auditpb.AuditEntry{Sequence: seq, Outcome: &auditpb.AuditEntry_Success{Success: &auditpb.AuditSuccess{}}}
		if seq == 6 {
			entry.GetSuccess().MinLogSequence = 9
			entry.GetSuccess().MaxLogSequence = 9
		}
		require.NoError(t, batch.SetProto(kb.Reset().PutZonePrefix(dal.ZoneHistory, dal.SubHistoryAudit).PutUint64(seq).Build(), entry))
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
	require.NoError(t, ValidateBackupSeed(dir, logger, primary, 9, 6))

	// A retry can see an already prepared private checkpoint after a crash.
	for range 2 {
		require.NoError(t, PrepareRestoreSeed(dir, logger, primary, 9, 6))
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
	position, found := s.ReadBackfillCursor([]byte("task"))
	require.True(t, found)
	require.Equal(t, []byte("pos"), position)
}

func TestRestoreSeedRejectsUncoveredCursorsBeforeChangingCertificates(t *testing.T) {
	t.Parallel()
	primary := seedTestPrimary(t)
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
		{"missing audit", 8, 3, "audit cursor 3 has no matching record"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := seedTestCheckpoint(t, tc.log, tc.audit)
			require.ErrorContains(t, PrepareRestoreSeed(dir, logging.NopZap(), primary, 9, 6), tc.wantErr)
			s, err := OpenReadOnly(dir, logging.NopZap())
			require.NoError(t, err)
			defer func() { require.NoError(t, s.Close()) }()
			got, err := s.ReadRaftProgress()
			require.NoError(t, err)
			require.Equal(t, uint64(42), got)
		})
	}
}

func TestRestoreSeedKeepsAuditProgressBeforeFirstLog(t *testing.T) {
	t.Parallel()
	primary := seedTestPrimary(t)
	dir := seedTestCheckpoint(t, 0, 4)
	require.NoError(t, PrepareRestoreSeed(dir, logging.NopZap(), primary, 9, 6))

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
	require.NoError(t, ValidateBackupSeed(dir, logging.NopZap(), primary, 9, 6))
	require.NoError(t, PrepareRestoreSeed(dir, logging.NopZap(), primary, 9, 6))
}
