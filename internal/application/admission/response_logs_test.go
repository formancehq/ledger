package admission

import (
	"bytes"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

type responseAuditReadCounter struct {
	dal.PebbleReader

	auditKey []byte
	reads    int
}

func (c *responseAuditReadCounter) Get(key []byte) ([]byte, io.Closer, error) {
	if bytes.Equal(key, c.auditKey) {
		c.reads++
	}

	return c.PebbleReader.Get(key)
}

func TestResolveResponseLogsReadsOwningAuditRecordOnce(t *testing.T) {
	t.Parallel()
	store := createTestStore(t)
	const auditSeq, logCount = 7, 64
	keys := dal.NewKeyBuilder()
	auditKey := keys.PutZonePrefix(dal.ZoneHistory, dal.SubHistoryAudit).PutUint64(auditSeq).Build()
	locator := dal.EncodeLogRangeReference(auditSeq)
	effects := &auditpb.AuditEffects{}
	references := make([]*raftcmdpb.CreatedLogOrReference, 0, logCount)
	batch := store.OpenWriteSession()
	for seq := uint64(1); seq <= logCount; seq++ {
		effects.Logs = append(effects.Logs, &commonpb.Log{})
		references = append(references, &raftcmdpb.CreatedLogOrReference{
			Type: &raftcmdpb.CreatedLogOrReference_ReferenceSequence{ReferenceSequence: seq},
		})
	}
	logKey := keys.PutZonePrefix(dal.ZoneHistory, dal.SubHistoryLog).PutUint64(logCount).Build()
	require.NoError(t, batch.SetBytes(logKey, locator[:]))
	require.NoError(t, batch.SetProto(auditKey, &auditpb.AuditRecord{
		Entry: &auditpb.AuditEntry{Sequence: auditSeq, Timestamp: &commonpb.Timestamp{}, Outcome: &auditpb.AuditEntry_Success{
			Success: &auditpb.AuditSuccess{MinLogSequence: 1, MaxLogSequence: logCount},
		}},
		Effects: effects, EffectsHash: effects.Digest(),
	}))
	require.NoError(t, batch.Commit())

	handle, err := store.NewReadHandle()
	require.NoError(t, err)
	defer func() { require.NoError(t, handle.Close()) }()

	reader := &responseAuditReadCounter{PebbleReader: handle, auditKey: auditKey}
	opens := 0
	logs, err := resolveResponseLogs(t.Context(), references, func() (dal.PebbleReader, error) {
		opens++

		return reader, nil
	})
	require.NoError(t, err)
	require.Len(t, logs, logCount)
	for index, log := range logs {
		require.Equal(t, uint64(index+1), log.GetSequence())
	}
	require.Equal(t, 1, opens)
	require.Equal(t, 1, reader.reads)
}
