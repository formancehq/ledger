package auditindexer

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

func TestRegisteredAuditFieldsBuildIndependently(t *testing.T) {
	t.Parallel()
	idx, primary, peer := newIndexerForTest(t)
	registry := attributes.New().Index
	cfg := Config{BatchSize: 1, IndexRegistry: registry}
	worker := New(cfg, primary, peer, idx.logger, idx.meter)
	timestamp := indexes.AuditID(commonpb.AuditField_AUDIT_FIELD_TIMESTAMP)
	idempotency := indexes.AuditID(commonpb.AuditField_AUDIT_FIELD_IDEMPOTENCY_KEY)
	for seq := uint64(1); seq <= 3; seq++ {
		writeAuditEntry(t, primary, &auditpb.AuditEntry{
			Sequence: seq, Timestamp: &commonpb.Timestamp{Data: 42},
			Idempotency: &commonpb.Idempotency{Key: "key"},
		})
	}
	setAppliedIndex(t, primary, 10)
	_, err := worker.ProcessOnce(t.Context())
	require.NoError(t, err)
	require.Empty(t, dumpAuditIndexKeys(t, peer))

	create := func(id *commonpb.IndexID, date uint64) {
		t.Helper()
		batch := primary.OpenWriteSession()
		_, err := registry.Set(batch, indexes.KeyFor("", id).Bytes(), &commonpb.Index{
			Id: id, CreatedAt: &commonpb.Timestamp{Data: date}, ForwardEncodingVersion: 1,
		})
		require.NoError(t, err)
		require.NoError(t, batch.Commit())
	}
	fieldState := func(field byte) readstore.AuditFieldState {
		t.Helper()
		value, err := readstore.ReadAuditFieldState(peer.DB(), field)
		require.NoError(t, err)

		return value
	}

	create(timestamp, 100)
	setAppliedIndex(t, primary, 11)
	require.NoError(t, worker.CatchUpRegisteredFields(t.Context()))
	require.Equal(t, readstore.AuditFieldState{CreatedAt: 100, Sequence: 3, AppliedIndex: 11}, fieldState(readstore.AuditFieldTimestamp))

	create(idempotency, 101)
	setAppliedIndex(t, primary, 12)
	_, err = worker.ProcessOnce(t.Context())
	require.NoError(t, err)
	require.Equal(t, readstore.AuditFieldState{CreatedAt: 100, Sequence: 3, AppliedIndex: 12}, fieldState(readstore.AuditFieldTimestamp))
	require.Equal(t, readstore.AuditFieldState{CreatedAt: 101, Sequence: 1}, fieldState(readstore.AuditFieldIdempotencyKey))

	worker = New(cfg, primary, peer, idx.logger, idx.meter)
	require.NoError(t, worker.CatchUpRegisteredFields(t.Context()))
	got, err := peer.AuditSeqsByString(readstore.AuditFieldIdempotencyKey, "key")
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 2, 3}, got)

	batch := primary.OpenWriteSession()
	require.NoError(t, registry.Delete(batch, indexes.KeyFor("", idempotency).Bytes()))
	require.NoError(t, batch.Commit())
	setAppliedIndex(t, primary, 13)
	_, err = worker.ProcessOnce(t.Context())
	require.NoError(t, err)
	require.Zero(t, fieldState(readstore.AuditFieldIdempotencyKey))
	require.Equal(t, uint64(13), fieldState(readstore.AuditFieldTimestamp).AppliedIndex)
	got, err = peer.AuditSeqsByString(readstore.AuditFieldIdempotencyKey, "key")
	require.NoError(t, err)
	require.Empty(t, got)
}
