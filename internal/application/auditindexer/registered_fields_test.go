package auditindexer

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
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

func TestRegisteredLogSequenceBackfillRetriesWithoutCertifyingPartialBatch(t *testing.T) {
	t.Parallel()
	idx, primary, peer := newIndexerForTest(t)
	registry := attributes.New().Index
	worker := New(Config{IndexRegistry: registry, BatchSize: 2}, primary, peer, idx.logger, idx.meter)
	id := indexes.AuditID(commonpb.AuditField_AUDIT_FIELD_LOG_SEQUENCE)
	const field, createdAt = readstore.AuditFieldLogSeq, 100
	for seq := uint64(1); seq <= 2; seq++ {
		writeAuditEntry(t, primary, &auditpb.AuditEntry{Sequence: seq})
	}
	itemKey := func(seq uint64) []byte {
		return dal.NewKeyBuilder().PutZonePrefix(dal.ZoneHistory, dal.SubHistoryAuditItem).PutUint64(seq).PutUint32(0).Build()
	}
	batch := primary.OpenWriteSession()
	require.NoError(t, batch.SetProto(itemKey(1), &auditpb.AuditItem{LogSequence: 10}))
	require.NoError(t, batch.SetBytes(itemKey(2), []byte{0x80}))
	require.NoError(t, batch.Commit())
	setAppliedIndex(t, primary, 10)
	_, err := worker.ProcessOnce(t.Context())
	require.NoError(t, err)
	certificate, err := peer.ReadAuditRaftProgress()
	require.NoError(t, err)
	require.Equal(t, uint64(10), certificate)

	batch = primary.OpenWriteSession()
	_, err = registry.Set(batch, indexes.KeyFor("", id).Bytes(), &commonpb.Index{
		Id: id, CreatedAt: &commonpb.Timestamp{Data: createdAt}, ForwardEncodingVersion: 1,
	})
	require.NoError(t, err)
	require.NoError(t, batch.Commit())
	setAppliedIndex(t, primary, 11)
	_, err = worker.ProcessOnce(t.Context())
	require.ErrorContains(t, err, "unmarshaling audit item")
	certificate, err = peer.ReadAuditRaftProgress()
	require.NoError(t, err)
	require.Zero(t, certificate)
	progress, err := readstore.ReadAuditFieldState(peer.DB(), field)
	require.NoError(t, err)
	require.Equal(t, readstore.AuditFieldState{CreatedAt: createdAt}, progress)
	require.Empty(t, dumpAuditIndexKeys(t, peer))

	batch = primary.OpenWriteSession()
	require.NoError(t, batch.SetProto(itemKey(2), &auditpb.AuditItem{LogSequence: 20}))
	require.NoError(t, batch.Commit())
	cursor, err := worker.ProcessOnce(t.Context())
	require.NoError(t, err)
	require.Equal(t, uint64(2), cursor)
	certificate, err = peer.ReadAuditRaftProgress()
	require.NoError(t, err)
	require.Equal(t, uint64(11), certificate)
	progress, err = readstore.ReadAuditFieldState(peer.DB(), field)
	require.NoError(t, err)
	require.Equal(t, readstore.AuditFieldState{CreatedAt: createdAt, Sequence: 2, AppliedIndex: 11}, progress)
	for _, seq := range []uint64{1, 2} {
		got, err := peer.AuditSeqsByUint64Range(field, seq*10, seq*10)
		require.NoError(t, err)
		require.Equal(t, []uint64{seq}, got)
	}
}
