package indexbuilder

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/signal"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

func TestRegisteredAuditFieldsBuildIndependently(t *testing.T) {
	t.Parallel()
	builder := newTestBuilderWithStore(t)
	primary, peer, registry := builder.pebbleStore, builder.readStore, builder.attrs.Index
	worker := registeredAuditProjection{readStore: peer, registry: registry, batchSize: 1}
	timestamp := indexes.AuditID(commonpb.AuditField_AUDIT_FIELD_TIMESTAMP)
	idempotency := indexes.AuditID(commonpb.AuditField_AUDIT_FIELD_IDEMPOTENCY_KEY)
	for seq := uint64(1); seq <= 3; seq++ {
		writeRegisteredFieldsTestAudit(t, primary, &auditpb.AuditEntry{
			Sequence: seq, Timestamp: &commonpb.Timestamp{Data: 42},
			Idempotency: &commonpb.Idempotency{Key: "key"},
		})
	}
	setRegisteredFieldsTestAppliedIndex(t, primary, 10)
	_, err := processRegisteredFieldsTest(t, primary, worker)
	require.NoError(t, err)
	require.Empty(t, peer.DumpAuditIndexKeysForTest())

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
	setRegisteredFieldsTestAppliedIndex(t, primary, 11)
	require.NoError(t, CatchUpAuditSearch(t.Context(), primary, peer, registry, 1))
	require.Equal(t, readstore.AuditFieldState{CreatedAt: 100, Sequence: 3, AppliedIndex: 11}, fieldState(readstore.AuditFieldTimestamp))

	create(idempotency, 101)
	setRegisteredFieldsTestAppliedIndex(t, primary, 12)
	_, err = processRegisteredFieldsTest(t, primary, worker)
	require.NoError(t, err)
	require.Equal(t, readstore.AuditFieldState{CreatedAt: 100, Sequence: 3, AppliedIndex: 12}, fieldState(readstore.AuditFieldTimestamp))
	require.Equal(t, readstore.AuditFieldState{CreatedAt: 101, Sequence: 1}, fieldState(readstore.AuditFieldIdempotencyKey))

	require.NoError(t, CatchUpAuditSearch(t.Context(), primary, peer, registry, 1))
	got, err := peer.AuditSeqsByString(readstore.AuditFieldIdempotencyKey, "key")
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 2, 3}, got)

	batch := primary.OpenWriteSession()
	require.NoError(t, registry.Delete(batch, indexes.KeyFor("", idempotency).Bytes()))
	require.NoError(t, batch.Commit())
	setRegisteredFieldsTestAppliedIndex(t, primary, 13)
	_, err = processRegisteredFieldsTest(t, primary, worker)
	require.NoError(t, err)
	require.Zero(t, fieldState(readstore.AuditFieldIdempotencyKey))
	require.Equal(t, uint64(13), fieldState(readstore.AuditFieldTimestamp).AppliedIndex)
	got, err = peer.AuditSeqsByString(readstore.AuditFieldIdempotencyKey, "key")
	require.NoError(t, err)
	require.Empty(t, got)
}

func TestRegisteredLogSequenceBackfillRetriesWithoutCertifyingPartialBatch(t *testing.T) {
	t.Parallel()
	builder := newTestBuilderWithStore(t)
	primary, peer, registry := builder.pebbleStore, builder.readStore, builder.attrs.Index
	worker := registeredAuditProjection{readStore: peer, registry: registry, batchSize: 2}
	id := indexes.AuditID(commonpb.AuditField_AUDIT_FIELD_LOG_SEQUENCE)
	const field, createdAt = readstore.AuditFieldLogSeq, 100
	for seq := uint64(1); seq <= 2; seq++ {
		writeRegisteredFieldsTestAudit(t, primary, &auditpb.AuditEntry{Sequence: seq, OrderCount: 1})
	}
	itemKey := func(seq uint64) []byte {
		return dal.NewKeyBuilder().PutDefaultBucketZonePrefix(dal.BucketZoneHistory, dal.SubHistoryAuditItem).PutUint64(seq).PutUint32(0).Build()
	}
	batch := primary.OpenWriteSession()
	require.NoError(t, batch.SetProto(itemKey(1), &auditpb.AuditItem{LogSequence: 10}))
	require.NoError(t, batch.SetBytes(itemKey(2), []byte{0x80}))
	require.NoError(t, batch.Commit())
	setRegisteredFieldsTestAppliedIndex(t, primary, 10)
	_, err := processRegisteredFieldsTest(t, primary, worker)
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
	setRegisteredFieldsTestAppliedIndex(t, primary, 11)
	_, err = processRegisteredFieldsTest(t, primary, worker)
	require.ErrorContains(t, err, "unmarshaling audit item")
	certificate, err = peer.ReadAuditRaftProgress()
	require.NoError(t, err)
	require.Zero(t, certificate)
	progress, err := readstore.ReadAuditFieldState(peer.DB(), field)
	require.NoError(t, err)
	require.Equal(t, readstore.AuditFieldState{CreatedAt: createdAt}, progress)
	require.Empty(t, peer.DumpAuditIndexKeysForTest())

	batch = primary.OpenWriteSession()
	require.NoError(t, batch.SetProto(itemKey(2), &auditpb.AuditItem{LogSequence: 20}))
	require.NoError(t, batch.Commit())
	cursor, err := processRegisteredFieldsTest(t, primary, worker)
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

func processRegisteredFieldsTest(t *testing.T, primary *dal.Store, projection registeredAuditProjection) (uint64, error) {
	t.Helper()
	handle, err := primary.NewReadHandle()
	require.NoError(t, err)
	defer func() { require.NoError(t, handle.Close()) }()
	head, err := query.ReadLastAuditSequence(handle)
	require.NoError(t, err)
	horizon, err := query.ReadLastAppliedIndex(handle)
	require.NoError(t, err)

	return projection.backfillRegisteredFields(t.Context(), handle, head, horizon)
}

func writeRegisteredFieldsTestAudit(t *testing.T, primary *dal.Store, entry *auditpb.AuditEntry) {
	t.Helper()
	batch := primary.OpenWriteSession()
	key := dal.NewKeyBuilder().PutDefaultBucketZonePrefix(dal.BucketZoneHistory, dal.SubHistoryAudit).PutUint64(entry.GetSequence()).Build()
	require.NoError(t, batch.SetProto(key, entry))
	require.NoError(t, batch.Commit())
}

func setRegisteredFieldsTestAppliedIndex(t *testing.T, primary *dal.Store, index uint64) {
	t.Helper()
	batch := primary.OpenWriteSession()
	require.NoError(t, state.SetAppliedIndex(batch, index))
	require.NoError(t, batch.Commit())
}

func TestLiveAuditBackfillCertifiesPinnedTargetWhileAuditHeadAdvances(t *testing.T) {
	t.Parallel()
	b := newTestBuilderWithStore(t)
	b.notifications = signal.NewNotifications()
	b.auditBatchSize = 1
	b.readStore.UseRegisteredAuditIndexes()
	const field, createdAt = readstore.AuditFieldIdempotencyKey, 100
	appendAudit := func(sequence uint64) {
		t.Helper()
		writeRegisteredFieldsTestAudit(t, b.pebbleStore, &auditpb.AuditEntry{
			Sequence:    sequence,
			Outcome:     &auditpb.AuditEntry_Failure{Failure: &auditpb.AuditFailure{}},
			Idempotency: &commonpb.Idempotency{Key: "key"},
		})
	}
	for seq := uint64(1); seq <= 3; seq++ {
		appendAudit(seq)
	}
	setRegisteredFieldsTestAppliedIndex(t, b.pebbleStore, 10)
	_, err := b.processLogs(t.Context(), 0, time.Time{})
	require.NoError(t, err)

	id := indexes.AuditID(commonpb.AuditField_AUDIT_FIELD_IDEMPOTENCY_KEY)
	batch := b.pebbleStore.OpenWriteSession()
	_, err = b.attrs.Index.Set(batch, indexes.KeyFor("", id).Bytes(), &commonpb.Index{
		Id: id, CreatedAt: &commonpb.Timestamp{Data: createdAt}, ForwardEncodingVersion: 1,
	})
	require.NoError(t, err)
	require.NoError(t, state.SetAppliedIndex(batch, 11))
	require.NoError(t, batch.Commit())
	processAndCheck := func(wantCursor, wantCertificate uint64) {
		t.Helper()
		_, err := b.processLogs(t.Context(), 0, time.Time{})
		require.NoError(t, err)
		got, err := readstore.ReadAuditFieldState(b.readStore.DB(), field)
		require.NoError(t, err)
		require.Equal(t, readstore.AuditFieldState{
			CreatedAt: createdAt, Sequence: wantCursor, AppliedIndex: wantCertificate,
		}, got)
	}
	processAndCheck(1, 0)
	appendAudit(4)
	setRegisteredFieldsTestAppliedIndex(t, b.pebbleStore, 12)
	processAndCheck(2, 0)
	appendAudit(5)
	setRegisteredFieldsTestAppliedIndex(t, b.pebbleStore, 13)
	processAndCheck(3, 11)
	require.EqualValues(t, 5, b.lastAuditSequence.Load())
	got, err := b.readStore.AuditSeqsByString(field, "key")
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 2, 3}, got)

	appendAudit(6)
	setRegisteredFieldsTestAppliedIndex(t, b.pebbleStore, 14)
	processAndCheck(4, 11)
	appendAudit(7)
	setRegisteredFieldsTestAppliedIndex(t, b.pebbleStore, 15)
	processAndCheck(5, 11)
	appendAudit(8)
	setRegisteredFieldsTestAppliedIndex(t, b.pebbleStore, 16)
	processAndCheck(6, 14)
	require.EqualValues(t, 8, b.lastAuditSequence.Load())
}
