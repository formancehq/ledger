package ctrl

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/application/events"
	"github.com/formancehq/ledger/v3/internal/application/mirror"
	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
	"github.com/formancehq/ledger/v3/internal/pkg/sensitive"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/proto/signaturepb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

var historicalTestRedactor = sensitive.NewService(events.PublicRedactionStrategies(), mirror.PublicRedactionStrategies())

func testProjectHistoricalLog(log *commonpb.Log) (*commonpb.Log, error) {
	return projectHistoricalLog(historicalTestRedactor, log)
}

func testProjectHistoricalAudit(entry *auditpb.AuditEntry) (*auditpb.AuditEntryView, error) {
	return sensitive.ProjectAuditEntry(historicalTestRedactor, entry, entry.GetItems()), nil
}

func TestDefaultControllerGetLogReturnsProjectionWithoutMutatingStore(t *testing.T) {
	t.Parallel()

	store := newCtrlTestStore(t)
	config, secrets := secretBearingSinkConfigs()
	stored := &commonpb.Log{
		Sequence: 7,
		Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_AddedEventsSink{
			AddedEventsSink: &commonpb.AddedEventsSinkLog{Config: config[1]},
		}},
	}
	batch := store.OpenWriteSession()
	require.NoError(t, state.AppendLogs(batch, []*commonpb.Log{stored}))
	require.NoError(t, batch.Commit())

	projected, err := newSecretProjectionTestController(store).GetLog(context.Background(), stored.GetSequence())
	require.NoError(t, err)
	require.NotContains(t, projected.String(), secrets[1])
	require.Nil(t, projected.GetResponseSignature())

	handle, err := store.NewReadHandle()
	require.NoError(t, err)
	t.Cleanup(func() { _ = handle.Close() })

	authoritative, err := query.ReadLogBySequence(context.Background(), handle, stored.GetSequence())
	require.NoError(t, err)
	require.Contains(t, authoritative.String(), secrets[1])
	require.Nil(t, authoritative.GetResponseSignature())
}

func TestDefaultControllerListLogsOmitsUnknownPayloadFieldsWithoutMutatingStore(t *testing.T) {
	t.Parallel()

	const ledger = "unknown-fields"
	const canary = "future-log-secret-canary"
	logger := logging.FromContext(logging.TestingContext())
	store := newCtrlTestStore(t)
	payload := &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_FillGap{FillGap: &commonpb.FilledGapLog{}}}
	payload.ProtoReflect().SetUnknown(protowire.AppendBytes(protowire.AppendTag(nil, 1000, protowire.BytesType), []byte(canary)))
	stored := &commonpb.Log{Sequence: 1, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_Apply{Apply: &commonpb.ApplyLedgerLog{
		LedgerName: ledger, Log: &commonpb.LedgerLog{Id: 1, Data: payload},
	}}}}

	batch := store.OpenWriteSession()
	require.NoError(t, state.SaveLedger(batch, ledger, &commonpb.LedgerInfo{Name: ledger}))
	require.NoError(t, state.AppendLogs(batch, []*commonpb.Log{stored}))
	require.NoError(t, state.SetAppliedIndex(batch, 1))
	require.NoError(t, batch.Commit())

	rs, err := readstore.New(t.TempDir(), logger, readstore.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = rs.Close() })
	indexBatch := rs.NewBatch()
	wb := readstore.NewWriteBatch()
	wb.Init(indexBatch)
	require.NoError(t, wb.WriteLedgerLogIndex(dal.NewKeyBuilder(), ledger, 1, 1))
	require.NoError(t, rs.WriteProgress(indexBatch, 1))
	require.NoError(t, rs.WriteRaftProgress(indexBatch, 1))
	require.NoError(t, indexBatch.Commit())
	rs.NotifyProgress()

	handle, err := store.NewReadHandle()
	require.NoError(t, err)
	t.Cleanup(func() { _ = handle.Close() })
	authoritativeBefore, err := query.ReadLogBySequence(t.Context(), handle, 1)
	require.NoError(t, err)
	beforeBytes, err := authoritativeBefore.MarshalVT()
	require.NoError(t, err)
	require.Contains(t, string(beforeBytes), canary)

	ctrl := NewDefaultController(nil, store, logger, attributes.New(), rs, nil, noop.NewMeterProvider().Meter("test"), nil)
	listed, err := ctrl.ListLogs(t.Context(), ledger, 0, 10, nil, false)
	require.NoError(t, err)
	logs, err := cursor.Collect(listed)
	require.NoError(t, err)
	require.Len(t, logs, 1)
	require.Equal(t, uint64(1), logs[0].GetPayload().GetApply().GetLog().GetId())
	projectedBytes, err := logs[0].MarshalVT()
	require.NoError(t, err)
	require.NotContains(t, string(projectedBytes), canary)
	require.Empty(t, logs[0].GetPayload().GetApply().GetLog().GetData().ProtoReflect().GetUnknown())

	authoritativeAfter, err := query.ReadLogBySequence(t.Context(), handle, 1)
	require.NoError(t, err)
	afterBytes, err := authoritativeAfter.MarshalVT()
	require.NoError(t, err)
	require.Equal(t, beforeBytes, afterBytes)
}

func TestDefaultControllerGetAuditEntryReturnsProjectionWithoutMutatingStore(t *testing.T) {
	t.Parallel()

	store := newCtrlTestStore(t)
	config, secrets := secretBearingSinkConfigs()
	order := addSinkOrder(config[2])
	serializedOrder := processing.MarshalOrderBusinessIntent(order, nil)
	publicBatch, err := (&servicepb.ApplyBatch{Requests: []*servicepb.Request{{
		Type: &servicepb.Request_AddEventsSink{AddEventsSink: &servicepb.AddEventsSinkRequest{Config: config[2].CloneVT()}},
	}}}).MarshalVT()
	require.NoError(t, err)

	entry := &auditpb.AuditEntry{
		Sequence: 9, OrderCount: 1,
		Signature: &signaturepb.SignedApplyBatch{
			KeyId: "key", Signature: []byte("signature"), Payload: publicBatch,
		},
	}
	item := &auditpb.AuditItem{OrderIndex: 0, LogSequence: 12, SerializedOrder: serializedOrder}

	batch := store.OpenWriteSession()
	batch.KeyBuilder.PutDefaultBucketZonePrefix(dal.BucketZoneHistory, dal.SubHistoryAudit).PutUint64(entry.GetSequence())
	require.NoError(t, batch.SetProtoDeterministic(batch.KeyBuilder.Consume(), entry))
	batch.KeyBuilder.PutDefaultBucketZonePrefix(dal.BucketZoneHistory, dal.SubHistoryAuditItem).PutUint64(entry.GetSequence()).PutUint32(0)
	require.NoError(t, batch.SetProto(batch.KeyBuilder.Consume(), item))
	require.NoError(t, batch.Commit())

	projected, err := newSecretProjectionTestController(store).GetAuditEntry(context.Background(), entry.GetSequence())
	require.NoError(t, err)
	require.Len(t, projected.GetItems(), 1)
	require.EqualValues(t, 12, projected.GetItems()[0].GetLogSequence())
	require.Equal(t, "key", projected.GetSigningKeyId())

	handle, err := store.NewReadHandle()
	require.NoError(t, err)
	t.Cleanup(func() { _ = handle.Close() })

	authoritativeItems, err := query.ReadAuditItems(context.Background(), handle, entry.GetSequence())
	require.NoError(t, err)
	require.Contains(t, string(authoritativeItems[0].GetSerializedOrder()), secrets[2])
	authoritativeEntry, err := query.ReadAuditEntry(context.Background(), handle, entry.GetSequence())
	require.NoError(t, err)
	require.Contains(t, string(authoritativeEntry.GetSignature().GetPayload()), secrets[2])
}

func TestListAuditEntriesProjectsSignedSecretsOnDirectAndIndexedCheckpointPaths(t *testing.T) {
	t.Parallel()

	controller, rs := newAuditAlignmentController(t, 12)
	config := &commonpb.SinkConfig{Name: "sink", Type: &commonpb.SinkConfig_Http{Http: &commonpb.HttpSinkConfig{ // #nosec G101 -- Synthetic credential exercises historical redaction.
		Endpoint: "https://user:historical-password@hooks.example/events",
	}}}
	payload, err := (&servicepb.ApplyBatch{Requests: []*servicepb.Request{{
		Type: &servicepb.Request_AddEventsSink{AddEventsSink: &servicepb.AddEventsSinkRequest{Config: config}},
	}}}).MarshalVT()
	require.NoError(t, err)
	entry := &auditpb.AuditEntry{
		Sequence:  1,
		Ledgers:   []string{"main"},
		Outcome:   &auditpb.AuditEntry_Success{Success: &auditpb.AuditSuccess{}},
		Signature: &signaturepb.SignedApplyBatch{KeyId: "key", Signature: []byte("signature"), Payload: payload},
	}
	batch := controller.store.OpenWriteSession()
	key := dal.NewKeyBuilder().PutDefaultBucketZonePrefix(dal.BucketZoneHistory, dal.SubHistoryAudit).PutUint64(1).Build()
	require.NoError(t, batch.SetProto(key, entry))
	require.NoError(t, batch.Commit())

	indexBatch := rs.NewBatch()
	require.NoError(t, indexBatch.SetBytes(readstore.AuditIndexStringKey(dal.NewKeyBuilder(), readstore.AuditFieldLedger, "main", 1), nil))
	require.NoError(t, rs.WriteAuditProgress(indexBatch, 1))
	require.NoError(t, rs.WriteAuditRaftProgress(indexBatch, 12))
	require.NoError(t, indexBatch.Commit())

	checkpointDir := filepath.Join(t.TempDir(), "readindex")
	require.NoError(t, rs.CreateCheckpoint(checkpointDir))
	frozen, err := readstore.OpenReadOnly(checkpointDir, logging.NopZap())
	require.NoError(t, err)
	t.Cleanup(func() { _ = frozen.Close() })

	for _, tc := range []struct {
		name string
		list func() (cursor.Cursor[*auditpb.AuditEntryView], error)
	}{
		{name: "direct", list: func() (cursor.Cursor[*auditpb.AuditEntryView], error) {
			return controller.ListAuditEntries(context.Background(), 10, 0, nil, false)
		}},
		{name: "indexed checkpoint", list: func() (cursor.Cursor[*auditpb.AuditEntryView], error) {
			return controller.ListAuditEntriesFrom(context.Background(), controller.store, frozen, 10, 0, auditLedgerFilter("main"), false)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			listed, err := tc.list()
			require.NoError(t, err)
			entries, err := cursor.Collect(listed)
			require.NoError(t, err)
			require.Len(t, entries, 1)
			require.Equal(t, "key", entries[0].GetSigningKeyId())
			require.Empty(t, entries[0].GetItems())
		})
	}

	handle, err := controller.store.NewReadHandle()
	require.NoError(t, err)
	t.Cleanup(func() { _ = handle.Close() })
	stored, err := query.ReadAuditEntry(context.Background(), handle, 1)
	require.NoError(t, err)
	require.Equal(t, payload, stored.GetSignature().GetPayload())
	require.Equal(t, []byte("signature"), stored.GetSignature().GetSignature())
}

func newSecretProjectionTestController(store *dal.Store) *DefaultController {
	logger := logging.FromContext(logging.TestingContext())
	meter := noop.NewMeterProvider().Meter("test")

	return NewDefaultController(nil, store, logger, attributes.New(), nil, nil, meter, nil)
}

func TestProjectAuditEntryForReadProjectsCoordinatesAndOmitsSignedProof(t *testing.T) {
	t.Parallel()

	sinkConfigs, sinkSecrets := secretBearingSinkConfigs()
	mirrorSources, mirrorSecrets := secretBearingMirrorSources()

	var (
		items    []*auditpb.AuditItem
		requests []*servicepb.Request
	)

	for _, config := range sinkConfigs {
		order := addSinkOrder(config.CloneVT())
		items = append(items, &auditpb.AuditItem{
			OrderIndex:      uint32(len(items)),
			LogSequence:     uint64(len(items)) + 1,
			SerializedOrder: processing.MarshalOrderBusinessIntent(order, nil),
		})
		requests = append(requests, &servicepb.Request{Type: &servicepb.Request_AddEventsSink{
			AddEventsSink: &servicepb.AddEventsSinkRequest{Config: config.CloneVT()},
		}})
	}

	for _, source := range mirrorSources {
		order := createLedgerOrder(source.CloneVT())
		items = append(items, &auditpb.AuditItem{
			OrderIndex:      uint32(len(items)),
			LogSequence:     uint64(len(items)) + 1,
			SerializedOrder: processing.MarshalOrderBusinessIntent(order, nil),
		})
		requests = append(requests, &servicepb.Request{Type: &servicepb.Request_CreateLedger{
			CreateLedger: &servicepb.CreateLedgerRequest{MirrorSource: source.CloneVT()},
		}})
	}

	batchPayload, err := (&servicepb.ApplyBatch{Requests: requests}).MarshalVT()
	require.NoError(t, err)

	entry := &auditpb.AuditEntry{
		Sequence: 42,
		Items:    items,
		Signature: &signaturepb.SignedApplyBatch{
			KeyId:     "signer-key",
			Signature: []byte("original-signature"),
			Payload:   batchPayload,
		},
	}
	original := entry.CloneVT()

	projected, err := testProjectHistoricalAudit(entry)
	require.NoError(t, err)
	require.True(t, proto.Equal(original, entry), "read projection must not mutate authoritative audit data")
	require.Equal(t, "signer-key", projected.GetSigningKeyId())
	require.Len(t, projected.GetItems(), len(items))
	for index, item := range projected.GetItems() {
		require.EqualValues(t, index, item.GetOrderIndex())
		require.Equal(t, items[index].GetLogSequence(), item.GetLogSequence())
	}

	rendered, err := json.Marshal(projected)
	require.NoError(t, err)

	for _, secret := range append(sinkSecrets, mirrorSecrets...) {
		require.NotContains(t, string(rendered), secret)
	}
	require.NotContains(t, string(rendered), "token-endpoint-password")
	require.NotContains(t, string(rendered), `"serializedOrder"`)
	require.NotContains(t, string(rendered), `"signature"`)
}

func TestProjectAuditEntryForReadOmitsVerifiableEvidenceWithoutCredentials(t *testing.T) {
	t.Parallel()

	order := &raftcmdpb.Order{Type: &raftcmdpb.Order_SystemScoped{SystemScoped: &raftcmdpb.SystemScopedOrder{
		Payload: &raftcmdpb.SystemScopedOrder_RemoveEventsSink{RemoveEventsSink: &raftcmdpb.RemoveEventsSinkOrder{Name: "sink"}},
	}}, Technical: &raftcmdpb.OrderTechnical{CoverageBits: []byte{0x01}}}
	// Model a legacy audit item that still contains OrderTechnical. A no-op
	// secret projection must preserve these exact historical bytes rather than
	// normalizing them through the current business-intent marshaller.
	serializedOrder := order.MarshalDeterministicVT(nil)
	batchPayload, err := (&servicepb.ApplyBatch{Requests: []*servicepb.Request{{
		Type: &servicepb.Request_RemoveEventsSink{RemoveEventsSink: &servicepb.RemoveEventsSinkRequest{Name: "sink"}},
	}}}).MarshalVT()
	require.NoError(t, err)

	entry := &auditpb.AuditEntry{
		Sequence: 43,
		Items:    []*auditpb.AuditItem{{SerializedOrder: serializedOrder}},
		Signature: &signaturepb.SignedApplyBatch{
			KeyId:     "signer-key",
			Signature: []byte("original-signature"),
			Payload:   batchPayload,
		},
	}

	projected, err := testProjectHistoricalAudit(entry)
	require.NoError(t, err)
	require.Equal(t, "signer-key", projected.GetSigningKeyId())
	require.Len(t, projected.GetItems(), 1)
	require.Zero(t, projected.GetItems()[0].GetLogSequence())
	require.Equal(t, serializedOrder, entry.GetItems()[0].GetSerializedOrder())
	require.Equal(t, batchPayload, entry.GetSignature().GetPayload())
	require.Equal(t, []byte("original-signature"), entry.GetSignature().GetSignature())
}

func TestProjectAuditEntryForReadProjectsCoordinatesWithoutDecodingOrder(t *testing.T) {
	t.Parallel()

	entry := &auditpb.AuditEntry{
		Items:     []*auditpb.AuditItem{{OrderIndex: 2, LogSequence: 7, SerializedOrder: []byte{0xff}}},
		Signature: &signaturepb.SignedApplyBatch{Payload: []byte{0xff}, Signature: []byte("signature")},
	}
	projected, err := testProjectHistoricalAudit(entry)
	require.NoError(t, err)
	require.Len(t, projected.GetItems(), 1)
	require.EqualValues(t, 2, projected.GetItems()[0].GetOrderIndex())
	require.EqualValues(t, 7, projected.GetItems()[0].GetLogSequence())
	require.Equal(t, []byte{0xff}, entry.GetItems()[0].GetSerializedOrder())
	require.Equal(t, []byte{0xff}, entry.GetSignature().GetPayload())
}

func TestDefaultControllerGetAuditEntryDoesNotDecodeSignedPayload(t *testing.T) {
	t.Parallel()

	batch := &servicepb.ApplyBatch{Requests: []*servicepb.Request{{
		Type: &servicepb.Request_RemoveEventsSink{RemoveEventsSink: &servicepb.RemoveEventsSinkRequest{Name: "sink"}},
	}}, IdempotencyKey: "valid"}
	valid, err := batch.MarshalVT()
	require.NoError(t, err)
	// Admission's VT decoder accepts the duplicate field and keeps the final,
	// valid idempotency key. The strict decoder rejects the first invalid value.
	malformed := protowire.AppendString(protowire.AppendTag(nil, 2, protowire.BytesType), string([]byte{0xff}))
	malformed = append(malformed, valid...)
	var accepted servicepb.ApplyBatch
	require.NoError(t, accepted.UnmarshalVT(malformed))
	require.Equal(t, "valid", accepted.GetIdempotencyKey())
	require.Error(t, proto.Unmarshal(malformed, &servicepb.ApplyBatch{}))

	store := newCtrlTestStore(t)
	entry := &auditpb.AuditEntry{Sequence: 8, Signature: &signaturepb.SignedApplyBatch{
		KeyId: "key", Signature: []byte("signature"), Payload: malformed,
	}}
	write := store.OpenWriteSession()
	key := dal.NewKeyBuilder().PutDefaultBucketZonePrefix(dal.BucketZoneHistory, dal.SubHistoryAudit).PutUint64(8).Build()
	require.NoError(t, write.SetProto(key, entry))
	require.NoError(t, write.Commit())

	projected, err := newSecretProjectionTestController(store).GetAuditEntry(t.Context(), 8)
	require.NoError(t, err)
	require.Equal(t, "key", projected.GetSigningKeyId())

	handle, err := store.NewReadHandle()
	require.NoError(t, err)
	t.Cleanup(func() { _ = handle.Close() })
	stored, err := query.ReadAuditEntry(t.Context(), handle, 8)
	require.NoError(t, err)
	require.Equal(t, malformed, stored.GetSignature().GetPayload())
}

func TestProjectLogForReadRedactsEveryCredentialVariant(t *testing.T) {
	t.Parallel()

	sinkConfigs, sinkSecrets := secretBearingSinkConfigs()
	for i, config := range sinkConfigs {
		log := &commonpb.Log{Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_AddedEventsSink{
			AddedEventsSink: &commonpb.AddedEventsSinkLog{Config: config},
		}}}
		original := log.CloneVT()

		projected, err := testProjectHistoricalLog(log)
		require.NoError(t, err)
		require.True(t, proto.Equal(original, log))
		require.NotContains(t, projected.String(), sinkSecrets[i])
	}

	mirrorSources, mirrorSecrets := secretBearingMirrorSources()
	for i, source := range mirrorSources {
		log := &commonpb.Log{Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_CreateLedger{
			CreateLedger: &commonpb.CreatedLedgerLog{MirrorSource: source},
		}}}
		original := log.CloneVT()

		projected, err := testProjectHistoricalLog(log)
		require.NoError(t, err)
		require.True(t, proto.Equal(original, log))
		require.NotContains(t, projected.String(), mirrorSecrets[i])
	}
	// The OAuth token endpoint is an independently credential-bearing URL.
	projected, err := testProjectHistoricalLog(&commonpb.Log{Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_CreateLedger{
		CreateLedger: &commonpb.CreatedLedgerLog{MirrorSource: mirrorSources[len(mirrorSources)-1]},
	}}})
	require.NoError(t, err)
	require.NotContains(t, projected.String(), "token-endpoint-password")
}

func TestProjectingCursorPreservesItemsAndClose(t *testing.T) {
	t.Parallel()

	upstream := &projectionTestCursor{items: []*commonpb.Log{{Sequence: 1}}}
	projected := &historicalCursor[*commonpb.Log, *commonpb.Log]{inner: upstream, project: testProjectHistoricalLog}

	item, err := projected.Next()
	require.NoError(t, err)
	require.Equal(t, uint64(1), item.GetSequence())

	_, err = projected.Next()
	require.ErrorIs(t, err, io.EOF)
	require.NoError(t, projected.Close())
	require.True(t, upstream.closed)
}

type projectionTestCursor struct {
	items  []*commonpb.Log
	closed bool
}

func (c *projectionTestCursor) Next() (*commonpb.Log, error) {
	if len(c.items) == 0 {
		return nil, io.EOF
	}

	item := c.items[0]
	c.items = c.items[1:]

	return item, nil
}

func (c *projectionTestCursor) Close() error {
	c.closed = true

	return nil
}

var _ cursor.Cursor[*commonpb.Log] = (*projectionTestCursor)(nil)

func TestProjectingCursorReturnsProjectionErrors(t *testing.T) {
	t.Parallel()

	expected := errors.New("projection failed")
	projected := &historicalCursor[*commonpb.Log, *commonpb.Log]{
		inner:   cursor.NewSliceCursor([]*commonpb.Log{{Sequence: 1}}),
		project: func(*commonpb.Log) (*commonpb.Log, error) { return nil, expected },
	}

	_, err := projected.Next()
	require.ErrorIs(t, err, expected)
}

func secretBearingSinkConfigs() ([]*commonpb.SinkConfig, []string) {
	return []*commonpb.SinkConfig{
		{Name: "nats", Type: &commonpb.SinkConfig_Nats{Nats: &commonpb.NatsSinkConfig{Url: "nats://token-secret@nats.example:4222", Topic: "ledger"}}},
		{Name: "clickhouse", Type: &commonpb.SinkConfig_Clickhouse{Clickhouse: &commonpb.ClickHouseSinkConfig{Dsn: "clickhouse://user:clickhouse-secret@db.example/ledger", Table: "events"}}},
		{Name: "kafka", Type: &commonpb.SinkConfig_Kafka{Kafka: &commonpb.KafkaSinkConfig{Brokers: []string{"broker:9092"}, SaslUsername: "ledger", SaslPassword: "kafka-secret"}}},
		{Name: "http", Type: &commonpb.SinkConfig_Http{Http: &commonpb.HttpSinkConfig{Endpoint: "https://hooks.example/ledger", Secret: "webhook-secret"}}},
		{Name: "http-userinfo", Type: &commonpb.SinkConfig_Http{Http: &commonpb.HttpSinkConfig{Endpoint: "https://user:http-password@hooks.example/ledger"}}}, // #nosec G101 -- Synthetic credential exercises historical redaction.
		{Name: "databricks-token", Type: &commonpb.SinkConfig_Databricks{Databricks: &commonpb.DatabricksSinkConfig{ServerHostname: "db.example", Auth: &commonpb.DatabricksSinkConfig_Token{Token: "databricks-token-secret"}}}},
		{Name: "databricks-oauth", Type: &commonpb.SinkConfig_Databricks{Databricks: &commonpb.DatabricksSinkConfig{ServerHostname: "db.example", Auth: &commonpb.DatabricksSinkConfig_OauthM2M{OauthM2M: &commonpb.DatabricksOAuthM2M{ClientId: "client", ClientSecret: "databricks-oauth-secret"}}}}}, // #nosec G101 -- Synthetic credential exercises historical redaction.
	}, []string{
		"nats://token-secret@nats.example:4222",
		"clickhouse://user:clickhouse-secret@db.example/ledger",
		"kafka-secret",
		"webhook-secret",
		"http-password",
		"databricks-token-secret",
		"databricks-oauth-secret",
	}
}

func secretBearingMirrorSources() ([]*commonpb.MirrorSourceConfig, []string) {
	return []*commonpb.MirrorSourceConfig{
		{LedgerName: "source-http", Type: &commonpb.MirrorSourceConfig_Http{Http: &commonpb.HttpMirrorSourceConfig{
			BaseUrl: "https://ledger.example",
			Oauth2ClientCredentials: &commonpb.OAuth2ClientCredentials{
				ClientId: "client", ClientSecret: "mirror-oauth-secret", TokenEndpoint: "https://auth.example/token", // #nosec G101 -- Synthetic credential exercises historical redaction.
			},
		}}},
		{LedgerName: "source-postgres", Type: &commonpb.MirrorSourceConfig_Postgres{Postgres: &commonpb.PostgresMirrorSourceConfig{
			Dsn: "postgres://ledger:mirror-postgres-secret@db.example/ledger", // #nosec G101 -- Synthetic credential exercises historical redaction.
		}}},
		{LedgerName: "source-http-userinfo", Type: &commonpb.MirrorSourceConfig_Http{Http: &commonpb.HttpMirrorSourceConfig{
			BaseUrl:                 "https://user:mirror-http-password@ledger.example",
			Oauth2ClientCredentials: &commonpb.OAuth2ClientCredentials{TokenEndpoint: "https://user:token-endpoint-password@auth.example/token"}, // #nosec G101 -- Synthetic credential exercises historical redaction.
		}}},
	}, []string{"mirror-oauth-secret", "postgres://ledger:mirror-postgres-secret@db.example/ledger", "mirror-http-password"}
}

func addSinkOrder(config *commonpb.SinkConfig) *raftcmdpb.Order {
	return &raftcmdpb.Order{Type: &raftcmdpb.Order_SystemScoped{SystemScoped: &raftcmdpb.SystemScopedOrder{
		Payload: &raftcmdpb.SystemScopedOrder_AddEventsSink{AddEventsSink: &raftcmdpb.AddEventsSinkOrder{Config: config}},
	}}}
}

func createLedgerOrder(source *commonpb.MirrorSourceConfig) *raftcmdpb.Order {
	return &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
		Ledger: "mirror", Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{CreateLedger: &raftcmdpb.CreateLedgerOrder{MirrorSource: source}},
	}}}
}

func TestProjectAuditEntryDecodesClusterPolicy(t *testing.T) {
	t.Parallel()

	policy := &commonpb.ClusterPolicy{Revision: 4, IdempotencyTtlMicros: 1000, QueryCheckpointLimit: 3}
	serialized, err := policy.MarshalVT()
	require.NoError(t, err)
	view, err := testProjectHistoricalAudit(&auditpb.AuditEntry{
		Sequence: 7,
		Outcome:  &auditpb.AuditEntry_ClusterPolicy{ClusterPolicy: &auditpb.AuditClusterPolicy{SerializedPolicy: serialized}},
	})
	require.NoError(t, err)
	require.True(t, proto.Equal(policy, view.GetClusterPolicy()))

	view, err = testProjectHistoricalAudit(&auditpb.AuditEntry{
		Sequence: 8,
		Outcome:  &auditpb.AuditEntry_ClusterPolicy{ClusterPolicy: &auditpb.AuditClusterPolicy{SerializedPolicy: []byte{0xff}}},
	})
	require.NoError(t, err)
	require.Nil(t, view.GetOutcome(), "undecodable policy bytes leave the outcome unset")
}
