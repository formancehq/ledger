package events

import (
	"encoding/base64"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/pkg/sensitive"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/eventspb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/signaturepb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestAuditDeliverySelectsEntireProposalAndProjectsItems(t *testing.T) {
	t.Parallel()
	builder, store := newTestBuilder(t)
	secret := "synthetic-webhook-canary"
	endpoint := "https://sink.example/hooks?access_token=synthetic-url-canary"
	sinkConfig := &commonpb.SinkConfig{Name: "webhook", Type: &commonpb.SinkConfig_Http{
		Http: &commonpb.HttpSinkConfig{Endpoint: endpoint, Secret: secret},
	}}
	order := &raftcmdpb.Order{Type: &raftcmdpb.Order_SystemScoped{SystemScoped: &raftcmdpb.SystemScopedOrder{
		Payload: &raftcmdpb.SystemScopedOrder_AddEventsSink{AddEventsSink: &raftcmdpb.AddEventsSinkOrder{
			Config: sinkConfig,
		}},
	}}}
	serialized, err := proto.Marshal(order)
	require.NoError(t, err)
	date := &commonpb.Timestamp{Data: 123}
	effects := &auditpb.AuditEffectsPreimage{Logs: []*commonpb.Log{
		{Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_CreateLedger{
			CreateLedger: &commonpb.CreatedLedgerLog{Name: "orders"},
		}}},
		{Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_DeleteLedger{
			DeleteLedger: &commonpb.DeletedLedgerLog{Name: "archive"},
		}}},
		{Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_Apply{
			Apply: &commonpb.ApplyLedgerLog{LedgerName: "orders", Log: &commonpb.LedgerLog{
				Id: 1, Date: date, Data: &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_FillGap{FillGap: &commonpb.FilledGapLog{}}},
			}},
		}}},
		{Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_AddedEventsSink{
			AddedEventsSink: &commonpb.AddedEventsSinkLog{Config: sinkConfig},
		}}},
	}}
	write := store.OpenWriteSession()
	key := func(zone byte, sequence uint64) []byte {
		return dal.NewKeyBuilder().PutDefaultBucketZonePrefix(dal.BucketZoneHistory, zone).PutUint64(sequence).Build()
	}
	for i, log := range effects.GetLogs() {
		require.NoError(t, write.SetProtoDeterministic(key(dal.SubHistoryLog, uint64(i+1)), log))
	}
	require.NoError(t, write.SetProtoDeterministic(key(dal.SubHistoryAudit, 1), &auditpb.AuditEntry{
		Sequence: 1, Timestamp: date, OrderCount: 1,
		Signature: &signaturepb.SignedApplyBatch{KeyId: "signer", Payload: []byte("synthetic-original-payload"), Signature: []byte("synthetic-original-proof")},
		Outcome:   &auditpb.AuditEntry_Success{Success: &auditpb.AuditSuccess{MinLogSequence: 1, MaxLogSequence: 4}},

		EffectsHash: auditpb.DigestEffects(effects),
	}))
	require.NoError(t, write.SetProto(append(key(dal.SubHistoryAuditItem, 1), 0, 0, 0, 0), &auditpb.AuditItem{LogSequence: 4, SerializedOrder: serialized}))
	require.NoError(t, write.SetProto(key(dal.SubHistoryAudit, 2), &auditpb.AuditEntry{Sequence: 2, Outcome: &auditpb.AuditEntry_Failure{Failure: &auditpb.AuditFailure{}}}))
	require.NoError(t, write.Commit())

	emitter := &Emitter{
		store:    store,
		builder:  builder,
		redactor: sensitive.NewService(PublicRedactionStrategies()),
		config: EmitterConfig{
			BatchSize: 10, EventTypes: map[commonpb.EventType]struct{}{commonpb.EventType_CREATED_LEDGER: {}},
		},
	}
	batch, scanned, more, err := emitter.collectAuditBatch(t.Context(), 0)
	require.NoError(t, err)
	require.False(t, more)
	require.EqualValues(t, 2, scanned)
	require.Len(t, batch, 1, "the refused proposal matches no log type")
	require.Len(t, batch[0].GetLogs(), 4, "a match selects all logs in the proposal")
	require.EqualValues(t, 1, batch[0].GetLogs()[0].GetSequence())
	require.EqualValues(t, 2, batch[0].GetLogs()[1].GetSequence())
	require.EqualValues(t, 3, batch[0].GetLogs()[2].GetSequence())
	require.True(t, date.EqualVT(batch[0].GetLogs()[2].GetPayload().GetApply().GetLog().GetDate()))
	sinkLog := batch[0].GetLogs()[3]
	require.EqualValues(t, 4, sinkLog.GetSequence())
	projected := sinkLog.GetPayload().GetAddedEventsSink().GetConfig()
	require.Equal(t, "webhook", projected.GetName())
	require.Contains(t, projected.GetHttp().GetEndpoint(), "https://sink.example/hooks")
	require.EqualValues(t, 1, batch[0].GetAudit().GetSequence())
	items := batch[0].GetAudit().GetItems()
	require.Len(t, items, 1)
	require.EqualValues(t, 4, items[0].GetLogSequence())
	for _, format := range []Format{FormatJSON, FormatProto} {
		message, err := serializeAuditEvent(batch[0], format)
		require.NoError(t, err)
		require.NotContains(t, string(message), secret)
		require.NotContains(t, string(message), base64.StdEncoding.EncodeToString([]byte(secret)))
		require.NotContains(t, string(message), "synthetic-url-canary")
		require.NotContains(t, string(message), "synthetic-original-payload")
		require.NotContains(t, string(message), "synthetic-original-proof")
		if format == FormatJSON {
			require.Contains(t, string(message), `"signingKeyId":"signer"`)
			require.Contains(t, string(message), `"items":[{"orderIndex":0,"logSequence":4}]`)
			require.NotContains(t, string(message), `"signature"`)
			require.NotContains(t, string(message), `"serializedOrder"`)
		} else {
			var decoded eventspb.AuditEvent
			require.NoError(t, proto.Unmarshal(message, &decoded))
			require.True(t, proto.Equal(batch[0], &decoded))
		}
	}

	handle, err := store.NewReadHandle()
	require.NoError(t, err)
	stored, err := query.ReadLogBySequence(t.Context(), handle, 4)
	closeErr := handle.Close()
	require.NoError(t, err)
	require.NoError(t, closeErr)
	require.True(t, proto.Equal(sinkConfig, stored.GetPayload().GetAddedEventsSink().GetConfig()))

	emitter.config.EventTypes = nil
	batch, _, _, err = emitter.collectAuditBatch(t.Context(), 0)
	require.NoError(t, err)
	require.Len(t, batch, 2)
	require.Len(t, batch[0].GetLogs(), 4)
	require.True(t, proto.Equal(sinkLog, batch[0].GetLogs()[3]))
	require.NotNil(t, batch[1].GetAudit().GetFailure())
	require.Empty(t, batch[1].GetLogs())

	// A missing independently keyed log keeps the entire envelope pending.
	write = store.OpenWriteSession()
	require.NoError(t, write.DeleteKey(key(dal.SubHistoryLog, 1)))
	require.NoError(t, write.Commit())
	batch, scanned, _, err = emitter.collectAuditBatch(t.Context(), 0)
	require.ErrorContains(t, err, "audit entry 1 references missing log 1")
	require.Empty(t, batch)
	require.Zero(t, scanned)
}
