package query

import (
	"io"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/proposalpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

func TestAuditReplayRejoinsIndependentLogRows(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store, err := dal.NewStore(t.TempDir(), logging.Testing(), noop.NewMeterProvider().Meter("test"), dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	kb := dal.NewKeyBuilder()
	key := func(sub byte, sequence uint64) []byte {
		return kb.PutZonePrefix(dal.ZoneHistory, sub).PutUint64(sequence).Build()
	}

	const auditSequence = 11
	logs := []*commonpb.Log{
		{Sequence: 4, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_CreateLedger{
			CreateLedger: &commonpb.CreatedLedgerLog{Name: "first"},
		}}},
		{Sequence: 5, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_CreateLedger{
			CreateLedger: &commonpb.CreatedLedgerLog{Name: "second"},
		}}},
	}
	effects := &auditpb.AuditEffects{
		Logs: []*commonpb.Log{logs[0].WithoutSequence(), logs[1].WithoutSequence()},
		TransientVolumes: map[string]*proposalpb.TouchedVolumeList{
			"ledger": {Volumes: []*commonpb.TouchedVolume{{Account: "transient", Asset: "USD"}}},
			"other":  {Volumes: []*commonpb.TouchedVolume{{Account: "temporary", Asset: "EUR"}}},
		},
	}
	batch := store.OpenWriteSession()
	require.NoError(t, batch.SetProtoDeterministic(key(dal.SubHistoryAudit, auditSequence), &auditpb.AuditRecord{
		Entry: &auditpb.AuditEntry{Sequence: auditSequence, Timestamp: &commonpb.Timestamp{}, Outcome: &auditpb.AuditEntry_Success{
			Success: &auditpb.AuditSuccess{MinLogSequence: 4, MaxLogSequence: 5},
		}},
		Effects: &auditpb.AuditTransientEffects{TransientVolumes: effects.GetTransientVolumes()}, EffectsHash: effects.Digest(),
	}))
	for i, log := range effects.GetLogs() {
		require.NoError(t, batch.SetProtoDeterministic(key(dal.SubHistoryLog, uint64(i+4)), log))
	}
	require.NoError(t, batch.Commit())

	snapshot, err := store.NewReadHandle()
	require.NoError(t, err)
	defer func() { require.NoError(t, snapshot.Close()) }()
	for _, expected := range logs {
		log, err := ReadLogBySequence(ctx, snapshot, expected.GetSequence())
		require.NoError(t, err)
		require.True(t, expected.EqualVT(log))
	}
	last, err := ReadLastSequence(snapshot)
	require.NoError(t, err)
	require.Equal(t, uint64(5), last)
	after, err := ReadLogsSince(ctx, snapshot, 4, dal.WithReuse())
	require.NoError(t, err)
	got, err := cursor.Collect(after)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.True(t, logs[1].EqualVT(got[0]))

	replay, err := ReadAuditReplayRecords(snapshot, 0)
	require.NoError(t, err)
	defer func() { require.NoError(t, replay.Close()) }()
	record, err := replay.Next(ctx)
	require.NoError(t, err)
	require.EqualValues(t, auditSequence, record.Entry.GetSequence())
	require.Equal(t, effects.GetTransientVolumes(), record.Effects.GetTransientVolumes())
	require.Len(t, record.Logs, 2)

	batch = store.OpenWriteSession()
	require.NoError(t, batch.DeleteKey(key(dal.SubHistoryLog, 4)))
	require.NoError(t, batch.Commit())
	latest, err := store.NewReadHandle()
	require.NoError(t, err)
	defer func() { require.NoError(t, latest.Close()) }()
	latestReplay, err := ReadAuditReplayRecords(latest, 0)
	require.NoError(t, err)
	defer func() { require.NoError(t, latestReplay.Close()) }()
	_, err = latestReplay.Next(ctx)
	require.ErrorContains(t, err, "audit entry 11 references missing log 4")
	independent, err := ReadLogBySequence(ctx, latest, 5)
	require.NoError(t, err)
	require.True(t, logs[1].EqualVT(independent))
}

func TestIndependentLogCoordinates(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store, err := dal.NewStore(t.TempDir(), logging.Testing(), noop.NewMeterProvider().Meter("test"), dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	key := func(sub byte, sequence uint64) []byte {
		return dal.NewKeyBuilder().PutZonePrefix(dal.ZoneHistory, sub).PutUint64(sequence).Build()
	}

	date := &commonpb.Timestamp{Data: 123}
	log := &commonpb.Log{Sequence: 4, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_Apply{
		Apply: &commonpb.ApplyLedgerLog{LedgerName: "ledger", Log: &commonpb.LedgerLog{Id: 2, Date: date}},
	}}}
	effects := &auditpb.AuditEffects{Logs: []*commonpb.Log{log.WithoutSequence(), {}}}
	record := &auditpb.AuditRecord{
		Entry: &auditpb.AuditEntry{Sequence: 3, Timestamp: date, Outcome: &auditpb.AuditEntry_Success{
			Success: &auditpb.AuditSuccess{MinLogSequence: 4, MaxLogSequence: 5},
		}},
		EffectsHash: effects.Digest(),
	}
	batch := store.OpenWriteSession()
	require.NoError(t, batch.SetProtoDeterministic(key(dal.SubHistoryAudit, 3), record))
	require.NoError(t, batch.SetProtoDeterministic(key(dal.SubHistoryLog, 4), effects.GetLogs()[0]))
	require.NoError(t, batch.SetProtoDeterministic(key(dal.SubHistoryLog, 5), effects.GetLogs()[1]))
	require.NoError(t, batch.SetProto(key(dal.SubHistoryLog, 7), &commonpb.Log{Sequence: 7}))
	require.NoError(t, batch.Commit())

	snapshot, err := store.NewReadHandle()
	require.NoError(t, err)
	defer func() { require.NoError(t, snapshot.Close()) }()
	logs, err := ReadLogsSince(ctx, snapshot, 3, dal.WithReuse())
	require.NoError(t, err)
	defer func() { require.NoError(t, logs.Close()) }()
	first, err := logs.Next()
	require.NoError(t, err)
	require.True(t, log.EqualVT(first))
	last, err := logs.Next()
	require.NoError(t, err)
	require.EqualValues(t, 5, last.GetSequence())
	require.Nil(t, last.GetPayload())

	for _, seq := range []uint64{5, 4, 5} {
		got, err := ReadLogBySequence(ctx, snapshot, seq)
		require.NoError(t, err)
		require.Equal(t, seq, got.GetSequence())
	}
	for _, seq := range []uint64{3, 6} {
		got, err := ReadLogBySequence(ctx, snapshot, seq)
		require.NoError(t, err)
		require.Nil(t, got)
	}
	resumed, err := ReadLogsSince(ctx, snapshot, 4)
	require.NoError(t, err)
	got, err := cursor.Collect(resumed)
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.EqualValues(t, 5, got[0].GetSequence())
	require.EqualValues(t, 7, got[1].GetSequence())

	const ledgerName = "ledger"
	keys := dal.NewKeyBuilder()
	index := newGetterWithEntries(t, map[string][]byte{
		string(readstore.LedgerLogKey(keys, ledgerName, 1)): ledgerLogIndexValue(4),
		string(readstore.LedgerLogKey(keys, ledgerName, 2)): ledgerLogIndexValue(5),
		string(readstore.LedgerLogKey(keys, ledgerName, 3)): ledgerLogIndexValue(7),
	})
	page, err := ReadLedgerLogsCompiled(ctx, snapshot, index, ledgerName, [][]byte{logID8(3), logID8(2), logID8(1)})
	require.NoError(t, err)
	pageLogs, err := cursor.Collect(page)
	require.NoError(t, err)
	require.Len(t, pageLogs, 3)
	require.EqualValues(t, 7, pageLogs[0].GetSequence())
	require.EqualValues(t, 5, pageLogs[1].GetSequence())
	require.True(t, log.EqualVT(pageLogs[2]))

	replay, err := ReadAuditReplayRecords(snapshot, 0)
	require.NoError(t, err)
	defer func() { require.NoError(t, replay.Close()) }()
	raw, err := replay.Next(ctx)
	require.NoError(t, err)
	require.Len(t, raw.Logs, 2)
	require.Equal(t, effects.GetLogs()[0].MarshalDeterministicVT(nil), raw.Logs[0])

	wrongSequence := log.CloneVT()
	wrongSequence.Sequence = 99
	wrongDate := log.WithoutSequence().CloneVT()
	wrongDate.GetPayload().GetApply().GetLog().Date = &commonpb.Timestamp{Data: 124}
	for _, tc := range []struct {
		name string
		log  *commonpb.Log
		want string
	}{
		{name: "sequence", log: wrongSequence, want: "log at key 4 carries sequence 99"},
		{name: "date", log: wrongDate, want: "committed effects digest mismatch"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			batch := store.OpenWriteSession()
			require.NoError(t, batch.SetProtoDeterministic(key(dal.SubHistoryLog, 4), tc.log))
			require.NoError(t, batch.Commit())
			handle, err := store.NewReadHandle()
			require.NoError(t, err)
			defer func() { require.NoError(t, handle.Close()) }()
			auditLogs := NewAuditLogReader(handle)
			defer func() { require.NoError(t, auditLogs.Close()) }()
			_, err = auditLogs.Read(ctx, record)
			require.ErrorContains(t, err, tc.want)
		})
	}
}

type historyHeadReader struct {
	dal.PebbleReader

	pointReads int
}

func (r *historyHeadReader) Get(key []byte) ([]byte, io.Closer, error) {
	r.pointReads++

	return r.PebbleReader.Get(key)
}

func TestReadLastHistorySequencesUseKeysWithoutLoadingEffects(t *testing.T) {
	t.Parallel()
	store, err := dal.NewStore(t.TempDir(), logging.Testing(), noop.NewMeterProvider().Meter("test"), dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })

	const auditSeq, logCount = 37, 1000
	effects := &auditpb.AuditEffects{Logs: make([]*commonpb.Log, 0, logCount)}
	batch := store.OpenWriteSession()
	for seq := uint64(1); seq <= logCount; seq++ {
		effects.Logs = append(effects.Logs, &commonpb.Log{})
		key := dal.NewKeyBuilder().PutZonePrefix(dal.ZoneHistory, dal.SubHistoryLog).PutUint64(seq).Build()
		require.NoError(t, batch.SetProtoDeterministic(key, &commonpb.Log{}))
	}
	auditKey := dal.NewKeyBuilder().PutZonePrefix(dal.ZoneHistory, dal.SubHistoryAudit).PutUint64(auditSeq).Build()
	require.NoError(t, batch.SetProto(auditKey, &auditpb.AuditRecord{
		Entry: &auditpb.AuditEntry{Sequence: auditSeq, Outcome: &auditpb.AuditEntry_Success{
			Success: &auditpb.AuditSuccess{MinLogSequence: 1, MaxLogSequence: logCount},
		}},
		EffectsHash: effects.Digest(),
	}))
	require.NoError(t, batch.Commit())

	handle, err := store.NewReadHandle()
	require.NoError(t, err)
	defer func() { require.NoError(t, handle.Close()) }()
	reader := &historyHeadReader{PebbleReader: handle}
	logHead, err := ReadLogHeadSequence(reader)
	require.NoError(t, err)
	require.EqualValues(t, logCount, logHead)
	require.Zero(t, reader.pointReads)

	auditHead, err := ReadAuditHeadSequence(reader)
	require.NoError(t, err)
	require.EqualValues(t, auditSeq, auditHead)
}

func TestReadLastHistorySequenceRejectsMalformedKeys(t *testing.T) {
	t.Parallel()
	store, err := dal.NewStore(t.TempDir(), logging.Testing(), noop.NewMeterProvider().Meter("test"), dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })

	batch := store.OpenWriteSession()
	for _, sub := range []byte{dal.SubHistoryLog, dal.SubHistoryAudit} {
		key := dal.NewKeyBuilder().PutZonePrefix(dal.ZoneHistory, sub).PutUint32(1).Build()
		require.NoError(t, batch.SetBytes(key, []byte{0x80}))
	}
	require.NoError(t, batch.Commit())
	handle, err := store.NewReadHandle()
	require.NoError(t, err)
	defer func() { require.NoError(t, handle.Close()) }()
	_, err = ReadLogHeadSequence(handle)
	require.ErrorContains(t, err, "malformed history sequence key")
	_, err = ReadAuditHeadSequence(handle)
	require.ErrorContains(t, err, "malformed history sequence key")
}
