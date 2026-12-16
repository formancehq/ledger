package query

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/proposalpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestHistoryReferencesResolveOneAuditPayload(t *testing.T) {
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
		Logs: logs,
		TransientVolumes: map[string]*proposalpb.TouchedVolumeList{
			"ledger": {Volumes: []*commonpb.TouchedVolume{{Account: "transient", Asset: "USD"}}},
			"other":  {Volumes: []*commonpb.TouchedVolume{{Account: "temporary", Asset: "EUR"}}},
		},
	}
	batch := store.OpenWriteSession()
	require.NoError(t, batch.SetProtoDeterministic(key(dal.SubHistoryAudit, auditSequence), &auditpb.AuditRecord{
		Entry: &auditpb.AuditEntry{Sequence: auditSequence, Outcome: &auditpb.AuditEntry_Success{
			Success: &auditpb.AuditSuccess{MinLogSequence: 4, MaxLogSequence: 5},
		}},
		Effects: effects, EffectsHash: effects.Digest(),
	}))
	ref := dal.EncodeLogReference(auditSequence)
	require.NoError(t, batch.SetBytes(key(dal.SubHistoryLog, 4), ref[:]))
	require.NoError(t, batch.SetBytes(key(dal.SubHistoryLog, 5), ref[:]))
	require.NoError(t, batch.SetBytes(key(dal.SubHistoryAppliedProposal, auditSequence), []byte{dal.HistoryReferenceTag}))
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

	view, err := ReadAppliedProposal(ctx, snapshot, auditSequence)
	require.NoError(t, err)
	require.True(t, (&proposalpb.AppliedProposal{
		Sequence: auditSequence, MinLogSequence: 4, MaxLogSequence: 5, TransientVolumes: effects.GetTransientVolumes(),
	}).EqualVT(view))
	stream, err := ReadAppliedProposals(ctx, snapshot, nil)
	require.NoError(t, err)
	proposals, err := cursor.Collect(stream)
	require.NoError(t, err)
	require.Len(t, proposals, 1)
	require.True(t, view.EqualVT(proposals[0]))

	// A locator outside the record's range must fail. It must not return a
	// plausible log at a different sequence.
	batch = store.OpenWriteSession()
	require.NoError(t, batch.SetBytes(key(dal.SubHistoryLog, 6), ref[:]))
	require.NoError(t, batch.Commit())
	_, err = ReadLogBySequence(ctx, store, 6)
	require.ErrorContains(t, err, "audit record 11 does not cover log 6")
}
