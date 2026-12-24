package admission

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestNumscriptSaveProjectsLatestAcrossOrders(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())
	const name = "pay"
	const lower = "send [USD/2 7] (source = @world destination = @lower)"
	const highest = "send [USD/2 20] (source = @world destination = @highest)"

	// The first save must project the existing durable maximum. The later
	// higher save must then replace it in the same proposal view.
	_, err := h.admission.Admit(ctx, numscriptReplayBatch("", numscriptReplaySave(name, "2.0.0")))
	require.NoError(t, err)
	result, err := h.admission.Admit(ctx, numscriptReplayBatch("project-latest",
		numscriptReplaySaveContent(name, "1.0.0", lower),
		numscriptReplayReference(name, "latest"),
		numscriptReplaySaveContent(name, "3.0.0", highest),
		numscriptReplayReference(name, "latest"),
	))
	require.NoError(t, err)
	require.Len(t, result.Logs, 4)
	for _, test := range []struct {
		index       int
		destination string
	}{
		{index: 1, destination: "alice"},
		{index: 3, destination: "highest"},
	} {
		postings := result.Logs[test.index].GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction().GetPostings()
		require.Len(t, postings, 1)
		require.Equal(t, test.destination, postings[0].GetDestination())
	}
	latest, err := query.ReadNumscriptLatestVersion(h.admission.attrs.NumscriptVersion, h.admission.store, numscriptReplayLedger, name)
	require.NoError(t, err)
	require.Equal(t, "3.0.0", latest)
	key := domain.NumscriptEntryKey{LedgerName: numscriptReplayLedger, Name: name, Version: "1.0.0"}
	info, err := h.admission.attrs.NumscriptContent.Get(h.admission.store, key.Bytes())
	require.NoError(t, err)
	require.Equal(t, lower, info.GetContent())
}

func TestNumscriptSaveIntraBatchDuplicateRollsBack(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())
	const name, version = "pay", "1.0.0"
	audit, logs := h.machine.State.NextAuditSequenceID, h.machine.State.NextSequenceID
	result, err := h.admission.Admit(ctx, numscriptReplayBatch("duplicate-save",
		numscriptReplaySave(name, version), numscriptReplaySave(name, version),
	))
	require.Nil(t, result)
	var duplicate *domain.ErrNumscriptVersionAlreadyExists
	require.ErrorAs(t, err, &duplicate)
	require.Equal(t, domain.ErrNumscriptVersionAlreadyExists{Name: name, Version: version}, *duplicate)
	require.Len(t, h.proposals, 1)
	proposal := h.proposals[0]
	orders := proposal.GetBatch().GetOrders()
	require.Len(t, handlerReads(orders[0]), 2)
	require.Len(t, handlerReads(orders[1]), 1, "the duplicate must stop at the slot")
	var scratch []byte
	bits := orders[1].GetTechnical().GetJournal().AccessBits(&scratch, len(proposal.GetExecutionPlan().GetAttributes()))
	var coversPointer bool
	for i, attribute := range proposal.GetExecutionPlan().GetAttributes() {
		if attribute.GetAttrCode() == uint32(dal.SubAttrNumscriptVersion) {
			coversPointer = i/8 < len(bits) && bits[i/8]&(1<<uint(i%8)) != 0
		}
	}
	require.True(t, coversPointer, "a duplicate must cover the bounded pointer read even though it did not observe it")
	require.Equal(t, audit+1, h.machine.State.NextAuditSequenceID)
	require.Equal(t, logs, h.machine.State.NextSequenceID)
	reader, err := h.admission.store.NewReadHandle()
	require.NoError(t, err)
	defer func() { require.NoError(t, reader.Close()) }()
	entry, err := query.ReadLastAuditEntry(reader)
	require.NoError(t, err)
	require.NotNil(t, entry.GetFailure())
	facts, err := domain.FailureFactsFromDetails(entry.GetFailure().GetDetails())
	require.NoError(t, err)
	require.Equal(t, domain.FailureFactsOf(duplicate), facts)
	latest, err := query.ReadNumscriptLatestVersion(h.admission.attrs.NumscriptVersion, h.admission.store, numscriptReplayLedger, name)
	require.NoError(t, err)
	require.Empty(t, latest)
	key := domain.NumscriptEntryKey{LedgerName: numscriptReplayLedger, Name: name, Version: version}
	info, err := h.admission.attrs.NumscriptContent.Get(h.admission.store, key.Bytes())
	require.NoError(t, err)
	require.Nil(t, info)
}

func TestNumscriptSaveUsesChangedCoveredPointer(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())
	const name, liveVersion = "pay", "3.0.0"
	const liveContent = "send [USD/2 30] (source = @world destination = @concurrent)"
	_, err := h.admission.Admit(ctx, numscriptReplayBatch("", numscriptReplaySave(name, "1.0.0")))
	require.NoError(t, err)

	h.beforeApply = func(_ *raftcmdpb.Proposal) {
		h.beforeApply = nil
		// Make an intervening save visible in the durable store and the
		// current cache generation, as a preceding committed proposal would.
		batch := h.admission.store.OpenWriteSession()
		gen := byte(h.machine.Registry.Cache.CurrentGeneration())
		entry := domain.NumscriptEntryKey{LedgerName: numscriptReplayLedger, Name: name, Version: liveVersion}
		pointer := domain.NumscriptVersionKey{LedgerName: numscriptReplayLedger, Name: name}
		_, _, putErr := h.machine.Registry.NumscriptContents.PutWithCache(batch, gen, entry.Bytes(),
			&commonpb.NumscriptInfo{Ledger: numscriptReplayLedger, Name: name, Version: liveVersion, Content: liveContent})
		require.NoError(t, putErr)
		_, _, putErr = h.machine.Registry.NumscriptVersions.PutWithCache(batch, gen, pointer.Bytes(),
			&commonpb.NumscriptVersionValue{Version: liveVersion})
		require.NoError(t, putErr)
		require.NoError(t, batch.Commit())
	}
	result, err := h.admission.Admit(ctx, numscriptReplayBatch("changed-pointer", numscriptReplaySave(name, "2.0.0")))
	require.NoError(t, err)
	require.Len(t, result.Logs, 1)
	saved := result.Logs[0].GetPayload().GetSavedNumscript().GetInfo()
	require.Equal(t, "2.0.0", saved.GetVersion())
	require.Len(t, handlerReads(lastProposedOrder(t, h)), 2)
	latest, err := query.ReadNumscriptLatestVersion(h.admission.attrs.NumscriptVersion, h.admission.store, numscriptReplayLedger, name)
	require.NoError(t, err)
	require.Equal(t, liveVersion, latest)
}
