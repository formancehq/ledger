package state

import (
	"context"
	"errors"
	"io"
	"math"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/signaturepb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestBuildAuditItemsRejectsReplayedLogReference(t *testing.T) {
	t.Parallel()

	items, err := buildAuditItems([][]byte{[]byte("order")}, []*raftcmdpb.CreatedLogOrReference{
		{Type: &raftcmdpb.CreatedLogOrReference_ReferenceSequence{ReferenceSequence: 7}},
	})
	require.ErrorContains(t, err, "replayed log reference at audit item 0")
	require.Nil(t, items)
}

// An old leader can carry an opaque selector into Raft without declaring the
// new capability. The signed envelope is still bound, as are the RC.7 effects.
func TestApplyUnmarkedSignedEnvelopeBindsCommittedEffects(t *testing.T) {
	t.Parallel()
	machine, store, _ := newTestMachine(t)
	proposal := makeProposal(1, createLedgerOrder("legacy-selector"))
	proposal.Signature = &signaturepb.SignedApplyBatch{
		KeyId: "key", Signature: []byte("signature"), Payload: []byte("batch"), Algorithm: signaturepb.Algorithm(1),
	}
	result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, 1, proposal))
	require.NoError(t, err)
	require.NoError(t, result.Results[0].Error)
	require.True(t, result.Results[0].AuditEntryWritten)
	handle, err := store.NewDirectReadHandle()
	require.NoError(t, err)
	defer func() { require.NoError(t, handle.Close()) }()
	entry, err := query.ReadAuditEntry(t.Context(), handle, 1)
	require.NoError(t, err)
	require.Empty(t, entry.GetRequiredCapabilities())
	require.Equal(t, signaturepb.Algorithm(1), entry.GetSignature().GetAlgorithm())
	record, err := query.ReadAuditRecord(t.Context(), handle, 1)
	require.NoError(t, err)
	require.NoError(t, record.VerifyEffects())
	require.Len(t, record.GetEffects().GetCompactLogs(), 1)
	require.Equal(t, record.GetEffectsHash(), record.GetEffects().Digest())
	header, err := BuildHashedRecordPayload(record)
	require.NoError(t, err)
	require.Equal(t, goldenBuildRecord(record), header)
	items, err := query.ReadAuditItems(t.Context(), handle, 1)
	require.NoError(t, err)
	payloads := [][]byte{goldenBuildRecord(record)}
	for _, item := range items {
		payloads = append(payloads, BuildPerItemPayload(item))
	}
	generator := processing.NewHashGenerator(commonpb.HashAlgorithm(entry.GetHashVersion()), machine.State.AuditKey)
	_, expectedHash := generator.Compute(nil, nil, payloads)
	require.Equal(t, expectedHash, entry.GetHash())
	recovered := recoverMachineOnStore(t, store)
	require.Equal(t, expectedHash, recovered.State.LastAuditHash)
}

func TestApplyPersistsCompactAuditLogs(t *testing.T) {
	t.Parallel()
	machine, store, _ := newTestMachine(t)
	ledger := "compact-audit"
	created, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, 1, makeProposal(1, createLedgerOrder(ledger))))
	require.NoError(t, err)
	require.NoError(t, created.Results[0].Error)
	require.NoError(t, store.Checkpoint(filepath.Join(t.TempDir(), "first")))
	proposal := makeProposal(2,
		createTransactionOrder(ledger, true, newPosting("world", "first", "USD", 10)),
		createTransactionOrder(ledger, true, newPosting("world", "second", "USD", 20)),
	)
	result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, 2, proposal))
	require.NoError(t, err)
	require.NoError(t, result.Results[0].Error)
	checkpoint := filepath.Join(t.TempDir(), "second")
	require.NoError(t, store.Checkpoint(checkpoint))
	restored, err := dal.OpenDirect(checkpoint, logging.Testing())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, restored.Close()) })
	handle, err := restored.NewReadHandle()
	require.NoError(t, err)
	defer func() { require.NoError(t, handle.Close()) }()
	record, err := query.ReadAuditRecord(t.Context(), handle, 2)
	require.NoError(t, err)
	require.NoError(t, record.VerifyEffects())
	require.Empty(t, record.GetEffects().GetLogs())
	stored := record.GetEffects().GetCompactLogs()
	require.Len(t, stored, 2)
	first := record.GetEntry().GetSuccess().GetMinLogSequence()
	require.EqualValues(t, 2, first)
	key := func(seq uint64) []byte {
		return dal.NewKeyBuilder().PutZonePrefix(dal.ZoneHistory, dal.SubHistoryLog).PutUint64(seq).Build()
	}
	val, err := dal.GetValue(handle, key(first))
	require.NoError(t, err)
	require.Nil(t, val, "the first log must have no independent lookup row")
	val, err = dal.GetValue(handle, key(first+1))
	require.NoError(t, err)
	ref := dal.EncodeLogRangeReference(2)
	require.Equal(t, ref[:], val)
	for i, compact := range stored {
		require.Zero(t, compact.GetSequence())
		require.Nil(t, compact.GetPayload().GetApply().GetLog().GetDate())
		sequence := first + uint64(i)
		log, err := query.ReadLogBySequence(t.Context(), handle, sequence)
		require.NoError(t, err)
		responseLog := result.Results[0].Logs[i].GetCreatedLog()
		require.Equal(t, sequence, responseLog.GetSequence())
		require.True(t, record.GetEntry().GetTimestamp().EqualVT(log.GetPayload().GetApply().GetLog().GetDate()))
		require.True(t, responseLog.EqualVT(log))
		require.True(t, responseLog.EqualVT(record.CommittedLogs()[i]))
	}
	require.NoError(t, record.VerifyEffectsDigest())
}

func TestApplyProposalPersistsRequiredCapabilities(t *testing.T) {
	t.Parallel()
	machine, store, _ := newTestMachine(t)
	declarations := [][]uint32{{7}, {7, 11}}
	for i, ids := range declarations {
		proposal := makeProposal(uint64(i+1), createLedgerOrder("capability-audit"))
		// Exercise the FSM write path directly with synthetic declarations.
		proposal.RequiredCapabilities = ids
		result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, uint64(i+1), proposal))
		require.NoError(t, err)
		require.True(t, result.Results[0].AuditEntryWritten)
		if i == 0 {
			require.NoError(t, result.Results[0].Error)
		} else {
			require.Error(t, result.Results[0].Error)
		}
	}

	handle, err := store.NewDirectReadHandle()
	require.NoError(t, err)
	defer func() { _ = handle.Close() }()

	var previousHash []byte
	for i, ids := range declarations {
		sequence := uint64(i + 1)
		entry, err := query.ReadAuditEntry(t.Context(), handle, sequence)
		require.NoError(t, err)
		require.Equal(t, ids, entry.GetRequiredCapabilities())
		if i == 0 {
			require.NotNil(t, entry.GetSuccess())
		} else {
			require.NotNil(t, entry.GetFailure())
		}
		items, err := query.ReadAuditItems(t.Context(), handle, sequence)
		require.NoError(t, err)
		record, err := query.ReadAuditRecord(t.Context(), handle, entry.GetSequence())
		require.NoError(t, err)
		header, err := BuildHashedRecordPayload(record)
		require.NoError(t, err)
		payloads := [][]byte{header}
		for _, item := range items {
			payloads = append(payloads, BuildPerItemPayload(item))
		}
		generator := processing.NewHashGenerator(commonpb.HashAlgorithm(entry.GetHashVersion()), machine.State.AuditKey)
		_, hash := generator.Compute(nil, previousHash, payloads)
		require.Equal(t, entry.GetHash(), hash)
		previousHash = hash
	}
}

func TestApplyProposalRejectsAuditExhaustionBeforeStateOrDurableMutation(t *testing.T) {
	t.Parallel()

	machine, dataStore, _ := newTestMachine(t)
	machine.State.NextAuditSequenceID = math.MaxUint64
	stateBefore := *machine.State
	entry := makeEntry(t, 1, makeProposal(1, createLedgerOrder("never-created")))

	_, err := machine.ApplyEntries(context.Background(), dataStore, entry)
	var exhausted *domain.ErrSequenceExhausted
	require.ErrorAs(t, err, &exhausted)
	require.Equal(t, domain.SequenceCounterAudit, exhausted.Counter)
	require.Equal(t, stateBefore.NextAuditSequenceID, machine.State.NextAuditSequenceID)
	require.Equal(t, stateBefore.NextSequenceID, machine.State.NextSequenceID)
	require.Equal(t, stateBefore.NextLedgerID, machine.State.NextLedgerID)

	require.Empty(t, listAuditEntries(t, dataStore, 0))
	handle, err := dataStore.NewDirectReadHandle()
	require.NoError(t, err)
	defer func() { _ = handle.Close() }()
	lastLog, err := query.ReadLastLog(handle)
	require.NoError(t, err)
	require.Nil(t, lastLog)
}

func TestApplyProposalRejectsLogSequenceExhaustionWithoutPublishingBusinessWrites(t *testing.T) {
	t.Parallel()

	machine, dataStore, _ := newTestMachine(t)
	machine.State.NextSequenceID = math.MaxUint64
	nextLedgerBefore := machine.State.NextLedgerID

	for i := uint64(1); i <= 2; i++ {
		proposal := makeProposal(i, createLedgerOrder("never-created"))
		proposal.Idempotency = &commonpb.Idempotency{Key: "exhausted-allocator"}
		result, err := machine.ApplyEntries(
			context.Background(),
			dataStore,
			makeEntry(t, i, proposal),
		)
		require.NoError(t, err)
		require.Len(t, result.Results, 1)
		var exhausted *domain.ErrSequenceExhausted
		require.ErrorAs(t, result.Results[0].Error, &exhausted)
		require.Equal(t, domain.SequenceCounterLog, exhausted.Counter)
		require.Equal(t, uint64(math.MaxUint64), machine.State.NextSequenceID)
		require.Equal(t, nextLedgerBefore, machine.State.NextLedgerID)
		require.False(t, result.Results[0].AuditEntryWritten)
		_, frozen := machine.Registry.Idempotency.Get("exhausted-allocator")
		require.False(t, frozen, "a technical failure must leave the key retryable")
	}

	handle, err := dataStore.NewDirectReadHandle()
	require.NoError(t, err)
	defer func() { _ = handle.Close() }()
	lastLog, err := query.ReadLastLog(handle)
	require.NoError(t, err)
	require.Nil(t, lastLog, "an exhausted allocator must not publish a zero or reused log key")
	entries := listAuditEntries(t, dataStore, 0)
	require.Empty(t, entries, "allocator exhaustion is a technical failure, not an audited business rejection")
}

// listAuditEntries collects all audit entries from the store into a slice.
// Pass afterSequence=0 to return all entries.
func listAuditEntries(t *testing.T, store *dal.Store, afterSequence uint64) []*auditpb.AuditEntry {
	t.Helper()

	var filter *uint64
	if afterSequence > 0 {
		filter = &afterSequence
	}

	handle, err := store.NewDirectReadHandle()
	require.NoError(t, err)

	defer func() { _ = handle.Close() }()

	cursor, err := query.ReadAuditEntries(context.Background(), handle, filter)
	require.NoError(t, err)

	defer func() { _ = cursor.Close() }()

	var entries []*auditpb.AuditEntry

	for {
		entry, err := cursor.Next()
		if errors.Is(err, io.EOF) {
			break
		}

		require.NoError(t, err)

		entries = append(entries, entry)
	}

	return entries
}

func TestAuditLogOnSuccess(t *testing.T) {
	t.Parallel()

	machine, dataStore, _ := newTestMachine(t)
	_ = dataStore
	ctx := context.Background()

	const ledgerName = "audit-success"

	// Create a ledger
	result, err := machine.ApplyEntries(ctx, dataStore,
		makeEntry(t, 1, makeProposal(1, createLedgerOrder(ledgerName))),
	)
	require.NoError(t, err)
	require.Len(t, result.Results, 1)
	require.NoError(t, result.Results[0].Error)

	// Create a successful transaction
	result, err = machine.ApplyEntries(ctx, dataStore,
		makeEntry(t, 2, makeProposal(2,
			createTransactionOrder(ledgerName, true,
				newPosting("world", "bank", "USD", 1000),
			),
		)),
	)
	require.NoError(t, err)
	require.Len(t, result.Results, 1)
	require.NoError(t, result.Results[0].Error)

	// Verify audit entries exist in the store
	entries := listAuditEntries(t, dataStore, 0)
	require.Len(t, entries, 2, "should have 2 audit entries (create ledger + transaction)")

	// First entry: create ledger (success) — sequences start at 1
	first := entries[0]
	require.Equal(t, uint64(1), first.GetSequence())
	require.Equal(t, uint64(1), first.GetProposalId())
	require.NotNil(t, first.GetSuccess(), "create ledger should be success")
	require.NotZero(t, first.GetSuccess().GetMinLogSequence())
	require.NotZero(t, first.GetOrderCount())

	// Second entry: create transaction (success)
	second := entries[1]
	require.Equal(t, uint64(2), second.GetSequence())
	require.Equal(t, uint64(2), second.GetProposalId())
	require.NotNil(t, second.GetSuccess(), "transaction should be success")
	require.NotZero(t, second.GetSuccess().GetMinLogSequence())
	require.NotZero(t, second.GetOrderCount())
	require.NotNil(t, second.GetTimestamp())
}

func TestAuditLogOnFailure(t *testing.T) {
	t.Parallel()

	machine, dataStore, _ := newTestMachine(t)
	_ = dataStore
	ctx := context.Background()

	const ledgerName = "audit-failure"

	// Create a ledger
	result, err := machine.ApplyEntries(ctx, dataStore,
		makeEntry(t, 1, makeProposal(1, createLedgerOrder(ledgerName))),
	)
	require.NoError(t, err)
	require.NoError(t, result.Results[0].Error)

	// Try to create a transaction with insufficient funds (no force)
	result, err = machine.ApplyEntries(ctx, dataStore,
		makeEntry(t, 2, makeProposal(2,
			createTransactionOrder(ledgerName, false,
				newPosting("empty:account", "bank", "USD", 99999),
			),
		)),
	)
	require.NoError(t, err)
	require.Len(t, result.Results, 1)
	require.Error(t, result.Results[0].Error, "should fail with insufficient funds")

	// Verify audit entries
	entries := listAuditEntries(t, dataStore, 0)
	require.Len(t, entries, 2, "should have 2 audit entries (create ledger + failed tx)")

	// Second entry: failed transaction — sequences start at 1
	failEntry := entries[1]
	require.Equal(t, uint64(2), failEntry.GetSequence())
	require.Equal(t, uint64(2), failEntry.GetProposalId())
	require.NotNil(t, failEntry.GetFailure(), "should be failure")
	// The error is INSUFFICIENT_FUNDS because nil Input is treated as zero balance
	require.Equal(t, domain.ErrReasonInsufficientFunds, domain.ReasonString(failEntry.GetFailure().GetReason()))
	require.NotEmpty(t, failEntry.GetFailure().GetCode())
	require.Contains(t, failEntry.GetFailure().GetFacts(), "account")
	require.Contains(t, failEntry.GetFailure().GetFacts(), "asset")
}

func TestAuditLogSequenceMonotonic(t *testing.T) {
	t.Parallel()

	machine, dataStore, _ := newTestMachine(t)
	_ = dataStore
	ctx := context.Background()

	const ledgerName = "audit-sequence"

	// Create a ledger + several transactions
	result, err := machine.ApplyEntries(ctx, dataStore,
		makeEntry(t, 1, makeProposal(1, createLedgerOrder(ledgerName))),
	)
	require.NoError(t, err)
	require.NoError(t, result.Results[0].Error)

	for i := uint64(2); i <= 5; i++ {
		result, err = machine.ApplyEntries(ctx, dataStore,
			makeEntry(t, i, makeProposal(i,
				createTransactionOrder(ledgerName, true,
					newPosting("world", "bank", "USD", 100),
				),
			)),
		)
		require.NoError(t, err)
		require.NoError(t, result.Results[0].Error)
	}

	// Verify sequences are monotonically increasing (starting at 1)
	entries := listAuditEntries(t, dataStore, 0)
	require.Len(t, entries, 5)

	for i, entry := range entries {
		require.Equal(t, uint64(i+1), entry.GetSequence(), "sequence should be %d", i+1)
	}
}

func TestAuditLogAfterSequenceFilter(t *testing.T) {
	t.Parallel()

	machine, dataStore, _ := newTestMachine(t)
	_ = dataStore
	ctx := context.Background()

	const ledgerName = "audit-filter"

	// Create a ledger + 3 transactions (= 4 audit entries)
	result, err := machine.ApplyEntries(ctx, dataStore,
		makeEntry(t, 1, makeProposal(1, createLedgerOrder(ledgerName))),
	)
	require.NoError(t, err)
	require.NoError(t, result.Results[0].Error)

	for i := uint64(2); i <= 4; i++ {
		result, err = machine.ApplyEntries(ctx, dataStore,
			makeEntry(t, i, makeProposal(i,
				createTransactionOrder(ledgerName, true,
					newPosting("world", "bank", "USD", 100),
				),
			)),
		)
		require.NoError(t, err)
		require.NoError(t, result.Results[0].Error)
	}

	// All entries
	all := listAuditEntries(t, dataStore, 0)
	require.Len(t, all, 4)

	// After sequence 2: should return entries with sequence 3 and 4
	after2 := listAuditEntries(t, dataStore, 2)
	require.Len(t, after2, 2)
	require.Equal(t, uint64(3), after2[0].GetSequence())
	require.Equal(t, uint64(4), after2[1].GetSequence())

	// After sequence 4: should return nothing
	after4 := listAuditEntries(t, dataStore, 4)
	require.Empty(t, after4)
}

func TestAuditSequenceAdvances(t *testing.T) {
	t.Parallel()

	machine, dataStore, _ := newTestMachine(t)
	_ = dataStore
	ctx := context.Background()

	const ledgerName = "audit-seq"

	// Create a ledger + transaction to increment audit sequence
	result, err := machine.ApplyEntries(ctx, dataStore,
		makeEntry(t, 1, makeProposal(1, createLedgerOrder(ledgerName))),
	)
	require.NoError(t, err)
	require.NoError(t, result.Results[0].Error)

	result, err = machine.ApplyEntries(ctx, dataStore,
		makeEntry(t, 2, makeProposal(2,
			createTransactionOrder(ledgerName, true,
				newPosting("world", "bank", "USD", 1000),
			),
		)),
	)
	require.NoError(t, err)
	require.NoError(t, result.Results[0].Error)

	// Verify audit sequence is recoverable from Pebble.
	handle, err := dataStore.NewDirectReadHandle()
	require.NoError(t, err)
	defer func() { _ = handle.Close() }()

	lastAuditSeq, err := query.ReadLastAuditSequence(handle)
	require.NoError(t, err)
	require.Equal(t, uint64(2), lastAuditSeq,
		"last audit sequence should be 2 (2 entries written)")
}

// TestExtractLedgers_WrapperCoversAllLedgerScopedPayloads guards the
// regression reported in #511: numscript and prepared-query orders were
// recorded with an empty `Ledgers` list in the audit entry, so they never
// surfaced in ledger-scoped audit queries. With the wrapper-based design
// extractLedgers reads the ledger off the LedgerScopedOrder envelope, so
// every payload variant under that wrapper contributes its ledger — adding
// a new payload variant cannot regress audit attribution.
func TestExtractLedgers_WrapperCoversAllLedgerScopedPayloads(t *testing.T) {
	t.Parallel()

	// Each entry is the LedgerScopedOrder wrapper carrying one payload
	// variant. Pre-built rather than expressed via a helper because the
	// generated `Payload` interface is unexported, so callers must spell out
	// the wrapper construction in-place.
	wrappers := map[string]*raftcmdpb.LedgerScopedOrder{
		"apply": {
			Ledger:  "books",
			Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{}},
		},
		"create_ledger": {
			Ledger:  "books",
			Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{CreateLedger: &raftcmdpb.CreateLedgerOrder{}},
		},
		"delete_ledger": {
			Ledger:  "books",
			Payload: &raftcmdpb.LedgerScopedOrder_DeleteLedger{DeleteLedger: &raftcmdpb.DeleteLedgerOrder{}},
		},
		"mirror_ingest": {
			Ledger:  "books",
			Payload: &raftcmdpb.LedgerScopedOrder_MirrorIngest{MirrorIngest: &raftcmdpb.MirrorIngestOrder{}},
		},
		"promote_ledger": {
			Ledger:  "books",
			Payload: &raftcmdpb.LedgerScopedOrder_PromoteLedger{PromoteLedger: &raftcmdpb.PromoteLedgerOrder{}},
		},
		"save_ledger_metadata": {
			Ledger:  "books",
			Payload: &raftcmdpb.LedgerScopedOrder_SaveLedgerMetadata{SaveLedgerMetadata: &raftcmdpb.SaveLedgerMetadataOrder{}},
		},
		"delete_ledger_metadata": {
			Ledger:  "books",
			Payload: &raftcmdpb.LedgerScopedOrder_DeleteLedgerMetadata{DeleteLedgerMetadata: &raftcmdpb.DeleteLedgerMetadataOrder{}},
		},
		"save_numscript": {
			Ledger:  "books",
			Payload: &raftcmdpb.LedgerScopedOrder_SaveNumscript{SaveNumscript: &raftcmdpb.SaveNumscriptOrder{}},
		},
		"create_prepared_query": {
			Ledger:  "books",
			Payload: &raftcmdpb.LedgerScopedOrder_CreatePreparedQuery{CreatePreparedQuery: &raftcmdpb.CreatePreparedQueryOrder{}},
		},
		"update_prepared_query": {
			Ledger:  "books",
			Payload: &raftcmdpb.LedgerScopedOrder_UpdatePreparedQuery{UpdatePreparedQuery: &raftcmdpb.UpdatePreparedQueryOrder{}},
		},
		"delete_prepared_query": {
			Ledger:  "books",
			Payload: &raftcmdpb.LedgerScopedOrder_DeletePreparedQuery{DeletePreparedQuery: &raftcmdpb.DeletePreparedQueryOrder{}},
		},
	}

	for label, ls := range wrappers {
		t.Run(label, func(t *testing.T) {
			t.Parallel()

			order := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: ls}}
			ledgers := extractLedgers([]*raftcmdpb.Order{order})
			require.Equal(t, []string{"books"}, ledgers,
				"%s must attribute its audit entry to the wrapper ledger", label)
		})
	}
}

// TestExtractLedgers_SystemScopedPayloadsAreNotAttributed pins the other
// side of the invariant: system-scoped orders never contribute a ledger to
// the audit entry.
func TestExtractLedgers_SystemScopedPayloadsAreNotAttributed(t *testing.T) {
	t.Parallel()

	wraps := []*raftcmdpb.SystemScopedOrder{
		{Payload: &raftcmdpb.SystemScopedOrder_RegisterSigningKey{RegisterSigningKey: &raftcmdpb.RegisterSigningKeyOrder{}}},
		{Payload: &raftcmdpb.SystemScopedOrder_SetMaintenanceMode{SetMaintenanceMode: &raftcmdpb.SetMaintenanceModeOrder{}}},
		{Payload: &raftcmdpb.SystemScopedOrder_CreateQueryCheckpoint{CreateQueryCheckpoint: &raftcmdpb.CreateQueryCheckpointOrder{}}},
	}

	orders := make([]*raftcmdpb.Order, len(wraps))
	for i, w := range wraps {
		orders[i] = &raftcmdpb.Order{Type: &raftcmdpb.Order_SystemScoped{SystemScoped: w}}
	}

	require.Nil(t, extractLedgers(orders),
		"system-scoped orders must never contribute a ledger to the audit entry")
}

// TestExtractLedgers_MixedBatchDeduplicatesAndSorts checks the aggregation
// across a heterogeneous batch — ledger names are deduplicated and returned
// in a stable (sorted) order, and system-scoped orders mixed in are ignored.
func TestExtractLedgers_MixedBatchDeduplicatesAndSorts(t *testing.T) {
	t.Parallel()

	orders := []*raftcmdpb.Order{
		{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger:  "zeta",
			Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{}},
		}}},
		{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger:  "alpha",
			Payload: &raftcmdpb.LedgerScopedOrder_SaveNumscript{SaveNumscript: &raftcmdpb.SaveNumscriptOrder{}},
		}}},
		{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger:  "zeta",
			Payload: &raftcmdpb.LedgerScopedOrder_DeletePreparedQuery{DeletePreparedQuery: &raftcmdpb.DeletePreparedQueryOrder{}},
		}}},
		{Type: &raftcmdpb.Order_SystemScoped{SystemScoped: &raftcmdpb.SystemScopedOrder{
			Payload: &raftcmdpb.SystemScopedOrder_SetMaintenanceMode{SetMaintenanceMode: &raftcmdpb.SetMaintenanceModeOrder{}},
		}}},
	}

	require.Equal(t, []string{"alpha", "zeta"}, extractLedgers(orders))
}

// TestMarshalOrdersForAudit_ExcludesTechnical proves the audited bytes carry only
// business intent: two orders identical except for coverage_bits serialize to
// byte-equal audit payloads, and the stored bytes unmarshal to an Order with no
// Technical sub-message.
func TestMarshalOrdersForAudit_ExcludesTechnical(t *testing.T) {
	t.Parallel()

	mk := func(bits []byte) *raftcmdpb.Order {
		return &raftcmdpb.Order{
			Type: &raftcmdpb.Order_LedgerScoped{
				LedgerScoped: &raftcmdpb.LedgerScopedOrder{Ledger: "ledger-a"},
			},
			Technical: &raftcmdpb.OrderTechnical{CoverageBits: bits},
		}
	}

	a := marshalOrdersForAudit([]*raftcmdpb.Order{mk([]byte{0b0001})})
	b := marshalOrdersForAudit([]*raftcmdpb.Order{mk([]byte{0b1110})})

	require.Len(t, a, 1)
	require.Len(t, b, 1)
	require.Equal(t, a[0], b[0], "coverage_bits must not change the audited order bytes")

	var decoded raftcmdpb.Order
	require.NoError(t, decoded.UnmarshalVT(a[0]))
	require.Nil(t, decoded.GetTechnical(), "audited bytes must not carry OrderTechnical")
	require.Equal(t, "ledger-a", decoded.GetLedgerScoped().GetLedger(),
		"business payload must survive")
}

// Log sequence range tests previously pinned the extractLogSequenceRange
// helper. The accumulator now lives inside processing.ProcessOrders'
// single pass — see processor_test.go for the equivalent invariants
// (an all-Reference batch wouldn't even reach ProcessOrders today: the
// dedup gate above short-circuits replays before the pipeline).
