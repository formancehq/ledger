package check

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestCheckerTransactionProjectionAliasDoesNotSatisfyCanonicalRow(t *testing.T) {
	t.Parallel()

	machine, store, attrs := newFSMPurgeMachine(t)
	applyFSMPurgeProposal(t, machine, store, attrs, 1, createLedgerOrder("ledger"))
	applyFSMPurgeProposal(t, machine, store, attrs, 2, fsmPurgeTransactionOrder("world", "alice", ""))
	require.Empty(t, runFSMPurgeCheck(t, store, attrs))

	key := domain.TransactionKey{LedgerName: "ledger", ID: 1}
	canonical := key.Bytes()
	alias := append(key.Bytes(), 1)
	var parsedAlias domain.TransactionKey
	require.NoError(t, parsedAlias.Unmarshal(alias))
	require.Equal(t, key, parsedAlias)

	handle, err := store.NewReadHandle()
	require.NoError(t, err)
	value, err := attrs.Transaction.Get(handle, canonical)
	closeErr := handle.Close()
	require.NoError(t, err)
	require.NoError(t, closeErr)
	require.NotNil(t, value)

	// Move only the stored transaction projection, preserving audit and logs.
	batch := store.OpenWriteSession()
	defer func() { _ = batch.Cancel() }() // Best-effort cleanup after commit or assertion failure.
	require.NoError(t, attrs.Transaction.Delete(batch, canonical))
	_, err = attrs.Transaction.Set(batch, alias, value)
	require.NoError(t, err)
	require.NoError(t, batch.Commit())

	findings := runFSMPurgeCheck(t, store, attrs)
	require.Len(t, findings, 2)
	messages := make([]string, 0, len(findings))
	for _, finding := range findings {
		require.Equal(t, servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_TRANSACTION_UPDATE_MISMATCH, finding.GetErrorType())
		require.Equal(t, key.LedgerName, finding.GetLedger())
		require.Equal(t, key.ID, finding.GetTransactionId())
		messages = append(messages, finding.GetMessage())
	}
	require.ElementsMatch(t, []string{
		"transaction state missing for tx 1",
		"unexpected transaction in live store for tx 1 (no matching log)",
	}, messages)
}

func TestCheckerTransactionProjectionReadFailureIsNotExhaustion(t *testing.T) {
	t.Parallel()

	machine, store, attrs := newFSMPurgeMachine(t)
	applyFSMPurgeProposal(t, machine, store, attrs, 1, createLedgerOrder("ledger"))
	applyFSMPurgeProposal(t, machine, store, attrs, 2,
		fsmPurgeTransactionOrder("world", "alice", ""),
		fsmPurgeTransactionOrder("world", "bob", ""),
		fsmPurgeTransactionOrder("world", "carl", ""))
	require.Empty(t, runFSMPurgeCheck(t, store, attrs))

	// A failed live cursor cannot establish that the remaining audited rows
	// are absent. Keep the keys and audit intact and fail decoding the middle row.
	key := domain.TransactionKey{LedgerName: "ledger", ID: 2}
	physicalKey := key.AppendBytes([]byte{dal.ZoneAttributes, dal.SubAttrTransaction})
	batch := store.OpenWriteSession()
	defer func() { _ = batch.Cancel() }() // Best-effort cleanup after commit or assertion failure.
	require.NoError(t, batch.SetBytes(physicalKey, []byte{0xff}))
	require.NoError(t, batch.Commit())

	findings := runFSMPurgeCheck(t, store, attrs)
	require.Len(t, findings, 1)
	require.Equal(t, servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_TRANSACTION_UPDATE_MISMATCH, findings[0].GetErrorType())
	require.Contains(t, findings[0].GetMessage(), "live transaction iterator error: unmarshaling value:")
	require.Zero(t, findings[0].GetTransactionId())
}

func TestCheckerTransactionProjectionLateIteratorFailure(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		wantErr string
	}{
		{name: "live", wantErr: "live transaction iterator error: unmarshaling value:"},
		{name: "replay", wantErr: "closing replay transaction iterator: context canceled"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			store := createTestStore(t)
			replayCtx, cancel := context.WithCancel(t.Context())
			defer cancel()
			replay, err := newReplayStore(replayCtx)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, replay.Close()) })
			attrs := attributes.New()
			batch := store.OpenWriteSession()
			t.Cleanup(func() { require.NoError(t, batch.Cancel()) })
			for _, id := range []uint64{1, 2, 3, 4} {
				key := domain.TransactionKey{LedgerName: "ledger", ID: id}
				if tc.name == "live" && id == 3 {
					physicalKey := key.AppendBytes([]byte{dal.ZoneAttributes, dal.SubAttrTransaction})
					require.NoError(t, batch.SetBytes(physicalKey, []byte{0xff}))
				} else {
					sequence := id
					if id == 1 {
						sequence = 10 // Report a real mismatch before either cursor fails.
					}
					_, err := attrs.Transaction.Set(batch, key.Bytes(), &commonpb.TransactionState{CreatedByLog: sequence})
					require.NoError(t, err)
				}
				require.NoError(t, replay.CreateTransaction(key.Bytes(), id, nil, nil, nil, 0))
			}
			require.NoError(t, batch.Commit())
			reader, err := store.NewReadHandle()
			require.NoError(t, err)
			defer func() { require.NoError(t, reader.Close()) }()

			checker := NewChecker(store, attrs, logging.Testing())
			var findings []*servicepb.CheckStoreError
			checker.compareTransactions(t.Context(), reader, replay, func(event *servicepb.CheckStoreEvent) {
				findings = append(findings, event.GetError())
				if tc.name == "replay" && len(findings) == 1 {
					// Only the scratch cursor fails on its next move. The
					// comparison context and live cursor remain valid.
					cancel()
				}
			})

			require.Len(t, findings, 2, "keep the first mismatch and iterator error without false findings for the unverified suffix: %v", findings)
			for _, finding := range findings {
				require.Equal(t, servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_TRANSACTION_UPDATE_MISMATCH, finding.GetErrorType())
			}
			require.Equal(t, uint64(1), findings[0].GetTransactionId())
			require.Contains(t, findings[0].GetMessage(), "transaction state mismatch for tx 1:")
			require.Zero(t, findings[1].GetTransactionId())
			require.Contains(t, findings[1].GetMessage(), tc.wantErr)
		})
	}
}

func TestCheckerTransactionMetadataJoinDetectsMissingAndChangedFields(t *testing.T) {
	t.Parallel()
	engine := newTestEngine(t)
	engine.processAndCommit(createLedgerOrder("test"))
	for range 3 {
		engine.processAndCommit(createTransactionWithMetadataOrder("test", true,
			map[string]string{"env": "prod", "region": "eu"}, nil,
			newPosting("world", "alice", "USD", 1)))
	}
	require.Empty(t, collectCheckErrors(t, engine.store, engine.attrs))

	batch := engine.store.OpenWriteSession()
	for _, id := range []uint64{1, 2} {
		key := (domain.TransactionKey{LedgerName: "test", ID: id}).Bytes()
		row, err := engine.attrs.Transaction.Get(engine.store, key)
		require.NoError(t, err)
		if id == 1 {
			delete(row.GetMetadata(), "env")
			row.Metadata["other"] = commonpb.NewStringValue("prod")
		} else {
			row.Metadata["region"] = commonpb.NewStringValue("us")
		}
		_, err = engine.attrs.Transaction.Set(batch, key, row)
		require.NoError(t, err)
	}
	require.NoError(t, batch.Commit())

	got := errorsOfType(collectCheckErrors(t, engine.store, engine.attrs), servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_TRANSACTION_UPDATE_MISMATCH)
	require.Len(t, got, 2)
	require.EqualValues(t, 1, got[0].GetTransactionId())
	require.EqualValues(t, 2, got[1].GetTransactionId())
}

func TestCheckerTransactionPostingSpillPreservesOrderAndLedgerCleanup(t *testing.T) {
	t.Parallel()
	replay, store := newTestReplayStore(t), createTestStore(t)
	attrs := attributes.New()
	checker := NewChecker(store, attrs, logging.Testing())
	key := (domain.TransactionKey{LedgerName: "ledger", ID: 1}).Bytes()
	postings := make([]*commonpb.Posting, maxInlineTransactionPostings+1)
	for i := range postings {
		postings[i] = newPosting("world", "alice", "USD", int64(i+1))
	}
	require.NoError(t, replay.CreateTransaction(key, 1, nil, nil, postings, 0))

	state, err := replay.transactionBase(key)
	require.NoError(t, err)
	require.Empty(t, state.GetPostings(), "the large list must not be copied to the base")

	check := func(expectedFindings int) {
		t.Helper()

		batch := store.OpenWriteSession()
		_, err := attrs.Transaction.Set(batch, key, &commonpb.TransactionState{CreatedByLog: 1, Postings: postings})
		require.NoError(t, err)
		require.NoError(t, batch.Commit())
		reader, err := store.NewReadHandle()
		require.NoError(t, err)
		defer func() { require.NoError(t, reader.Close()) }()

		var findings []*servicepb.CheckStoreEvent
		count := checker.compareTransactions(t.Context(), reader, replay, func(e *servicepb.CheckStoreEvent) {
			findings = append(findings, e)
		})
		require.Equal(t, expectedFindings, count)
		require.Len(t, findings, expectedFindings)
		if expectedFindings != 0 {
			require.EqualValues(t, 1, findings[0].GetError().GetTransactionId())
			require.Contains(t, findings[0].GetError().GetMessage(), "transaction state mismatch")
		}
	}
	check(0)
	postings[0], postings[1] = postings[1], postings[0]
	check(1)

	require.NoError(t, replay.deleteLedgerData("ledger"))
	require.NoError(t, replay.CreateTransaction(key, 1, nil, nil, postings[:2], 0))
	postings = postings[:2]
	check(0)
}
