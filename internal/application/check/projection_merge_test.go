package check

import (
	"testing"

	"github.com/cockroachdb/pebble/v2"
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
		{name: "replay", wantErr: "closing replay transaction iterator: unknown tx op tag: 0xff"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			store, replay := createTestStore(t), newTestReplayStore(t)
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
				if tc.name == "replay" && id == 3 {
					// Use a merge operand so Pebble fails while advancing, before decoding a replay row.
					require.NoError(t, replay.db.Merge(replayKey(replayPrefixTransaction, key.Bytes()), []byte{0xff}, pebble.NoSync))
				} else {
					require.NoError(t, replay.CreateTransaction(key.Bytes(), id, nil, nil, nil, 0))
				}
			}
			require.NoError(t, batch.Commit())
			reader, err := store.NewReadHandle()
			require.NoError(t, err)
			defer func() { require.NoError(t, reader.Close()) }()

			checker := NewChecker(store, attrs, logging.Testing())
			var findings []*servicepb.CheckStoreError
			checker.compareTransactions(t.Context(), reader, replay, func(event *servicepb.CheckStoreEvent) {
				findings = append(findings, event.GetError())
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
