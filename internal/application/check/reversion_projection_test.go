package check

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

func TestReversionProjectionReloadsSparseTransactionIDs(t *testing.T) {
	t.Parallel()

	const txID = uint64(math.MaxUint64)
	projection := newReversionProjection(newTestReplayStore(t))
	var findings []*servicepb.CheckStoreError
	emit := func(event *servicepb.CheckStoreEvent) {
		findings = append(findings, event.GetError())
	}
	create := &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_CreatedTransaction{
		CreatedTransaction: &commonpb.CreatedTransaction{Transaction: &commonpb.Transaction{Id: txID}},
	}}
	revert := &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_RevertedTransaction{
		RevertedTransaction: &commonpb.RevertedTransaction{RevertedTransactionId: txID},
	}}
	otherWord := &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_CreatedTransaction{
		CreatedTransaction: &commonpb.CreatedTransaction{Transaction: &commonpb.Transaction{Id: 1}},
	}}
	otherRevert := &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_RevertedTransaction{
		RevertedTransaction: &commonpb.RevertedTransaction{RevertedTransactionId: 1},
	}}

	// Switch words before each reread so the cache cannot satisfy the lookup.
	require.NoError(t, projection.observe("ledger", 1, create, emit))
	require.NoError(t, projection.observe("ledger", 2, otherWord, emit))
	require.NoError(t, projection.observe("ledger", 3, revert, emit))
	require.NoError(t, projection.observe("ledger", 4, otherRevert, emit))
	require.Empty(t, findings)

	require.NoError(t, projection.observe("ledger", 5, revert, emit))
	require.Len(t, findings, 1)
	require.Contains(t, findings[0].GetMessage(), "log 5 double-reverts")
	require.Equal(t, txID, findings[0].GetTransactionId())

	// A stored-log fallback with a malformed name must not alias "ledger".
	require.NoError(t, projection.observe("ledger\x00", 6, revert, emit))
	require.Len(t, findings, 2)
	require.Contains(t, findings[1].GetMessage(), "log 6 reverts non-existent")
	require.Equal(t, "ledger\x00", findings[1].GetLedger())
}

func TestReversionProjectionComparesSparseStoredWords(t *testing.T) {
	t.Parallel()

	const lastWord = math.MaxUint64 / 64
	store := createTestStore(t)
	writeReversionWord(t, store, "ghost", 0, 0)
	writeReversionWord(t, store, "ghost", lastWord, 1)
	writeReversionWord(t, store, "ledger", 0, 1)
	writeReversionWord(t, store, "ledger", lastWord, 1<<62|1<<63)
	writeReversionWord(t, store, "ledger", lastWord+1, 1)

	projection := newReversionProjection(newTestReplayStore(t))
	require.NoError(t, projection.reverted.set("ledger", 1))
	require.NoError(t, projection.reverted.set("ledger", math.MaxUint64))

	handle, err := store.NewReadHandle()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, handle.Close()) })

	var findings []*servicepb.CheckStoreError
	require.NoError(t, projection.compare(t.Context(), handle,
		func(ledger string) (bool, error) { return ledger == "ledger", nil },
		func(event *servicepb.CheckStoreEvent) { findings = append(findings, event.GetError()) },
	))

	require.Len(t, findings, 5)
	require.Contains(t, findings[0].GetMessage(), "non-live ledger")
	require.Equal(t, "ghost", findings[0].GetLedger())
	require.Contains(t, findings[1].GetMessage(), "unaudited reversion bit")
	require.Equal(t, uint64(0), findings[1].GetTransactionId())
	require.Contains(t, findings[2].GetMessage(), "reversion bit missing")
	require.Equal(t, uint64(1), findings[2].GetTransactionId())
	require.Contains(t, findings[3].GetMessage(), "unaudited reversion bit")
	require.Equal(t, uint64(math.MaxUint64-1), findings[3].GetTransactionId())
	require.Contains(t, findings[4].GetMessage(), "word index exceeds")
}
