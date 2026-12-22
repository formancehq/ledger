package check

import (
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	domainreplay "github.com/formancehq/ledger/v3/internal/domain/replay"
	"github.com/formancehq/ledger/v3/internal/pkg/bitset"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

// --- applyPostings tests ---

func TestApplyPostingsSinglePosting(t *testing.T) {
	t.Parallel()

	rs := newTestReplayStore(t)

	postings := []*commonpb.Posting{
		newPosting("alice", "bob", "USD", 100),
	}

	require.NoError(t, domainreplay.ApplyPostings("ledger", postings, rs))

	// Source (alice): output increased by 100
	sourceKey := domain.VolumeKey{
		AccountKey: domain.AccountKey{LedgerName: "ledger", Account: "alice"},
		Asset:      "USD",
	}
	srcPair := readVolume(t, rs, sourceKey.Bytes())
	require.Equal(t, "0", srcPair.GetInput().ToBigInt().String())
	require.Equal(t, "100", srcPair.GetOutput().ToBigInt().String())

	// Destination (bob): input increased by 100
	destKey := domain.VolumeKey{
		AccountKey: domain.AccountKey{LedgerName: "ledger", Account: "bob"},
		Asset:      "USD",
	}
	dstPair := readVolume(t, rs, destKey.Bytes())
	require.Equal(t, "100", dstPair.GetInput().ToBigInt().String())
	require.Equal(t, "0", dstPair.GetOutput().ToBigInt().String())
}

func TestApplyPostingsMultiplePostings(t *testing.T) {
	t.Parallel()

	rs := newTestReplayStore(t)

	postings := []*commonpb.Posting{
		newPosting("treasury", "alice", "USD", 500),
		newPosting("treasury", "bob", "USD", 300),
	}

	require.NoError(t, domainreplay.ApplyPostings("ledger", postings, rs))

	// Treasury: output = 500 + 300 = 800
	treasuryKey := domain.VolumeKey{
		AccountKey: domain.AccountKey{LedgerName: "ledger", Account: "treasury"},
		Asset:      "USD",
	}
	pair := readVolume(t, rs, treasuryKey.Bytes())
	require.Equal(t, "0", pair.GetInput().ToBigInt().String())
	require.Equal(t, "800", pair.GetOutput().ToBigInt().String())
}

func TestApplyPostingsAccumulatesAcrossCalls(t *testing.T) {
	t.Parallel()

	rs := newTestReplayStore(t)

	require.NoError(t, domainreplay.ApplyPostings("ledger", []*commonpb.Posting{
		newPosting("world", "alice", "USD", 100),
	}, rs))
	require.NoError(t, domainreplay.ApplyPostings("ledger", []*commonpb.Posting{
		newPosting("world", "alice", "USD", 200),
	}, rs))

	aliceKey := domain.VolumeKey{
		AccountKey: domain.AccountKey{LedgerName: "ledger", Account: "alice"},
		Asset:      "USD",
	}
	pair := readVolume(t, rs, aliceKey.Bytes())
	require.Equal(t, "300", pair.GetInput().ToBigInt().String())
}

func TestCheckReversionInvariantsValidCreationAndRevert(t *testing.T) {
	t.Parallel()

	knownTxIDs := make(map[string]*bitset.Bitset)
	revertedTxIDs := make(map[string]*bitset.Bitset)
	var errors []*servicepb.CheckStoreError

	callback := func(event *servicepb.CheckStoreEvent) {
		if e, ok := event.GetType().(*servicepb.CheckStoreEvent_Error); ok {
			errors = append(errors, e.Error)
		}
	}

	// Create tx 1
	checkReversionInvariants("ledger", 1, &commonpb.LedgerLogPayload{
		Payload: &commonpb.LedgerLogPayload_CreatedTransaction{
			CreatedTransaction: &commonpb.CreatedTransaction{
				Transaction: &commonpb.Transaction{Id: 1},
			},
		},
	}, knownTxIDs, revertedTxIDs, callback)

	require.Empty(t, errors)

	// Revert tx 1 (valid)
	checkReversionInvariants("ledger", 2, &commonpb.LedgerLogPayload{
		Payload: &commonpb.LedgerLogPayload_RevertedTransaction{
			RevertedTransaction: &commonpb.RevertedTransaction{
				RevertedTransactionId: 1,
				RevertTransaction:     &commonpb.Transaction{Id: 2},
			},
		},
	}, knownTxIDs, revertedTxIDs, callback)

	require.Empty(t, errors, "valid revert should produce no errors")

	// Verify tx 1 is tracked as reverted
	require.True(t, revertedTxIDs["ledger"].Test(1))
	// Verify revert tx (ID 2) is tracked as known
	require.True(t, knownTxIDs["ledger"].Test(2))
}

func TestCheckReversionInvariantsDoubleRevert(t *testing.T) {
	t.Parallel()

	knownTxIDs := make(map[string]*bitset.Bitset)
	revertedTxIDs := make(map[string]*bitset.Bitset)
	var errors []*servicepb.CheckStoreError

	callback := func(event *servicepb.CheckStoreEvent) {
		if e, ok := event.GetType().(*servicepb.CheckStoreEvent_Error); ok {
			errors = append(errors, e.Error)
		}
	}

	// Create tx 1
	checkReversionInvariants("ledger", 1, &commonpb.LedgerLogPayload{
		Payload: &commonpb.LedgerLogPayload_CreatedTransaction{
			CreatedTransaction: &commonpb.CreatedTransaction{
				Transaction: &commonpb.Transaction{Id: 1},
			},
		},
	}, knownTxIDs, revertedTxIDs, callback)

	// Revert tx 1 (valid)
	checkReversionInvariants("ledger", 2, &commonpb.LedgerLogPayload{
		Payload: &commonpb.LedgerLogPayload_RevertedTransaction{
			RevertedTransaction: &commonpb.RevertedTransaction{
				RevertedTransactionId: 1,
				RevertTransaction:     &commonpb.Transaction{Id: 2},
			},
		},
	}, knownTxIDs, revertedTxIDs, callback)

	require.Empty(t, errors)

	// Double-revert tx 1
	checkReversionInvariants("ledger", 3, &commonpb.LedgerLogPayload{
		Payload: &commonpb.LedgerLogPayload_RevertedTransaction{
			RevertedTransaction: &commonpb.RevertedTransaction{
				RevertedTransactionId: 1,
				RevertTransaction:     &commonpb.Transaction{Id: 3},
			},
		},
	}, knownTxIDs, revertedTxIDs, callback)

	require.Len(t, errors, 1)
	require.Equal(t, servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_REVERTED_MISMATCH, errors[0].GetErrorType())
	require.Contains(t, errors[0].GetMessage(), "double-reverts")
}

func TestCheckReversionInvariantsRevertNonExistent(t *testing.T) {
	t.Parallel()

	knownTxIDs := make(map[string]*bitset.Bitset)
	revertedTxIDs := make(map[string]*bitset.Bitset)
	var errors []*servicepb.CheckStoreError

	callback := func(event *servicepb.CheckStoreEvent) {
		if e, ok := event.GetType().(*servicepb.CheckStoreEvent_Error); ok {
			errors = append(errors, e.Error)
		}
	}

	// Revert tx 999 without ever creating it
	checkReversionInvariants("ledger", 1, &commonpb.LedgerLogPayload{
		Payload: &commonpb.LedgerLogPayload_RevertedTransaction{
			RevertedTransaction: &commonpb.RevertedTransaction{
				RevertedTransactionId: 999,
				RevertTransaction:     &commonpb.Transaction{Id: 1},
			},
		},
	}, knownTxIDs, revertedTxIDs, callback)

	require.Len(t, errors, 1)
	require.Equal(t, servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_REVERTED_MISMATCH, errors[0].GetErrorType())
	require.Contains(t, errors[0].GetMessage(), "non-existent")
}

func TestCheckReversionInvariantsMultipleLedgersIsolated(t *testing.T) {
	t.Parallel()

	knownTxIDs := make(map[string]*bitset.Bitset)
	revertedTxIDs := make(map[string]*bitset.Bitset)
	var errors []*servicepb.CheckStoreError

	callback := func(event *servicepb.CheckStoreEvent) {
		if e, ok := event.GetType().(*servicepb.CheckStoreEvent_Error); ok {
			errors = append(errors, e.Error)
		}
	}

	// Create tx 1 in ledger-a
	checkReversionInvariants("ledger-a", 1, &commonpb.LedgerLogPayload{
		Payload: &commonpb.LedgerLogPayload_CreatedTransaction{
			CreatedTransaction: &commonpb.CreatedTransaction{
				Transaction: &commonpb.Transaction{Id: 1},
			},
		},
	}, knownTxIDs, revertedTxIDs, callback)

	// Try to revert tx 1 from ledger-b (different ledger — tx 1 doesn't exist there)
	checkReversionInvariants("ledger-b", 2, &commonpb.LedgerLogPayload{
		Payload: &commonpb.LedgerLogPayload_RevertedTransaction{
			RevertedTransaction: &commonpb.RevertedTransaction{
				RevertedTransactionId: 1,
				RevertTransaction:     &commonpb.Transaction{Id: 1},
			},
		},
	}, knownTxIDs, revertedTxIDs, callback)

	require.Len(t, errors, 1, "ledgers should be isolated for reversion tracking")
	require.Contains(t, errors[0].GetMessage(), "non-existent")
}

func TestCheckReversionInvariantsNilPayload(t *testing.T) {
	t.Parallel()

	knownTxIDs := make(map[string]*bitset.Bitset)
	revertedTxIDs := make(map[string]*bitset.Bitset)
	var errors []*servicepb.CheckStoreError

	callback := func(event *servicepb.CheckStoreEvent) {
		if e, ok := event.GetType().(*servicepb.CheckStoreEvent_Error); ok {
			errors = append(errors, e.Error)
		}
	}

	// Nil RevertedTransaction payload should not panic
	checkReversionInvariants("ledger", 1, &commonpb.LedgerLogPayload{
		Payload: &commonpb.LedgerLogPayload_RevertedTransaction{
			RevertedTransaction: nil,
		},
	}, knownTxIDs, revertedTxIDs, callback)

	require.Empty(t, errors)
}

func TestApplyPostingsMultipleAssets(t *testing.T) {
	t.Parallel()

	rs := newTestReplayStore(t)

	postings := []*commonpb.Posting{
		newPosting("world", "alice", "USD", 100),
		newPosting("world", "alice", "EUR", 200),
	}

	require.NoError(t, domainreplay.ApplyPostings("ledger", postings, rs))

	usdKey := domain.VolumeKey{
		AccountKey: domain.AccountKey{LedgerName: "ledger", Account: "alice"},
		Asset:      "USD",
	}
	eurKey := domain.VolumeKey{
		AccountKey: domain.AccountKey{LedgerName: "ledger", Account: "alice"},
		Asset:      "EUR",
	}

	usdPair := readVolume(t, rs, usdKey.Bytes())
	require.Equal(t, "100", usdPair.GetInput().ToBigInt().String())

	eurPair := readVolume(t, rs, eurKey.Bytes())
	require.Equal(t, "200", eurPair.GetInput().ToBigInt().String())
}

func TestApplyPostingsZeroAmount(t *testing.T) {
	t.Parallel()

	rs := newTestReplayStore(t)

	postings := []*commonpb.Posting{
		newPosting("alice", "bob", "USD", 0),
	}

	require.NoError(t, domainreplay.ApplyPostings("ledger", postings, rs))

	// Both source and dest should have zero volumes
	srcKey := domain.VolumeKey{
		AccountKey: domain.AccountKey{LedgerName: "ledger", Account: "alice"},
		Asset:      "USD",
	}
	srcPair := readVolume(t, rs, srcKey.Bytes())
	require.Equal(t, big.NewInt(0), srcPair.GetOutput().ToBigInt())
	require.Equal(t, big.NewInt(0), srcPair.GetInput().ToBigInt())
}
