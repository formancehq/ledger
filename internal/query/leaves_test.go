package query

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

// Profile labels and kinds are user-visible in query profiles, so every name
// the compiler passes through dirName is pinned in both directions.
func TestDirName(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct{ asc, desc string }{
		{"PebbleAccountIterator", "PebbleReverseAccountIterator"},
		{"PebbleAccount", "PebbleReverseAccount"},
		{"PebbleTxIterator", "PebbleReverseTxIterator"},
		{"PebbleTx", "PebbleReverseTx"},
		{"PebbleTxRangeIterator", "PebbleReverseTxRangeIterator"},
		{"LedgerLogIterator", "ReverseLedgerLogIterator"},
		{"LedgerLog", "ReverseLedgerLog"},
		{"LedgerLogRangeIterator", "ReverseLedgerLogRangeIterator"},
		{"AndIterator", "ReverseAndIterator"},
		{"OrIterator", "ReverseOrIterator"},
		{"NotIterator", "ReverseNotIterator"},
		{"BitsetIterator", "ReverseBitsetIterator"},
		{"EventResolveIterator", "ReverseEventResolveIterator"},
		{"SliceIterator", "ReverseSliceIterator"},
		{"PrefixIterator", "ReversePrefixIterator"},
		{"AddressTxIterator", "ReverseAddressTxIterator"},
		{"MonotoneDateIterator", "ReverseMonotoneDateIterator"},
	} {
		require.Equal(t, tc.asc, dirName[readstore.Asc](tc.asc))
		require.Equal(t, tc.desc, dirName[readstore.Desc](tc.asc))
	}
}

func TestCreatingErr(t *testing.T) {
	t.Parallel()

	cause := errors.New("boom")

	asc := creatingErr[readstore.Asc]("tx range iterator", cause)
	require.EqualError(t, asc, "creating tx range iterator: boom")
	require.ErrorIs(t, asc, cause)

	desc := creatingErr[readstore.Desc]("tx range iterator", cause)
	require.EqualError(t, desc, "creating reverse tx range iterator: boom")
	require.ErrorIs(t, desc, cause)
}
