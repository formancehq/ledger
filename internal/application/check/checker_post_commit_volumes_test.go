package check

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	domainreplay "github.com/formancehq/ledger/v3/internal/domain/replay"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

// pcvRow is a single (account, asset, color) post-commit volume row for the
// test builder below.
type pcvRow struct {
	account, asset, color, input, output string
}

func buildPCV(rows ...pcvRow) *commonpb.PostCommitVolumes {
	byAccount := map[string]*commonpb.VolumesByAssets{}
	for _, r := range rows {
		byAccount[r.account] = &commonpb.VolumesByAssets{
			Volumes: append(byAccount[r.account].GetVolumes(), &commonpb.VolumeEntry{
				Asset: r.asset,
				Color: r.color,
				Volumes: &commonpb.Volumes{
					Input:  commonpb.MustBigUintFromDecimal(r.input),
					Output: commonpb.MustBigUintFromDecimal(r.output),
				},
			}),
		}
	}

	return &commonpb.PostCommitVolumes{VolumesByAccount: byAccount}
}

func coloredPosting(source, destination, asset, color string, amount int64) *commonpb.Posting {
	p := newPosting(source, destination, asset, amount)
	p.Color = color

	return p
}

// runPCVCheck applies postings to a fresh replay store (mirroring the checker's
// pre-purge replay state) and runs compareTransactionPostCommitVolumes against a
// created transaction carrying pcv. It returns the VOLUME_MISMATCH messages.
func runPCVCheck(t *testing.T, postings []*commonpb.Posting, pcv *commonpb.PostCommitVolumes) []string {
	t.Helper()

	rs := newTestReplayStore(t)
	require.NoError(t, domainreplay.ApplyPostings("ledger", postings, rs))

	data := &commonpb.LedgerLogPayload{
		Payload: &commonpb.LedgerLogPayload_CreatedTransaction{
			CreatedTransaction: &commonpb.CreatedTransaction{
				Transaction: &commonpb.Transaction{Id: 1, Postings: postings, PostCommitVolumes: pcv},
			},
		},
	}

	var msgs []string

	err := compareTransactionPostCommitVolumes(t.Context(), "ledger", 7, data, rs, func(e *servicepb.CheckStoreEvent) {
		if ev := e.GetError(); ev != nil &&
			ev.GetErrorType() == servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_VOLUME_MISMATCH {
			msgs = append(msgs, ev.GetMessage())
		}
	})
	require.NoError(t, err)

	return msgs
}

func TestCompareTransactionPostCommitVolumes_Valid(t *testing.T) {
	t.Parallel()

	postings := []*commonpb.Posting{newPosting("world", "alice", "USD", 100)}
	pcv := buildPCV(
		pcvRow{account: "world", asset: "USD", input: "0", output: "100"},
		pcvRow{account: "alice", asset: "USD", input: "100", output: "0"},
	)

	require.Empty(t, runPCVCheck(t, postings, pcv), "a correct snapshot must not emit any mismatch")
}

func TestCompareTransactionPostCommitVolumes_DetectsMissingRow(t *testing.T) {
	t.Parallel()

	postings := []*commonpb.Posting{newPosting("world", "alice", "USD", 100)}
	// Drop the alice row.
	pcv := buildPCV(pcvRow{account: "world", asset: "USD", input: "0", output: "100"})

	msgs := runPCVCheck(t, postings, pcv)
	require.Len(t, msgs, 1)
	require.Contains(t, msgs[0], "is missing")
	require.Contains(t, msgs[0], "alice")
}

func TestCompareTransactionPostCommitVolumes_DetectsExtraRow(t *testing.T) {
	t.Parallel()

	postings := []*commonpb.Posting{newPosting("world", "alice", "USD", 100)}
	pcv := buildPCV(
		pcvRow{account: "world", asset: "USD", input: "0", output: "100"},
		pcvRow{account: "alice", asset: "USD", input: "100", output: "0"},
		// bob was never touched by the postings.
		pcvRow{account: "bob", asset: "USD", input: "5", output: "0"},
	)

	msgs := runPCVCheck(t, postings, pcv)
	require.Len(t, msgs, 1)
	require.Contains(t, msgs[0], "unexpected")
	require.Contains(t, msgs[0], "bob")
}

func TestCompareTransactionPostCommitVolumes_DetectsModifiedRow(t *testing.T) {
	t.Parallel()

	postings := []*commonpb.Posting{newPosting("world", "alice", "USD", 100)}
	pcv := buildPCV(
		pcvRow{account: "world", asset: "USD", input: "0", output: "100"},
		// alice output tampered from 0 to 100.
		pcvRow{account: "alice", asset: "USD", input: "100", output: "100"},
	)

	msgs := runPCVCheck(t, postings, pcv)
	require.Len(t, msgs, 1)
	require.Contains(t, msgs[0], "mismatch")
	require.Contains(t, msgs[0], "alice")
}

func TestCompareTransactionPostCommitVolumes_DetectsMissingZeroValuedField(t *testing.T) {
	t.Parallel()

	postings := []*commonpb.Posting{newPosting("world", "alice", "USD", 100)}
	pcv := buildPCV(
		pcvRow{account: "world", asset: "USD", input: "0", output: "100"},
		pcvRow{account: "alice", asset: "USD", input: "100", output: "0"},
	)
	pcv.VolumesByAccount["alice"].Volumes[0].Volumes.Output = nil

	msgs := runPCVCheck(t, postings, pcv)
	require.Len(t, msgs, 1)
	require.Contains(t, msgs[0], "invalid amounts")
	require.Contains(t, msgs[0], "input and output must be present")
}

func TestCompareTransactionPostCommitVolumes_DetectsDuplicateRow(t *testing.T) {
	t.Parallel()

	postings := []*commonpb.Posting{newPosting("world", "alice", "USD", 100)}
	pcv := buildPCV(
		pcvRow{account: "world", asset: "USD", input: "0", output: "100"},
		pcvRow{account: "alice", asset: "USD", input: "100", output: "0"},
		// duplicate alice/USD row.
		pcvRow{account: "alice", asset: "USD", input: "100", output: "0"},
	)

	msgs := runPCVCheck(t, postings, pcv)
	require.Len(t, msgs, 1)
	require.Contains(t, msgs[0], "duplicate")
}

func TestCompareTransactionPostCommitVolumes_ColorsAreDistinctTuples(t *testing.T) {
	t.Parallel()

	postings := []*commonpb.Posting{
		coloredPosting("world", "alice", "USD", "RED", 100),
		coloredPosting("world", "alice", "USD", "", 50),
	}

	t.Run("correct per-color rows pass", func(t *testing.T) {
		t.Parallel()

		pcv := buildPCV(
			pcvRow{account: "world", asset: "USD", color: "RED", input: "0", output: "100"},
			pcvRow{account: "world", asset: "USD", color: "", input: "0", output: "50"},
			pcvRow{account: "alice", asset: "USD", color: "RED", input: "100", output: "0"},
			pcvRow{account: "alice", asset: "USD", color: "", input: "50", output: "0"},
		)

		require.Empty(t, runPCVCheck(t, postings, pcv))
	})

	t.Run("a missing color bucket is a missing row", func(t *testing.T) {
		t.Parallel()

		// Omit the uncolored alice bucket.
		pcv := buildPCV(
			pcvRow{account: "world", asset: "USD", color: "RED", input: "0", output: "100"},
			pcvRow{account: "world", asset: "USD", color: "", input: "0", output: "50"},
			pcvRow{account: "alice", asset: "USD", color: "RED", input: "100", output: "0"},
		)

		msgs := runPCVCheck(t, postings, pcv)
		require.Len(t, msgs, 1)
		require.Contains(t, msgs[0], "is missing")
		require.Contains(t, msgs[0], "alice")
	})
}

func TestCompareTransactionPostCommitVolumes_RevertBranch(t *testing.T) {
	t.Parallel()

	// The compensating transaction carries its own post-revert snapshot on the
	// RevertTransaction; a tampered value must surface.
	postings := []*commonpb.Posting{newPosting("alice", "world", "USD", 100)}

	rs := newTestReplayStore(t)
	require.NoError(t, domainreplay.ApplyPostings("ledger", postings, rs))

	data := &commonpb.LedgerLogPayload{
		Payload: &commonpb.LedgerLogPayload_RevertedTransaction{
			RevertedTransaction: &commonpb.RevertedTransaction{
				RevertedTransactionId: 1,
				RevertTransaction: &commonpb.Transaction{
					Id:       2,
					Postings: postings,
					PostCommitVolumes: buildPCV(
						pcvRow{account: "alice", asset: "USD", input: "0", output: "999"}, // tampered
						pcvRow{account: "world", asset: "USD", input: "100", output: "0"},
					),
				},
			},
		},
	}

	var msgs []string

	err := compareTransactionPostCommitVolumes(t.Context(), "ledger", 7, data, rs, func(e *servicepb.CheckStoreEvent) {
		if ev := e.GetError(); ev != nil &&
			ev.GetErrorType() == servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_VOLUME_MISMATCH {
			msgs = append(msgs, ev.GetMessage())
		}
	})
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	require.Contains(t, msgs[0], "mismatch")
	require.Contains(t, msgs[0], "alice")
}

func TestCompareTransactionPostCommitVolumes_SpillKeepsDiagnosticsAndClearsRows(t *testing.T) {
	t.Parallel()
	replay := newTestReplayStore(t)
	count := postCommitInlineLimit/2 + 1
	postings := make([]*commonpb.Posting, count)
	for i := range postings {
		postings[i] = newPosting("world", "alice", "USD", 1)
	}
	require.NoError(t, domainreplay.ApplyPostings("ledger", postings, replay))

	world := pcvRow{account: "world", asset: "USD", input: "0", output: strconv.Itoa(count)}
	alice := pcvRow{account: "alice", asset: "USD", input: strconv.Itoa(count), output: "0"}
	tx := &commonpb.Transaction{
		Id: 1, Postings: postings,
		PostCommitVolumes: buildPCV(world, world, pcvRow{account: "unexpected", asset: "USD", input: "1", output: "0"}),
	}
	require.NotNil(t, newPostCommitVolumeIndex(replay, tx).replay, "the fixture must exercise the disk path")
	data := &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_CreatedTransaction{
		CreatedTransaction: &commonpb.CreatedTransaction{Transaction: tx},
	}}
	var messages []string
	report := func(e *servicepb.CheckStoreEvent) {
		messages = append(messages, e.GetError().GetMessage())
	}
	require.NoError(t, compareTransactionPostCommitVolumes(t.Context(), "ledger", 7, data, replay, report))
	require.Len(t, messages, 3)
	require.Contains(t, messages[0], "duplicate row")
	require.Contains(t, messages[1], "is missing for alice")
	require.Contains(t, messages[2], "is unexpected")

	tx.PostCommitVolumes = buildPCV(world, alice)
	messages = nil
	require.NoError(t, compareTransactionPostCommitVolumes(t.Context(), "ledger", 8, data, replay, report))
	require.Empty(t, messages, "a second transaction must not see the first scratch index")
	rows := replay.newPrefixIter(replayPrefixPostCommit)
	defer func() { require.NoError(t, rows.Close()) }()
	require.False(t, rows.First())
	require.NoError(t, rows.Error())
}
