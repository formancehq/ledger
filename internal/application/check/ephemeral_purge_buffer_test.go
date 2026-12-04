package check

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	domainreplay "github.com/formancehq/ledger/v3/internal/domain/replay"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

func TestEphemeralPurgeSpillPreservesBoundaryAndFirstTouchOrder(t *testing.T) {
	t.Parallel()

	replay := newTestReplayStore(t)
	buffer := newEphemeralPurgeBuffer(t.Context(), replay)
	add := func(ledger string, postings ...*commonpb.Posting) {
		t.Helper()

		require.NoError(t, domainreplay.ApplyPostings(ledger, postings, replay))
		require.NoError(t, buffer.add(ledger, postings))
	}

	add("z", newPosting("world", "tmp:z", "USD", 10))
	add("a", newPosting("world", "tmp:a", "EUR", 5))
	require.NotNil(t, buffer.inline)

	drain := make([]*commonpb.Posting, maxInlinePurgePostings)
	for i := range drain {
		drain[i] = newPosting("tmp:z", "world", "USD", 0)
	}
	drain[0] = newPosting("tmp:z", "world", "USD", 10)
	add("z", drain...)
	require.Nil(t, buffer.inline, "this fixture must cross the spill threshold")
	add("a", newPosting("tmp:a", "world", "EUR", 5))

	for _, cell := range []domain.VolumeKey{
		domain.NewVolumeKey("z", "tmp:z", "USD", ""),
		domain.NewVolumeKey("a", "tmp:a", "EUR", ""),
	} {
		got, err := replay.GetVolume(cell.Bytes())
		require.NoError(t, err)
		require.NotNil(t, got, "a spill must not purge until the proposal boundary")
	}

	ephemeral := (&commonpb.AccountType{Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL}).AsReader()
	var got []string
	require.NoError(t, buffer.flush(func(_, _ string) (commonpb.AccountTypeReader, error) {
		return ephemeral, nil
	}, func(ledger, account, asset, _ string) error {
		got = append(got, ledger+"/"+account+"/"+asset)

		return nil
	}))
	require.Equal(t, []string{"z/tmp:z/USD", "a/tmp:a/EUR"}, got, "one finding candidate per actual purge, in first-touch order")
	require.NotNil(t, buffer.inline)
	iter := replay.newPrefixIter(replayPrefixPendingPurge)
	defer func() { require.NoError(t, iter.Close()) }()
	require.False(t, iter.First(), "no candidates or ordinals survive the boundary")
	require.NoError(t, iter.Error())
}
