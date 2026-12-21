package processing

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

func TestAccountAttributeReadLooksUpBeforeResolvingBirth(t *testing.T) {
	t.Parallel()
	key := domain.AccountKey{LedgerName: "ledger", Account: "acct"}
	for _, test := range []struct {
		name  string
		first AccountCandidate[string]
		want  []string
	}{
		{name: "empty", want: []string{"canonical"}},
		{name: "old birth", first: AccountCandidate[string]{Found: true, Birth: new(uint64(1)), Payload: "old"}, want: []string{"canonical", "owner", "fallback"}},
		{name: "current birth", first: AccountCandidate[string]{Found: true, Birth: new(uint64(2)), Payload: "current"}, want: []string{"canonical", "owner"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			var reads []string
			read := func(_ domain.AccountKey, fallback bool) (AccountCandidate[string], error) {
				if fallback {
					reads = append(reads, "fallback")

					return AccountCandidate[string]{Found: true, Birth: new(uint64(2)), Payload: "current"}, nil
				}
				reads = append(reads, "canonical")

				return test.first, nil
			}
			owner := func(domain.AccountKey) (commonpb.AccountIncarnationReader, error) {
				reads = append(reads, "owner")

				return (&commonpb.AccountIncarnation{BirthSequence: 2}).AsReader(), nil
			}
			value, err := readAccountAttribute(key, read, owner)
			if test.first.Found {
				require.NoError(t, err)
				require.Equal(t, "current", value)
			} else {
				require.ErrorIs(t, err, domain.ErrNotFound)
			}
			require.Equal(t, test.want, reads)
		})
	}
}
