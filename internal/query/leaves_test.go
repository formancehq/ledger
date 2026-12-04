package query

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

// Profile labels and kinds are user-visible in query profiles: every
// descending entry is its ascending twin with "Reverse" after any "Pebble"
// qualifier.
func TestProfileLabels(t *testing.T) {
	t.Parallel()

	require.Same(t, &ascLabels, labelsFor[readstore.Asc]())
	require.Same(t, &descLabels, labelsFor[readstore.Desc]())

	asc := reflect.ValueOf(ascLabels)
	desc := reflect.ValueOf(descLabels)

	for i := range asc.NumField() {
		name := asc.Type().Field(i).Name
		a, d := asc.Field(i).String(), desc.Field(i).String()

		require.NotEmpty(t, a, name)

		want := "Reverse" + a
		if rest, ok := strings.CutPrefix(a, "Pebble"); ok {
			want = "PebbleReverse" + rest
		}

		require.Equal(t, want, d, name)
	}

	require.Equal(t, "PebbleReverseAccountIterator(%s)", descLabels.accountUniverse)
	require.Equal(t, "ReverseEventResolveIterator(midx:%s:%s:%s=string)", descLabels.metaString)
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
