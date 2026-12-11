package indexes

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

func TestFilterIndexesByOwner(t *testing.T) {
	t.Parallel()
	owned := &commonpb.Index{ControllerId: "current"}
	foreign := &commonpb.Index{ControllerId: "other"}
	ownerless := &commonpb.Index{}
	got := filterIndexesByOwner([]*commonpb.Index{owned, foreign, ownerless}, "current")
	require.Equal(t, []*commonpb.Index{owned}, got)
}
