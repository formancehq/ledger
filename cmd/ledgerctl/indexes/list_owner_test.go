package indexes

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

func TestPartitionIndexesByOwner(t *testing.T) {
	t.Parallel()
	owned := &commonpb.Index{ControllerId: "current"}
	foreign := &commonpb.Index{ControllerId: "other"}
	legacy := &commonpb.Index{}
	matching, auditCandidates := partitionIndexesByOwner([]*commonpb.Index{owned, foreign, legacy}, "current")
	require.Equal(t, []*commonpb.Index{owned}, matching)
	require.Equal(t, []*commonpb.Index{legacy}, auditCandidates)

	matching, auditCandidates = partitionIndexesByOwner([]*commonpb.Index{owned, foreign, legacy}, "")
	require.Empty(t, matching)
	require.Equal(t, []*commonpb.Index{owned, foreign, legacy}, auditCandidates)
}
