package ctrl

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/domain/accounttype"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

func TestAccountTypeCacheConcurrentReuseAndEviction(t *testing.T) {
	t.Parallel()
	cache := newAccountTypeCache(2)
	chart := &commonpb.LedgerInfo{Name: "one", AccountTypes: map[string]*commonpb.AccountType{
		"holds": {Name: "holds", Pattern: "holds:{id}", SegmentTypes: map[string]*commonpb.SegmentType{
			"id": {Constraint: &commonpb.SegmentType_Regex{Regex: "[a-z]+"}},
		}},
	}}
	const readers = 16
	results := make([][]accounttype.CompiledType, readers)
	var wg sync.WaitGroup
	for i := range readers {
		wg.Go(func() { results[i] = cache.get(proto.Clone(chart).(*commonpb.LedgerInfo)) })
	}
	wg.Wait()
	for _, result := range results {
		require.Len(t, result, 1)
		require.Same(t, &results[0][0], &result[0], "concurrent snapshots with the same chart must share compilation")
		require.NotNil(t, accounttype.FindMatchingType("holds:abc", result))
		require.Nil(t, accounttype.FindMatchingType("holds:123", result))
	}
	two := proto.Clone(chart).(*commonpb.LedgerInfo)
	two.Name = "two"
	cache.get(two)
	cache.get(proto.Clone(chart).(*commonpb.LedgerInfo)) // keep one most recent
	three := proto.Clone(chart).(*commonpb.LedgerInfo)
	three.Name = "three"
	cache.get(three)
	require.Len(t, cache.entries, 2)
	require.NotContains(t, cache.entries, "two")
	require.Same(t, &results[0][0], &cache.get(proto.Clone(chart).(*commonpb.LedgerInfo))[0])
	// A persistence-only change also replaces the cached chart.
	changed := proto.Clone(chart).(*commonpb.LedgerInfo)
	changed.AccountTypes["holds"].Persistence = commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL
	result := cache.get(changed)
	require.NotSame(t, &results[0][0], &result[0])
	require.Equal(t, commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL, accounttype.FindMatchingType("holds:abc", result).GetPersistence())
}
