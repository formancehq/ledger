package main

import (
	"context"
	"fmt"

	"github.com/antithesishq/antithesis-sdk-go/assert"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/pkg/actions"

	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal"
	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/generation"
)

type filterChange struct {
	before, after *commonpb.QueryFilter
}

// Only addresses ending in ':' round-trip as prefixes in prepared query JSON.
func filterChanges() []filterChange {
	return []filterChange{
		{actions.AddressPrefixFilter("users:"), actions.AddressExactFilter("world")},
		{actions.AddressExactFilter("world"), actions.AddressPrefixFilter("users:")},
		{actions.AddressExactFilter("users:0"), actions.AddressExactFilter("users:1")},
		{actions.AddressPrefixFilter("users:"), actions.AddressPrefixFilter("world:")},
	}
}

func main() {
	internal.RunGeneratedDriver("parallel_driver_update_query", func(ctx context.Context, client servicepb.BucketServiceClient, ledger string, src *generation.Source) {
		name := fmt.Sprintf("upd-q-%d", internal.Rand().Uint64())
		runUpdate(ctx, client, ledger, name, generation.Choice(src, filterChanges()))
	})
}

func runUpdate(ctx context.Context, client servicepb.BucketServiceClient, ledger, name string, change filterChange) {
	const target = commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS
	details := internal.Details{"ledger": ledger, "queryName": name, "before": change.before, "after": change.after}

	err := actions.CreatePreparedQuery(ctx, client, name, ledger, target, change.before)
	if err != nil {
		// A name collision does not give us ownership of the existing query.
		if !internal.IsTolerated(err) && !internal.IsAlreadyExists(err) {
			assert.Unreachable("prepared query creation for update returned unexpected error",
				details.With(internal.Details{"error": err.Error()}))
		}

		return
	}
	defer func() {
		err := actions.DeletePreparedQuery(ctx, client, ledger, name)
		internal.LogCleanupError(fmt.Sprintf("delete prepared query %q", name), err)
	}()

	err = actions.UpdatePreparedQuery(ctx, client, ledger, name, target, change.after)
	if err != nil && internal.IsTolerated(err) {
		return
	}
	assert.Sometimes(err == nil, "should be able to update prepared query", details)
	if err != nil {
		assert.Unreachable("prepared query update returned unexpected error",
			details.With(internal.Details{"error": err.Error()}))

		return
	}

	resp, err := actions.ExecutePreparedQuery(ctx, client, ledger, name, commonpb.QueryMode_QUERY_MODE_LIST, 100)
	if err != nil {
		if !internal.IsTolerated(err) {
			assert.Unreachable("updated query execution returned unexpected error",
				details.With(internal.Details{"error": err.Error()}))
		}

		return
	}
	assert.AlwaysOrUnreachable(resp.GetCursor() != nil, "updated query should return a response", details)
}
