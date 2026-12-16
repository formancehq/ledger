package state

import (
	"fmt"

	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

type accountPreloadSeed struct {
	plan    *raftcmdpb.AttributeCoverage
	cacheID attributes.IDWithTag
	account bool
}

// prepareAccountPreload validates seed births before any cache mutation.
// Incarnation seeds precede other seeds. Canonical coverage IDs remain
// unchanged; cacheID selects the cache slot for an account attribute.
func (fsm *Machine) prepareAccountPreload(plans []*raftcmdpb.AttributeCoverage) ([]accountPreloadSeed, error) {
	nextSequence := fsm.State.NextSequenceID
	seeds := make([]accountPreloadSeed, 0, len(plans))
	for _, plan := range plans {
		if plan.GetAttrCode() != uint32(dal.SubAttrAccountIncarnation) || plan.GetValue() == nil {
			continue
		}
		var row commonpb.AccountIncarnation
		if err := row.UnmarshalVT(plan.GetValue().GetRawValue()); err != nil {
			return nil, fmt.Errorf("account preload: decoding incarnation seed: %w", err)
		}
		if birth := row.GetBirthSequence(); birth >= nextSequence {
			return nil, fmt.Errorf("account preload: incarnation birth %d has not been issued (next log sequence %d)", birth, nextSequence)
		}
		seeds = append(seeds, accountPreloadSeed{plan: plan})
	}

	for _, plan := range plans {
		kind := plan.GetAttrCode()
		if plan.GetValue() == nil || kind == uint32(dal.SubAttrAccountIncarnation) {
			continue
		}
		if kind != uint32(dal.SubAttrVolume) && kind != uint32(dal.SubAttrMetadata) {
			seeds = append(seeds, accountPreloadSeed{plan: plan})

			continue
		}
		birth := plan.GetValue().GetBirthSequence()
		if birth >= nextSequence {
			return nil, fmt.Errorf("account preload: attribute birth %d has not been issued (next log sequence %d)", birth, nextSequence)
		}
		// Old seeds can populate their original slots. Reads use the current
		// incarnation, and the log sequence prevents a closed birth being reused.
		identity := attributes.IDWithTag{
			ID:  attributes.U128FromBytes(plan.GetId().GetId()),
			Tag: plan.GetId().GetTag(),
		}
		seeds = append(seeds, accountPreloadSeed{
			plan: plan, account: true, cacheID: attributes.MakeIncarnationCacheKey(identity, birth),
		})
	}

	return seeds, nil
}
