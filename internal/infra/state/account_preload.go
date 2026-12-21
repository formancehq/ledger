package state

import (
	"fmt"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// prepareAccountPreload validates seed births and orders incarnation seeds
// before their dependents. Seeds keep their canonical coverage IDs.
func (fsm *Machine) prepareAccountPreload(plans []*raftcmdpb.AttributeCoverage) ([]*raftcmdpb.AttributeCoverage, error) {
	nextSequence := fsm.State.NextSequenceID
	seeds := make([]*raftcmdpb.AttributeCoverage, 0, len(plans))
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
		seeds = append(seeds, plan)
	}

	for _, plan := range plans {
		kind := plan.GetAttrCode()
		if plan.GetValue() == nil || kind == uint32(dal.SubAttrAccountIncarnation) {
			continue
		}
		if kind != uint32(dal.SubAttrVolume) && kind != uint32(dal.SubAttrMetadata) {
			seeds = append(seeds, plan)

			continue
		}
		birth := plan.GetValue().GetBirthSequence()
		if birth >= nextSequence {
			return nil, fmt.Errorf("account preload: attribute birth %d has not been issued (next log sequence %d)", birth, nextSequence)
		}
		seeds = append(seeds, plan)
	}

	return seeds, nil
}
