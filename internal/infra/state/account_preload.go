package state

import (
	"errors"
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

type accountPreloadObservation struct {
	present bool
	birth   uint64
}

// prepareAccountPreload validates disk-loaded account seeds before any cache
// mutation. Coverage-only declarations use the incarnation visible at apply.
// Incarnation seeds precede all other seeds. Canonical coverage IDs remain
// unchanged; cacheID selects
// only the in-memory and 0xFF slot for account attributes.
func (fsm *Machine) prepareAccountPreload(plans []*raftcmdpb.AttributeCoverage) ([]accountPreloadSeed, error) {
	observed := make(map[uint32]accountPreloadObservation)
	seeds := make([]accountPreloadSeed, 0, len(plans))
	for _, plan := range plans {
		if plan.GetAttrCode() != uint32(dal.SubAttrAccountIncarnation) || plan.GetValue() == nil {
			continue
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
		if plan.BirthSequence == nil {
			return nil, fmt.Errorf("account preload: seed for attr 0x%x has no source incarnation", kind)
		}

		entry := plan.GetIncarnationEntry()
		if entry == 0 || uint64(entry) > uint64(len(plans)) {
			return nil, fmt.Errorf("account preload: incarnation entry %d is out of range", entry)
		}
		incarnationPlan := plans[entry-1]
		if incarnationPlan.GetAttrCode() != uint32(dal.SubAttrAccountIncarnation) {
			return nil, fmt.Errorf("account preload: entry %d is not an account incarnation", entry)
		}
		owner := attributes.IDWithTag{
			ID:  attributes.U128FromBytes(incarnationPlan.GetId().GetId()),
			Tag: incarnationPlan.GetId().GetTag(),
		}
		current, ok := observed[entry]
		if !ok {
			var err error
			current, err = fsm.preloadIncarnationObservation(owner.ID, owner.Tag, incarnationPlan)
			if err != nil {
				return nil, err
			}
			observed[entry] = current
		}
		sourceBirth := plan.GetBirthSequence()
		// The disk snapshot predates apply. If the owner closed or was reborn,
		// this seed belongs to an unreachable lifetime. Post-snapshot writes
		// to the current lifetime survive in cache under the plan horizon.
		if !current.present || current.birth > sourceBirth {
			continue
		}
		if current.birth < sourceBirth {
			return nil, fmt.Errorf("account preload: source incarnation is ahead of apply for entry %d", entry)
		}
		seeds = append(seeds, accountPreloadSeed{
			plan: plan, account: true,
			cacheID: attributes.MakeIncarnationCacheKey(owner, sourceBirth, attributes.IDWithTag{
				ID: attributes.U128FromBytes(plan.GetId().GetId()), Tag: plan.GetId().GetTag(),
			}),
		})
	}

	return seeds, nil
}

func (fsm *Machine) preloadIncarnationObservation(id attributes.U128, tag uint64, plan *raftcmdpb.AttributeCoverage) (accountPreloadObservation, error) {
	if entry, ok := fsm.Registry.Cache.AccountIncarnations.Get(id); ok {
		if entry.Tag != tag {
			return accountPreloadObservation{}, errors.New("account preload: incarnation cache tag mismatch")
		}
		if entry.Deleted {
			return accountPreloadObservation{}, nil
		}
		if entry.Data == nil {
			return accountPreloadObservation{}, errors.New("account preload: nil cached incarnation")
		}

		return accountPreloadObservation{present: true, birth: entry.Data.GetBirthSequence()}, nil
	}
	if plan.GetValue() == nil {
		return accountPreloadObservation{}, nil
	}
	row := &commonpb.AccountIncarnation{}
	if err := row.UnmarshalVT(plan.GetValue().GetRawValue()); err != nil {
		return accountPreloadObservation{}, fmt.Errorf("account preload: decoding incarnation seed: %w", err)
	}

	return accountPreloadObservation{present: true, birth: row.GetBirthSequence()}, nil
}
