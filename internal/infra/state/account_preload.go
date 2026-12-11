package state

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/formancehq/ledger/v3/internal/domain"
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
// mutation. Coverage-only declarations use the incarnation visible at apply. It returns incarnation seeds first, followed by
// all other seeds. Canonical coverage IDs remain unchanged; cacheID selects
// only the in-memory and 0xFF slot for account attributes.
func (fsm *Machine) prepareAccountPreload(plans []*raftcmdpb.AttributeCoverage) ([]accountPreloadSeed, error) {
	incarnationPlans := make(map[attributes.U128]*raftcmdpb.AttributeCoverage)
	for _, plan := range plans {
		if plan.GetAttrCode() == uint32(dal.SubAttrAccountIncarnation) {
			incarnationPlans[attributes.U128FromBytes(plan.GetId().GetId())] = plan
		}
	}

	observed := make(map[attributes.U128]accountPreloadObservation)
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
		if !plan.GetIncarnationPresent() {
			return nil, fmt.Errorf("account preload: seed for attr 0x%x has no source incarnation", kind)
		}

		canonical := plan.GetCanonicalKey()
		if len(canonical) == 0 {
			return nil, fmt.Errorf("account preload: missing canonical key for attr 0x%x", kind)
		}
		id, tag := attributes.MakeKey(canonical)
		if id != attributes.U128FromBytes(plan.GetId().GetId()) || tag != plan.GetId().GetTag() {
			return nil, fmt.Errorf("account preload: canonical ID/tag mismatch for attr 0x%x", kind)
		}
		account, err := canonicalAccountKey(kind, canonical)
		if err != nil {
			return nil, err
		}
		accountID, accountTag := attributes.MakeKey(account.Bytes())
		incarnationPlan, exists := incarnationPlans[accountID]
		if !exists || incarnationPlan.GetId().GetTag() != accountTag {
			return nil, fmt.Errorf("account preload: missing matching incarnation plan for %s/%s", account.LedgerName, account.Account)
		}
		current, ok := observed[accountID]
		if !ok {
			current, err = fsm.preloadIncarnationObservation(accountID, accountTag, incarnationPlan)
			if err != nil {
				return nil, err
			}
			observed[accountID] = current
		}
		sourceBirth := plan.GetBirthSequence()
		// The disk snapshot predates apply. If the owner closed or was reborn,
		// this seed belongs to an unreachable lifetime. Post-snapshot writes
		// to the current lifetime survive in cache under the plan horizon.
		if !current.present || current.birth > sourceBirth {
			continue
		}
		if current.birth < sourceBirth {
			return nil, fmt.Errorf("account preload: source incarnation is ahead of apply for %s/%s", account.LedgerName, account.Account)
		}
		seeds = append(seeds, accountPreloadSeed{
			plan: plan, account: true,
			cacheID: attributes.MakeIncarnationCacheKey(canonical, sourceBirth),
		})
	}

	return seeds, nil
}

func canonicalAccountKey(kind uint32, canonical []byte) (domain.AccountKey, error) {
	switch kind {
	case uint32(dal.SubAttrVolume):
		var key domain.VolumeKey
		if err := key.Unmarshal(canonical); err != nil {
			return domain.AccountKey{}, fmt.Errorf("account preload: decoding volume key: %w", err)
		}
		if !bytes.Equal(key.Bytes(), canonical) {
			return domain.AccountKey{}, errors.New("account preload: noncanonical volume key")
		}

		return key.AccountKey, nil
	case uint32(dal.SubAttrMetadata):
		var key domain.MetadataKey
		if err := key.Unmarshal(canonical); err != nil {
			return domain.AccountKey{}, fmt.Errorf("account preload: decoding metadata key: %w", err)
		}
		if !bytes.Equal(key.Bytes(), canonical) {
			return domain.AccountKey{}, errors.New("account preload: noncanonical metadata key")
		}

		return key.AccountKey, nil
	default:
		return domain.AccountKey{}, fmt.Errorf("account preload: unsupported attr 0x%x", kind)
	}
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
