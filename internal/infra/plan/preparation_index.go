package plan

import (
	"fmt"
	"slices"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// preparationPositions shares the typed index used for access declarations.
// An ambiguous staging fingerprint must never select the wrong plan entry.
func preparationPositions(needs *Coverage, index map[planLookupKey]uint32) (map[uint64]uint32, error) {
	positions := make(map[uint64]uint32, len(index))
	for code, entries := range needs.Attributes {
		for id, entry := range entries {
			position, ok := index[planLookupKey{id: id, attrCode: code}]
			if !ok {
				return nil, fmt.Errorf("preparation index omits attribute code %d", code)
			}
			key := domain.PreparationKeyFingerprint(code, entry.Canonical)
			if previous, found := positions[key]; found && previous != position {
				return nil, fmt.Errorf("preparation index has ambiguous attribute code %d", code)
			}
			positions[key] = position
		}
	}

	return positions, nil
}

// bindPreparationIndexes replaces staged key fingerprints with plan indexes.
// Each indexed read grants access on its own, so only the unobserved subset
// of the original declaration needs to be encoded in the additional mask.
func bindPreparationIndexes(journal *raftcmdpb.PreparationReadJournal, original [][]byte, bits []byte, positions map[uint64]uint32) error {
	reads := slices.Clone(original)
	for i, entry := range reads {
		key, observation := domain.PreparationReadIndexCandidate(entry)
		call, callKey, access := domain.PreparationCallCandidate(entry)
		if access {
			key = callKey
		}
		if !observation && !access {
			continue
		}
		position, exists := positions[key]
		if !exists || int(position/8) >= len(bits) || bits[position/8]&(1<<(position%8)) == 0 {
			return fmt.Errorf("preparation read %d is missing coverage", i)
		}
		if access {
			reads[i] = raftcmdpb.IndexAttributeCall(call, position)
		} else {
			reads[i] = domain.IndexPreparationRead(entry, position)
		}
	}
	for i, entry := range reads {
		if _, candidate := domain.PreparationReadIndexCandidate(original[i]); candidate {
			position, _ := raftcmdpb.PreparationReadIndex(entry)
			bits[position/8] &^= 1 << (position % 8)
		}
		if _, _, candidate := domain.PreparationCallCandidate(original[i]); candidate {
			_, position, _ := raftcmdpb.DecodeAttributeCall(entry)
			bits[position/8] &^= 1 << (position % 8)
		}
	}
	journal.Reads = reads

	return nil
}
