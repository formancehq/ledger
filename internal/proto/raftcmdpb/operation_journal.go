package raftcmdpb

import (
	"encoding/binary"
)

// EnsureJournal returns the order's operation journal, creating it for a producer.
func (x *OrderTechnical) EnsureJournal() *OperationJournal {
	if x.GetJournal() == nil {
		x.Journal = &OperationJournal{}
	}

	return x.GetJournal()
}

// GetPreparationReadJournal returns the order's optional observation trace.
func (x *OrderTechnical) GetPreparationReadJournal() *PreparationReadJournal {
	return x.GetJournal().GetPreparation()
}

// EnsureJournal returns the update's operation journal, creating it for a producer.
func (x *TechnicalUpdate) EnsureJournal() *OperationJournal {
	if x.GetJournal() == nil {
		x.Journal = &OperationJournal{}
	}

	return x.GetJournal()
}

// PreparationReadIndex decodes the index prefix of an observed cache read.
// A system observation has a separate, fixed-width identity.
func PreparationReadIndex(entry []byte) (uint32, bool) {
	const observationSize = 8
	size := len(entry) - observationSize
	if size < 1 || size > 5 {
		return 0, false
	}
	index, n := binary.Uvarint(entry[:size])
	if n != size || index > uint64(^uint32(0)) {
		return 0, false
	}

	return uint32(index), true
}

// AccessBits derives the authorization mask from both parts of the operation
// journal. Only observed attribute indexes and explicit additional accesses
// grant authority. It reuses scratch when there are indexed observations.
// An unread malformed observation grants no access. The cursor rejects it
// when reached, preserving the earlier business verdicts and skip checks.
func (j *OperationJournal) AccessBits(scratch *[]byte, planCount int) []byte {
	additional := j.GetAdditionalAccesses()
	bits := additional
	indexed := false
	for _, read := range j.GetPreparation().GetReads() {
		if len(read) == 16 {
			continue
		}
		index, ok := PreparationReadIndex(read)
		if !ok || uint64(index) >= uint64(planCount) { // #nosec G115 -- planCount is the nonnegative length of the attribute plan.
			continue
		}
		if !indexed {
			size := max(len(additional), (planCount+7)/8)
			if cap(*scratch) < size {
				*scratch = make([]byte, size)
			} else {
				*scratch = (*scratch)[:size]
				clear(*scratch)
			}
			copy(*scratch, additional)
			bits = *scratch
			indexed = true
		}
		bits[index/8] |= 1 << (index % 8)
	}

	return bits
}
