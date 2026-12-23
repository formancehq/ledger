package domain

import (
	"slices"
	"strconv"
)

// SystemPreparationKey addresses a logical read of replicated state that is
// already resident in the FSM. Its journal namespace has no preload resolver.
type SystemPreparationKey string

const systemPreparationCode byte = 0

func (k SystemPreparationKey) AppendBytes(dst []byte) []byte {
	return append(dst, string(k)...)
}

const CheckpointCapacityRead SystemPreparationKey = "checkpoint/capacity"

func CheckpointPresenceRead(id uint64) SystemPreparationKey {
	return SystemPreparationKey("checkpoint/id/" + strconv.FormatUint(id, 10))
}

func SigningKeyPresenceRead(id string) SystemPreparationKey {
	return SystemPreparationKey("signing/presence/" + id)
}

func SigningKeyCascadeRead(id string) SystemPreparationKey {
	return SystemPreparationKey("signing/cascade/" + id)
}

func ObserveSystemRead(journal *PreparationReadJournal, key SystemPreparationKey, value string, present bool) Describable {
	observation, failure := journal.Begin(systemPreparationCode, key)
	if failure != nil {
		return failure
	}

	return observation.Observe(value, present)
}

func ObserveCheckpointCapacity(journal *PreparationReadJournal, limit, count uint64) Describable {
	return ObserveSystemRead(journal, CheckpointCapacityRead, strconv.FormatUint(limit, 10)+"/"+strconv.FormatUint(count, 10), true)
}

// ObserveSigningKeyCascade binds the set of affected IDs. The FSM traversal
// order still determines the order of the revocation log.
func ObserveSigningKeyCascade(journal *PreparationReadJournal, keyID string, descendants []string) Describable {
	if journal == nil {
		return nil
	}

	ids := slices.Clone(descendants)
	slices.Sort(ids)
	hash := NewObservationHasher()
	hash.WriteCount(len(ids))
	for _, id := range ids {
		hash.WriteStringField(id)
	}

	return ObserveSystemRead(journal, SigningKeyCascadeRead(keyID), string(hash.Sum()), true)
}
