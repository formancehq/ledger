package admission

import (
	"github.com/holiman/uint256"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// postingPreparation stages one order's volume mutations against the
// admission snapshot and the counter changes of its predecessors.
type postingPreparation struct {
	view      *preparationView
	preceding map[domain.VolumeKey]*domain.VolumeDelta
	base      map[domain.VolumeKey]*raftcmdpb.VolumePair
	writes    map[domain.VolumeKey]*raftcmdpb.VolumePair
}

func (s *postingPreparation) Volumes() processing.Accessor[domain.VolumeKey, *raftcmdpb.VolumePair, raftcmdpb.VolumePairReader] {
	return s
}

func (s *postingPreparation) Get(key domain.VolumeKey) (raftcmdpb.VolumePairReader, error) {
	if value := s.writes[key]; value != nil {
		return value.AsReader(), nil
	}
	if value := s.base[key]; value != nil {
		return value.AsReader(), nil
	}

	snapshot, err := s.view.snapshot()
	if err != nil {
		return nil, err
	}
	volume, err := s.view.admission.attrs.Volume.Get(snapshot, key.Bytes())
	if err != nil {
		return nil, err
	}
	if volume == nil {
		volume = &raftcmdpb.VolumePair{Input: new(commonpb.Uint256), Output: new(commonpb.Uint256)}
	}

	if delta := s.preceding[key]; delta != nil && volume.GetInput() != nil && volume.GetOutput() != nil {
		input := volume.GetInput().ToBigInt()
		input.Add(input, &delta.Input)
		output := volume.GetOutput().ToBigInt()
		output.Add(output, &delta.Output)
		encodedInput, inputOverflow := uint256.FromBig(input)
		encodedOutput, outputOverflow := uint256.FromBig(output)
		if inputOverflow || outputOverflow {
			// A preceding order already overflowed in this snapshot.
			// Report no usable volume so this order projects no effects.
			return (&raftcmdpb.VolumePair{}).AsReader(), nil
		}
		volume.GetInput().SetFromUint256(encodedInput)
		volume.GetOutput().SetFromUint256(encodedOutput)
	}

	if s.base == nil {
		s.base = make(map[domain.VolumeKey]*raftcmdpb.VolumePair)
	}
	s.base[key] = volume

	return volume.AsReader(), nil
}

func (s *postingPreparation) Put(key domain.VolumeKey, value *raftcmdpb.VolumePair) {
	if s.writes == nil {
		s.writes = make(map[domain.VolumeKey]*raftcmdpb.VolumePair)
	}
	s.writes[key] = value
}

func (s *postingPreparation) Delete(domain.VolumeKey) error {
	return &domain.ErrInvalidExecutionPlan{Reason_: "posting execution cannot delete volumes"}
}

func (s *postingPreparation) deltas() map[domain.VolumeKey]*domain.VolumeDelta {
	result := make(map[domain.VolumeKey]*domain.VolumeDelta, len(s.writes))
	for key, value := range s.writes {
		base := s.base[key]
		delta := new(domain.VolumeDelta)
		delta.Input.Sub(value.GetInput().ToBigInt(), base.GetInput().ToBigInt())
		delta.Output.Sub(value.GetOutput().ToBigInt(), base.GetOutput().ToBigInt())
		result[key] = delta
	}

	return result
}

func (v *preparationView) preparePostingVolumes(order *raftcmdpb.Order, journal *domain.PreparationReadJournal, effects *batchEffects, ledger string, postings []*commonpb.Posting, force, indexReads bool) (bool, error) {
	volumes := postingPreparation{view: v, preceding: effects.volumeDeltas}
	var calls *domain.PreparationReadJournal
	if indexReads {
		calls = journal
	}

	failure := processing.ApplyPostings(&volumes, ledger, postings, force, nil, calls)
	if failure == nil {
		failure = processing.VisitPostingVolumes(&volumes, ledger, postings, calls, nil)
	}
	if failure != nil {
		if limit, exceeded := failure.(*domain.ErrExecutionPlanTooLarge); exceeded {
			recordPreparationReads(order, journal.Reads(), raftcmdpb.PreparationReadJournal_READ_LIMIT_EXCEEDED)
			order.GetTechnical().GetPreparationReadJournal().LimitExceeded = limit.ToProto()

			return false, nil
		}
		// The shared kernel wraps store I/O so the FSM can distinguish it
		// from an auditable business error.
		if readFailure, storage := failure.(*domain.ErrStorageOperation); storage { //nolint:forbidigo // Consume a storage fault without constructing one.
			return false, preparationReadFailure(readFailure)
		}

		// Only the observed prefix is known if the snapshot hit a business error.
		outcome := raftcmdpb.PreparationReadJournal_READY
		if calls != nil {
			outcome = raftcmdpb.PreparationReadJournal_VERIFY_PREPARATION_FAILURE
		}
		recordPreparationReads(order, journal.Reads(), outcome)

		return false, nil
	}
	effects.addVolumeDeltas(volumes.deltas())
	recordPreparationReads(order, journal.Reads(), raftcmdpb.PreparationReadJournal_READY)

	return true, nil
}
