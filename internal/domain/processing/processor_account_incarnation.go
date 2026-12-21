package processing

import (
	"errors"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// accountOrderFinalizer publishes the lifecycle effects to the proposal
// overlay after a successful order has been assigned its log sequence.
type accountOrderFinalizer interface {
	FinalizeAccountOrder(Scope, int, *commonpb.Log) domain.Describable
}

// AccountIncarnationAtWrite applies the account type and dates observed by an
// account write. A steady transient account only needs an owner for metadata.
func AccountIncarnationAtWrite(
	current *commonpb.AccountIncarnation,
	persistence commonpb.AccountTypePersistence,
	hasMetadata bool,
	date, firstUsage *commonpb.Timestamp,
	sequence uint64,
) (*commonpb.AccountIncarnation, error) {
	transient := persistence == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT
	if current == nil {
		if transient && !hasMetadata {
			return nil, nil
		}
		if sequence == 0 {
			return nil, errors.New("invariant: account mutation has no log sequence")
		}
		opened := &commonpb.AccountIncarnation{Persistence: persistence, BirthSequence: sequence}
		if !transient {
			opened.InsertedAt = date.CloneVT()
			opened.UpdatedAt = date.CloneVT()
			opened.FirstUsage = firstUsage.CloneVT()
		}

		return opened, nil
	}

	hasDates := current.GetInsertedAt() != nil || !transient
	lowersFirstUsage := hasDates && (current.GetFirstUsage() == nil || firstUsage.GetData() < current.GetFirstUsage().GetData())
	updatesDate := hasDates && (current.GetInsertedAt() == nil || current.GetUpdatedAt().GetData() != date.GetData())
	if current.GetPersistence() == persistence && !updatesDate && !lowersFirstUsage {
		return current, nil
	}

	updated := current.CloneVT()
	updated.Persistence = persistence
	if hasDates {
		if updated.GetInsertedAt() == nil {
			updated.InsertedAt = date.CloneVT()
		}
		updated.UpdatedAt = date.CloneVT()
	}
	if lowersFirstUsage {
		updated.FirstUsage = firstUsage.CloneVT()
	}

	return updated, nil
}

// AccountIncarnationAfterVolumes applies changes to the persisted and live
// volume counts. A nil result means the ephemeral incarnation closed.
func AccountIncarnationAfterVolumes(current *commonpb.AccountIncarnation, rowDelta, liveDelta int64) (*commonpb.AccountIncarnation, error) {
	count, live := current.GetVolumeCount(), current.GetLiveVolumeCount()
	if rowDelta < 0 && uint64(-rowDelta) > count {
		return nil, errors.New("account incarnation volume count underflow")
	}
	if liveDelta < 0 && uint64(-liveDelta) > live {
		return nil, errors.New("account incarnation live volume count underflow")
	}
	if rowDelta < 0 {
		count -= uint64(-rowDelta)
	} else {
		count += uint64(rowDelta)
	}
	if liveDelta < 0 {
		live -= uint64(-liveDelta)
	} else {
		live += uint64(liveDelta)
	}

	if current.GetPersistence() == commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL && live == 0 {
		return nil, nil
	}
	if rowDelta == 0 && liveDelta == 0 {
		return current, nil
	}

	updated := current.CloneVT()
	updated.VolumeCount = count
	updated.LiveVolumeCount = live

	return updated, nil
}
