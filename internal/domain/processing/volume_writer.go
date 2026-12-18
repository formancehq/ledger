package processing

import (
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// VolumeWriter records covered before/after state while staging a volume write.
// Implementations must leave account closure to successful order finalization.
// The separate operation can return read/coverage errors; generic Put cannot.
type VolumeWriter interface {
	PutVolume(domain.VolumeKey, *raftcmdpb.VolumePair) error
}

func putVolume(a Accessor[domain.VolumeKey, *raftcmdpb.VolumePair, raftcmdpb.VolumePairReader], key domain.VolumeKey, value *raftcmdpb.VolumePair) error {
	if writer, ok := a.(VolumeWriter); ok {
		return writer.PutVolume(key, value)
	}
	a.Put(key, value)

	return nil
}

// stagedVolumeAccessor delays covered transition capture until Commit. Dropping
// a skipped order therefore discards its volume effects and lifecycle effects.
type stagedVolumeAccessor struct {
	*stagedAccessor[domain.VolumeKey, *raftcmdpb.VolumePair, raftcmdpb.VolumePairReader]
}

func (a *stagedVolumeAccessor) PutVolume(key domain.VolumeKey, value *raftcmdpb.VolumePair) error {
	a.Put(key, value)

	return nil
}

func (a *stagedVolumeAccessor) flush() error {
	for key, value := range a.staged {
		if err := putVolume(a.parent, key, value); err != nil {
			return err
		}
	}
	for key := range a.deletes {
		if err := a.parent.Delete(key); err != nil {
			return err
		}
	}

	return nil
}
