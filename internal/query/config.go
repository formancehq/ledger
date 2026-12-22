package query

import (
	"errors"
	"fmt"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// ReadLastAppliedIndex returns the last applied Raft index from the given reader.
// Returns 0 if not found.
func ReadLastAppliedIndex(reader dal.PebbleGetter) (uint64, error) {
	return dal.ReadUint64(reader, []byte{dal.ZoneClusterPersistent, dal.SubGlobLastAppliedIndex}, 0)
}

// ReadLastAppliedTimestamp returns the last applied HLC timestamp (microseconds since epoch) from the given reader.
// Returns 0 if not found.
func ReadLastAppliedTimestamp(reader dal.PebbleGetter) (uint64, error) {
	return dal.ReadUint64(reader, []byte{dal.ZoneClusterRetained, dal.SubGlobLastAppliedTimestamp}, 0)
}

// ReadLastIdempotencyEvictionCutoff returns the high-water cutoff (wall-clock
// microseconds — the leader's eviction cutoff, not an HLC timestamp) of every
// applied idempotency eviction. Returns 0 (no eviction applied yet) if not found.
func ReadLastIdempotencyEvictionCutoff(reader dal.PebbleGetter) (uint64, error) {
	return dal.ReadUint64(reader, dal.DefaultBucketKey(dal.BucketZoneSettings, dal.SubBucketLastIdempotencyEvictionCutoff), 0)
}

// ReadMaintenanceMode loads the maintenance mode flag from the given reader.
// Returns false if the config key does not exist.
func ReadMaintenanceMode(reader dal.PebbleGetter) (bool, error) {
	v, err := dal.ReadBool(reader, dal.DefaultBucketKey(dal.BucketZoneSettings, dal.SubBucketMaintenanceMode))
	if err != nil {
		return false, fmt.Errorf("loading maintenance mode: %w", err)
	}

	return v, nil
}

// ReadDrainState loads the first committed shutdown barrier, if present.
func ReadDrainState(reader dal.PebbleGetter) (*raftcmdpb.DrainState, error) {
	state, err := dal.ReadProto[*raftcmdpb.DrainState](reader, []byte{dal.ZoneClusterTransient, dal.SubTransientDrainState})
	if err != nil {
		return nil, fmt.Errorf("loading drain state: %w", err)
	}
	if state != nil && (state.GetEpoch() == "" || state.GetIndex() == 0 || len(state.GetMembers()) == 0 ||
		state.GetReleasedIndex() != 0 && state.GetReleasedIndex() <= state.GetIndex()) {
		return nil, errors.New("invalid persisted drain state")
	}

	return state, nil
}

// ReadClusterState loads the persisted cluster state from the given reader.
// Returns nil if the key does not exist (first boot).
func ReadClusterState(reader dal.PebbleGetter) (*commonpb.PersistedClusterState, error) {
	state, err := dal.ReadProto[*commonpb.PersistedClusterState](reader, []byte{dal.ZoneClusterRetained, dal.SubGlobClusterConfig})
	if err != nil {
		return nil, fmt.Errorf("loading cluster state: %w", err)
	}

	return state, nil
}

// ReadAuditKey returns the replicated audit secret. Absence is valid only
// before the first audit entry; malformed rows always fail closed.
func ReadAuditKey(reader dal.PebbleGetter) ([]byte, error) {
	key, err := dal.GetValue(reader, dal.DefaultBucketKey(dal.BucketZoneSettings, dal.SubBucketAuditKey))
	if err != nil {
		return nil, fmt.Errorf("loading audit key: %w", err)
	}
	if key != nil && len(key) != 32 {
		return nil, fmt.Errorf("invalid audit key length %d", len(key))
	}

	return key, nil
}

// ReadClusterPolicy reads only revisioned configuration.
func ReadClusterPolicy(reader dal.PebbleGetter) (*commonpb.ClusterPolicy, error) {
	policy, err := dal.ReadProto[*commonpb.ClusterPolicy](reader, []byte{dal.ZoneClusterRetained, dal.SubGlobClusterPolicy})
	if err != nil {
		return nil, fmt.Errorf("loading cluster policy: %w", err)
	}

	return policy, nil
}

// ReadCapabilityState reads the independently committed activation state.
func ReadCapabilityState(reader dal.PebbleGetter) (*commonpb.CapabilityState, error) {
	capabilityState, err := dal.ReadProto[*commonpb.CapabilityState](reader, []byte{dal.ZoneClusterRetained, dal.SubGlobCapabilityState})
	if err != nil {
		return nil, fmt.Errorf("loading capability state: %w", err)
	}
	if capabilityState != nil {
		seen := make(map[uint32]bool)
		for _, activation := range capabilityState.GetActivations() {
			if activation == nil || activation.GetId() == 0 || seen[activation.GetId()] {
				return nil, errors.New("invalid persisted capability identity")
			}
			seen[activation.GetId()] = true
		}

		return capabilityState, nil
	}
	config, err := ReadPersistedConfig(reader)
	if err != nil {
		return nil, err
	}
	if config.GetStorageSchemaVersion() >= dal.CurrentStorageSchemaVersion {
		return nil, errors.New("incomplete control state: missing capability state")
	}

	return nil, nil
}

// ReadPersistedConfig loads the persisted node/cluster configuration block
// from the given reader. Returns nil if the key does not exist (first boot).
//
// Lives in this leaf package — rather than internal/bootstrap — so that
// adapter and CLI code can read ClusterID from an opened store without
// pulling in the composition root (which would create an import cycle).
func ReadPersistedConfig(reader dal.PebbleGetter) (*commonpb.PersistedConfig, error) {
	cfg, err := dal.ReadProto[*commonpb.PersistedConfig](reader, []byte{dal.ZoneClusterPersistent, dal.SubGlobPersistedConfig})
	if err != nil {
		return nil, fmt.Errorf("loading persisted config: %w", err)
	}

	return cfg, nil
}
