package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/logrecord"
)

// CurrentStorageSchemaVersion is the storage schema version that this binary
// expects. Schema 4 fragments signing history and ledger policies. Schema 3
// atomically splits schema 2's policy into configuration and capability state.
// The old ZoneGlobal boot anchor is rejected before the current layout is read.
const CurrentStorageSchemaVersion = logrecord.SigningFragmentsStorageSchema

// SchemaVersionError is returned when the persisted storage schema version is
// incompatible with the running binary. This is NOT bypassable with
// --unsafe-skip-config-validation because data corruption is certain.
type SchemaVersionError struct {
	Persisted uint32
	Current   uint32
	Downgrade bool // true when persisted > current
}

func (e *SchemaVersionError) Error() string {
	if e.Downgrade {
		return fmt.Sprintf(
			"cannot open storage at schema version %d: this binary supports up to version %d (downgrade not supported)",
			e.Persisted, e.Current,
		)
	}

	return fmt.Sprintf(
		"storage schema version %d is too old: this binary requires version %d (run a supported migration or use the matching binary version)",
		e.Persisted, e.Current,
	)
}

// ValidateOrPersistConfig checks that critical configuration parameters have not
// changed since the last boot. On first boot (no persisted config), it persists
// the current values. On subsequent boots, it compares node-id, cluster-id, and
// storage schema version and returns an error on mismatch unless force is true.
//
// Schema version mismatches and committed metadata policy validation are never
// bypassed by force.
func ValidateOrPersistConfig(ctx context.Context, store *dal.Store, cfg Config, logger logging.Logger, force bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	persisted, err := LoadPersistedConfig(store)
	if err != nil {
		return fmt.Errorf("loading persisted config: %w", err)
	}

	current := &commonpb.PersistedConfig{
		NodeId:               cfg.RaftConfig.NodeID,
		ClusterId:            cfg.ClusterID,
		StorageSchemaVersion: CurrentStorageSchemaVersion,
	}

	if persisted != nil {
		if err := validateStorageSchema(store, persisted, logger); err != nil {
			return err
		}
	}

	// Validate the committed policy before a forced identity overwrite so a
	// rejected boot leaves the persisted identity unchanged.
	if err := validateCommittedMetadataLimits(store, cfg); err != nil {
		return err
	}

	if persisted == nil {
		return initializeStorageLayout(ctx, store, current, logger)
	}

	var mismatches []*ConfigMismatchError

	if persisted.GetNodeId() != current.GetNodeId() {
		mismatches = append(mismatches, &ConfigMismatchError{
			Field:     "node-id",
			Persisted: strconv.FormatUint(persisted.GetNodeId(), 10),
			Current:   strconv.FormatUint(current.GetNodeId(), 10),
		})
	}

	if persisted.GetClusterId() != current.GetClusterId() {
		mismatches = append(mismatches, &ConfigMismatchError{
			Field:     "cluster-id",
			Persisted: persisted.GetClusterId(),
			Current:   current.GetClusterId(),
		})
	}

	if len(mismatches) > 0 && !force {
		return mismatches[0]
	}

	if persisted.GetStorageSchemaVersion() == 2 {
		layout, err := dal.ReadStorageLayout(store)
		if err != nil {
			return err
		}
		if layout != dal.LegacyStorageLayout {
			return errors.New("schema 2 storage cannot carry a published fragmented layout")
		}
		persisted.StorageSchemaVersion = fragmentedStorageMigrationSource
		if err := migrateControlState(store, persisted); err != nil {
			return err
		}
	}
	if err := runFragmentedStorageMigration(ctx, store, logger); err != nil {
		return err
	}
	if len(mismatches) == 0 {
		return nil
	}
	for _, m := range mismatches {
		logger.WithFields(map[string]any{
			"field": m.Field, "persisted": m.Persisted, "current": m.Current,
		}).Infof("WARNING: configuration mismatch overridden by --unsafe-skip-config-validation")
	}

	return persistConfig(store, current)
}

func validateStorageSchema(store *dal.Store, persisted *commonpb.PersistedConfig, logger logging.Logger) error {
	version := persisted.GetStorageSchemaVersion()
	if version == 0 {
		persisted.StorageSchemaVersion = 1
		version = 1
		logger.Infof("Backfilling storage-schema-version=1 into persisted config")
		if err := persistConfig(store, persisted); err != nil {
			return fmt.Errorf("backfilling persisted config: %w", err)
		}
	}
	if version < 2 || version > CurrentStorageSchemaVersion {
		return &SchemaVersionError{Persisted: version, Current: CurrentStorageSchemaVersion, Downgrade: version > CurrentStorageSchemaVersion}
	}

	return nil
}

func initializeStorageLayout(ctx context.Context, store *dal.Store, cfg *commonpb.PersistedConfig, logger logging.Logger) error {
	layout, err := dal.ReadStorageLayout(store)
	if err != nil {
		return err
	}
	if layout == dal.FragmentedStorageLayout {
		// A portable checkpoint has no source identity but must have the
		// completed payload and both control rows already.
		controls, err := dal.GetValue(store, []byte{dal.ZoneGlobal, dal.SubGlobCapabilityState})
		if err != nil {
			return err
		}
		if controls == nil {
			return errors.New("incomplete control state in fragmented checkpoint")
		}

		return persistConfig(store, cfg)
	}
	// No identity and a legacy layout may mean an empty store or a restored
	// older checkpoint. Make the same durable migration resumable in both cases.
	cfg.StorageSchemaVersion = fragmentedStorageMigrationSource
	if err := migrateControlState(store, cfg); err != nil {
		return err
	}

	return runFragmentedStorageMigration(ctx, store, logger)
}

func migrateControlState(store *dal.Store, config *commonpb.PersistedConfig) error {
	policy, err := query.ReadClusterPolicy(store)
	if err != nil {
		return err
	}
	if policy == nil {
		policy = &commonpb.ClusterPolicy{}
	}
	if err := capabilities.ValidateSupportedActive(policy, capabilities.SupportedIDs()); err != nil {
		return err
	}
	batch := store.OpenWriteSession()
	defer func() { _ = batch.Cancel() }()
	if err := state.SaveClusterPolicy(batch, policy); err != nil {
		return err
	}
	if err := SavePersistedConfig(batch, config); err != nil {
		return err
	}

	if err := batch.Commit(); err != nil {
		return err
	}
	if err := store.SyncWAL(); err != nil {
		return fmt.Errorf("synchronizing control-state migration: %w", err)
	}

	return nil
}

// validateCommittedMetadataLimits refuses to boot against a committed cluster
// policy that carries no metadata size ceilings when this node cannot replace
// it.
//
// The reconciler proposes a policy only when the desired revision is strictly
// higher than the applied one, so a node whose binary knows about the ceilings
// but whose --cluster-policy-revision is not ahead would run indefinitely
// against a policy without them. Admission and FSM apply both reject business
// writes in that state, so the deployment is broken either way: failing at boot
// names the remedy instead of surfacing a per-request error, and the protection
// is never silently degraded into "unlimited metadata".
//
// Not bypassable by --unsafe-skip-config-validation: that flag overrides
// node/cluster identity mismatches, not a policy this binary must enforce.
func validateCommittedMetadataLimits(store *dal.Store, cfg Config) error {
	applied, err := query.ReadClusterPolicy(store)
	if err != nil {
		return fmt.Errorf("reading committed cluster policy: %w", err)
	}

	// No policy committed yet: the leader's reconciler commits the first one,
	// and admission holds business writes until it does.
	if applied.GetRevision() == 0 {
		return nil
	}

	if domain.MetadataLimitsFromPolicy(applied).Configured() {
		return nil
	}

	if cfg.ClusterPolicyRevision > applied.GetRevision() {
		// The reconciler supersedes it on this leader term.
		return nil
	}

	return fmt.Errorf(
		"the committed cluster policy (revision %d) carries no metadata size limits and "+
			"--cluster-policy-revision=%d cannot supersede it: raise --cluster-policy-revision above %d "+
			"so the metadata limits are committed",
		applied.GetRevision(), cfg.ClusterPolicyRevision, applied.GetRevision(),
	)
}

// validateHealthThresholds enforces 0 < resume < block <= 1 (both strictly
// positive) so disk-usage hysteresis has a real gap between the block
// (high-water) and resume (low-water) marks. A resume mark of 0 is rejected:
// usage fractions are always >= 0, so a blocked gate would never observe every
// volume strictly below 0 and could never clear (see Thresholds.allBelowResume).
// NaN is rejected explicitly: every ordered comparison with NaN is false, so an
// unchecked NaN would slip past the range guards below and silently disable the
// gate (block=NaN: usage >= block is never true; resume=NaN: allBelowResume is
// always true so a block clears regardless of real usage).
func validateHealthThresholds(block, resume float64) error {
	if math.IsNaN(block) || math.IsNaN(resume) {
		return fmt.Errorf("health thresholds must be finite numbers, got block=%v resume=%v", block, resume)
	}
	if block <= 0 || block > 1 {
		return fmt.Errorf("health threshold %.3f out of range (0,1]", block)
	}
	if resume <= 0 || resume >= block {
		return fmt.Errorf("health resume threshold %.3f must satisfy 0 < resume < block (%.3f)", resume, block)
	}

	return nil
}

// persistConfig writes the given configuration to Pebble.
func persistConfig(store *dal.Store, cfg *commonpb.PersistedConfig) (retErr error) {
	batch := store.OpenWriteSession()
	defer func() { retErr = errors.Join(retErr, batch.Cancel()) }()

	err := SavePersistedConfig(batch, cfg)
	if err != nil {
		return fmt.Errorf("saving persisted config: %w", err)
	}

	err = batch.Commit()
	if err != nil {
		return fmt.Errorf("committing persisted config: %w", err)
	}

	return store.SyncWAL()
}
