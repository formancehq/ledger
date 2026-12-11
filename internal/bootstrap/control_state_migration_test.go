package bootstrap

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestControlStateSchemaTwoRejectedWithoutMutation(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	store, err := dal.NewStore(directory, logging.Testing(), noop.Meter{}, dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	cfg := validBaseConfig()
	ordinary := &fakeAdmission{}
	reconcileClusterPolicy(t.Context(), ordinary, store, cfg, func() bool { return true }, logging.Testing())
	legacy := ordinary.lastPolicy
	legacy.CapabilityActivations = []*commonpb.CapabilityActivation{{Id: 1}, {Id: 2}}
	batch := store.OpenWriteSession()
	require.NoError(t, SavePersistedConfig(batch, &commonpb.PersistedConfig{NodeId: cfg.RaftConfig.NodeID, ClusterId: cfg.ClusterID, StorageSchemaVersion: 2}))
	require.NoError(t, batch.SetProto([]byte{dal.ZoneGlobal, dal.SubGlobClusterPolicy}, legacy))
	require.NoError(t, batch.Commit())
	var schemaErr *SchemaVersionError
	require.ErrorAs(t, ValidateOrPersistConfig(store, cfg, logging.Testing(), false), &schemaErr)
	require.Equal(t, uint32(2), schemaErr.Persisted)
	require.Equal(t, CurrentStorageSchemaVersion, schemaErr.Current)
	anchor, err := LoadPersistedConfig(store)
	require.NoError(t, err)
	require.Equal(t, uint32(2), anchor.GetStorageSchemaVersion())
	require.NoError(t, store.Close())
	store, err = dal.NewStore(directory, logging.Testing(), noop.Meter{}, dal.DefaultConfig())
	require.NoError(t, err)
	require.ErrorAs(t, ValidateOrPersistConfig(store, cfg, logging.Testing(), true), &schemaErr)
	policy, err := dal.ReadProto[*commonpb.ClusterPolicy](store, []byte{dal.ZoneGlobal, dal.SubGlobClusterPolicy})
	require.NoError(t, err)
	require.True(t, legacy.EqualVT(policy), "rejected boot must not rewrite the policy")
	capabilityState, err := dal.ReadProto[*commonpb.CapabilityState](store, []byte{dal.ZoneGlobal, dal.SubGlobCapabilityState})
	require.NoError(t, err)
	require.Nil(t, capabilityState)
	anchor, err = LoadPersistedConfig(store)
	require.NoError(t, err)
	require.Equal(t, uint32(2), anchor.GetStorageSchemaVersion())
}

func TestRC7RejectsSchemaThreeStorage(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	cfg := validBaseConfig()
	batch := store.OpenWriteSession()
	require.NoError(t, SavePersistedConfig(batch, &commonpb.PersistedConfig{
		NodeId: cfg.RaftConfig.NodeID, ClusterId: cfg.ClusterID, StorageSchemaVersion: 3,
	}))
	require.NoError(t, batch.Commit())
	for _, force := range []bool{false, true} {
		err := ValidateOrPersistConfig(store, cfg, logging.Testing(), force)
		var schemaErr *SchemaVersionError
		require.ErrorAs(t, err, &schemaErr)
		require.Equal(t, uint32(3), schemaErr.Persisted)
		require.Equal(t, CurrentStorageSchemaVersion, schemaErr.Current)
		require.False(t, schemaErr.Downgrade)
	}
	anchor, err := LoadPersistedConfig(store)
	require.NoError(t, err)
	require.Equal(t, uint32(3), anchor.GetStorageSchemaVersion(), "rejected boot must not rewrite the old anchor")
}
