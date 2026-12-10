package bootstrap

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// RC.7 starts from fresh storage: schema 2 (rc.1–rc.4) and schema 3
// (rc.5–rc.6) stores are rejected unchanged, even with the unsafe override.
func TestPreCutoverSchemasAreRejected(t *testing.T) {
	t.Parallel()
	for _, schema := range []uint32{2, 3} {
		t.Run(fmt.Sprintf("schema %d", schema), func(t *testing.T) {
			t.Parallel()
			store := newTestStore(t)
			cfg := validBaseConfig()
			ordinary := &fakeAdmission{}
			reconcileClusterPolicy(t.Context(), ordinary, store, cfg, func() bool { return true }, logging.Testing())
			batch := store.OpenWriteSession()
			require.NoError(t, SavePersistedConfig(batch, &commonpb.PersistedConfig{NodeId: cfg.RaftConfig.NodeID, ClusterId: cfg.ClusterID, StorageSchemaVersion: schema}))
			require.NoError(t, batch.SetProto([]byte{dal.ZoneGlobal, dal.SubGlobClusterPolicy}, ordinary.lastPolicy))
			require.NoError(t, batch.Commit())

			for _, force := range []bool{false, true} {
				err := ValidateOrPersistConfig(store, cfg, logging.Testing(), force)
				var schemaErr *SchemaVersionError
				require.ErrorAs(t, err, &schemaErr)
				require.False(t, schemaErr.Downgrade)
				require.Equal(t, schema, schemaErr.Persisted)
				require.ErrorContains(t, err, "fresh-storage cutover")
			}
			anchor, err := LoadPersistedConfig(store)
			require.NoError(t, err)
			require.Equal(t, schema, anchor.GetStorageSchemaVersion())
			capabilityState, err := dal.ReadProto[*commonpb.CapabilityState](store, []byte{dal.ZoneGlobal, dal.SubGlobCapabilityState})
			require.NoError(t, err)
			require.Nil(t, capabilityState, "a rejected store is not migrated")
		})
	}
}

func TestCurrentSchemaRequiresCapabilityState(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	store, err := dal.NewStore(directory, logging.Testing(), noop.Meter{}, dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	cfg := validBaseConfig()
	require.NoError(t, ValidateOrPersistConfig(store, cfg, logging.Testing(), false))
	anchor, err := LoadPersistedConfig(store)
	require.NoError(t, err)
	require.Equal(t, CurrentStorageSchemaVersion, anchor.GetStorageSchemaVersion())
	require.NoError(t, ValidateOrPersistConfig(store, cfg, logging.Testing(), false))
	batch := store.OpenWriteSession()
	require.NoError(t, batch.DeleteKey([]byte{dal.ZoneGlobal, dal.SubGlobCapabilityState}))
	require.NoError(t, batch.Commit())
	require.ErrorContains(t, ValidateOrPersistConfig(store, cfg, logging.Testing(), true), "incomplete")
}
