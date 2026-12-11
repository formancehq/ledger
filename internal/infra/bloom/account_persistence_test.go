package bloom

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestPersistAccountBlocksOnlyVisitsRequestedBlocks(t *testing.T) {
	t.Parallel()
	meter := noop.NewMeterProvider().Meter("test")
	store, err := dal.NewStore(t.TempDir(), logging.Testing(), meter, dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	cfg := &commonpb.ClusterConfig{
		BloomVolumes:  &commonpb.BloomTypeConfig{ExpectedKeys: 10000, FpRate: 0.01},
		BloomMetadata: &commonpb.BloomTypeConfig{ExpectedKeys: 10000, FpRate: 0.01},
	}
	filters := NewFilterSet(cfg, meter)
	filters.SetReady(true)
	id := attributes.HashU128([]byte("touched-key"))
	updates := &BloomUpdates{Volumes: []attributes.U128{id, id, id}, Metadata: []attributes.U128{id}}
	filters.AddCanonicalKeys(updates)
	// Unrelated dirty blocks must neither be visited nor cleared. A malformed
	// dirty bitmap is a test-only tripwire: request-sized persistence needs no
	// bitmap access even though ordinary rotation persistence does.
	snapshot := filters.Snapshot()
	snapshot.FilterForAttrType(dal.SubAttrVolume).dirty = nil
	snapshot.FilterForAttrType(dal.SubAttrMetadata).dirty = nil
	batch := store.OpenWriteSession()
	require.NoError(t, filters.PersistAccountBlocks(batch, updates))
	bytesForRepeatedKey := batch.BufferedBytes()
	require.NoError(t, batch.Commit())

	batch = store.OpenWriteSession()
	require.NoError(t, filters.PersistAccountBlocks(batch, &BloomUpdates{
		Volumes: []attributes.U128{id}, Metadata: []attributes.U128{id},
	}))
	require.Equal(t, bytesForRepeatedKey, batch.BufferedBytes(), "repeated keys write one block per attribute kind")
	require.NoError(t, batch.Cancel())

	batch = store.OpenWriteSession()
	emptyBytes := batch.BufferedBytes()
	require.NoError(t, filters.PersistAccountBlocks(batch, &BloomUpdates{}))
	require.Equal(t, emptyBytes, batch.BufferedBytes(), "an account-free proposal writes no account blocks")
	require.NoError(t, batch.Cancel())

	restored := NewFilterSet(cfg, meter)
	handle, err := store.NewDirectReadHandle()
	require.NoError(t, err)
	require.NoError(t, restored.RestoreFromStore(context.Background(), handle))
	require.NoError(t, handle.Close())
	require.True(t, restored.FilterForAttrType(dal.SubAttrVolume).MayContain(id))
	require.True(t, restored.FilterForAttrType(dal.SubAttrMetadata).MayContain(id))
}
