package node

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/metric/noop"
	"go.uber.org/mock/gomock"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/wal"
)

func TestRestoredBootstrapConsumesSeedAfterDurableBoundary(t *testing.T) {
	t.Parallel()

	const boundary uint64 = 12
	for _, tt := range []struct {
		name          string
		snapshotIndex uint64
		seedRemoved   bool
		wantError     string
	}{
		{name: "first boot"},
		{name: "restart after snapshot publication", snapshotIndex: boundary},
		{name: "restart after seed removal", snapshotIndex: boundary, seedRemoved: true},
		{name: "older snapshot retains seed", snapshotIndex: 1, wantError: "restored boundary 12 exceeds Raft snapshot index 1"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			setup := newTestApplierSetup(t)
			dataDir := setup.store.DataDir()
			seedPath := filepath.Join(dataDir, "checkpoints", "0")
			batch := setup.store.OpenWriteSession()
			require.NoError(t, state.SetAppliedIndex(batch, boundary))
			require.NoError(t, batch.SetBytes([]byte("restore-seed-key"), []byte("restored")))
			require.NoError(t, batch.CommitSync())
			if !tt.seedRemoved {
				require.NoError(t, setup.store.Checkpoint(seedPath))
			}
			published, err := WriteRestoredMarker(dataDir, RestoredMarker{
				LastAppliedIndex: boundary, StorageSchemaVersion: dal.CurrentStorageSchemaVersion,
			})
			require.NoError(t, err)
			require.True(t, published)

			logger := logging.Testing()
			meter := noop.NewMeterProvider().Meter("restored-bootstrap")
			restoreWAL, err := wal.New(t.TempDir(), logger, meter)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, restoreWAL.Close()) })
			if tt.snapshotIndex != 0 {
				require.NoError(t, restoreWAL.CreateSnapshot(tt.snapshotIndex, &raftpb.ConfState{Voters: []uint64{1}}, nil))
			}
			setup.applier.wal = restoreWAL
			_, err = NewNode(NodeConfig{
				NodeID: 1, DataDir: dataDir,
				AdvertiseAddr: "node-1:7000", ServiceAdvertiseAddr: "node-1:8000",
				InstanceID: []byte("0000000000000001"),
			}, NewMockTransport(gomock.NewController(t)), setup.applier, logger, meter, restoreWAL,
				setup.fsm, setup.applier.recovery, setup.applier.synchronizer, newTestMembership(t), setup.responseSink)
			if tt.wantError != "" {
				require.ErrorContains(t, err, tt.wantError)
				require.DirExists(t, seedPath)
				require.FileExists(t, filepath.Join(dataDir, "RESTORED"))

				return
			}

			require.NoError(t, err)
			snapshot, err := restoreWAL.Snapshot()
			require.NoError(t, err)
			require.Equal(t, boundary, snapshot.GetMetadata().GetIndex())
			require.NoDirExists(t, seedPath)
			_, err = os.Stat(filepath.Join(dataDir, "RESTORED"))
			require.ErrorIs(t, err, os.ErrNotExist)
			value, closer, err := setup.store.Get([]byte("restore-seed-key"))
			require.NoError(t, err)
			require.Equal(t, []byte("restored"), value)
			require.NoError(t, closer.Close())
		})
	}
}
