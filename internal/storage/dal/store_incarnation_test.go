package dal

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestStoreIncarnationChangesOnCheckpointRestore(t *testing.T) {
	t.Parallel()
	s := newTestStore(t)
	before, err := s.StoreIncarnation()
	require.NoError(t, err)
	require.Len(t, before, 64)
	again, err := s.StoreIncarnation()
	require.NoError(t, err)
	require.Equal(t, before, again)
	checkpoint, err := s.CreateSnapshot()
	require.NoError(t, err)
	require.NoError(t, s.RestoreCheckpoint(checkpoint))
	after, err := s.StoreIncarnation()
	require.NoError(t, err)
	require.NotEqual(t, before, after, "restored SST numbers must not reuse old hashes")
}

func TestClusterTransientBackupKeysDoNotOverlapDrainState(t *testing.T) {
	t.Parallel()
	keys := []byte{SubTransientBackupJob, SubTransientBackupJobHistory, SubTransientDrainState, SubTransientBackupPublishedDestination, SubTransientBackupPublishedNode}
	seen := map[byte]struct{}{}
	for _, key := range keys {
		_, exists := seen[key]
		require.False(t, exists, "cluster-transient prefixes are persisted and must be unique: %x", key)
		seen[key] = struct{}{}
	}
}
