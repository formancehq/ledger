//go:build unix

package testserver

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// Two allocators sharing a lock directory stand in for two test processes, such
// as two workers of one parallel Ginkgo run. Before the block locks, a worker
// could be handed a port a sibling's node had just released for a restart, and
// the restart failed with "address already in use".
func TestPortAllocatorsSharingALockDirectoryNeverShareAPort(t *testing.T) {
	t.Parallel()

	const low = 20000
	lockDir := t.TempDir()
	first := newPortAllocator(lockDir, low, low+2*portBlockSize, fakeBind())
	second := newPortAllocator(lockDir, low, low+2*portBlockSize, fakeBind())

	firstPorts := allocatePorts(t, first, portBlockSize)
	secondPorts := allocatePorts(t, second, portBlockSize)
	for _, port := range firstPorts {
		require.NotContains(t, secondPorts, port, "port %d was handed to both processes", port)
	}

	// Each holds one block, so neither may spill into the other's.
	_, err := first.allocate()
	require.ErrorContains(t, err, "every block of test ports")
	_, err = second.allocate()
	require.ErrorContains(t, err, "every block of test ports")
}
