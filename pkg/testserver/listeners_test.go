package testserver

import (
	"context"
	"fmt"
	"net"
	"slices"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/go-libs/v5/pkg/testing/testservice"
)

// fakeListener stands in for a bound socket, so the allocator can be tested on
// chosen port numbers without binding them.
type fakeListener struct{ port int }

func (l fakeListener) Accept() (net.Conn, error) { return nil, net.ErrClosed }
func (l fakeListener) Close() error              { return nil }
func (l fakeListener) Addr() net.Addr {
	return &net.TCPAddr{IP: net.ParseIP(loopbackHost), Port: l.port}
}

// fakeBind binds every port except those listed as already in use.
func fakeBind(inUse ...int) func(int) (net.Listener, error) {
	return func(port int) (net.Listener, error) {
		if slices.Contains(inUse, port) {
			return nil, fmt.Errorf("binding port %d: %w", port, syscall.EADDRINUSE)
		}

		return fakeListener{port: port}, nil
	}
}

func allocatePorts(t *testing.T, allocator *portAllocator, count int) []int {
	t.Helper()

	ports := make([]int, 0, count)
	for range count {
		listener, err := allocator.allocate()
		require.NoError(t, err)
		ports = append(ports, listenerPort(listener))
	}

	return ports
}

func TestPortAllocatorNeverOffersAPortTwice(t *testing.T) {
	t.Parallel()

	const low = 20000
	allocator := newPortAllocator(t.TempDir(), low, low+2*portBlockSize, fakeBind())

	// Every port of both blocks, then nothing: a port handed out once stays
	// spoken for, because a stopped node keeps it for a restart and a dead
	// address must stay dead.
	ports := allocatePorts(t, allocator, 2*portBlockSize)
	slices.Sort(ports)
	require.Equal(t, low, ports[0])
	require.Equal(t, low+2*portBlockSize-1, ports[len(ports)-1])
	require.Len(t, slices.Compact(ports), 2*portBlockSize, "no port may be offered twice")

	_, err := allocator.allocate()
	require.ErrorContains(t, err, "every block of test ports")
}

func TestPortAllocatorSkipsAPortSomethingElseListensOn(t *testing.T) {
	t.Parallel()

	const low = 20000
	allocator := newPortAllocator(t.TempDir(), low, low+portBlockSize, fakeBind(low))

	ports := allocatePorts(t, allocator, portBlockSize-1)
	require.NotContains(t, ports, low, "a port in use outside these suites must be skipped")
	require.Equal(t, low+1, ports[0])

	_, err := allocator.allocate()
	require.ErrorContains(t, err, "every block of test ports", "a skipped port must not be offered later")
}

func TestPortAllocatorReportsABindFailure(t *testing.T) {
	t.Parallel()

	allocator := newPortAllocator(t.TempDir(), 20000, 20000+portBlockSize, func(int) (net.Listener, error) {
		return nil, syscall.EACCES
	})

	_, err := allocator.allocate()
	require.ErrorIs(t, err, syscall.EACCES)
}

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

func TestNodeLeasePortsAreBelowTheKernelsAutomaticRange(t *testing.T) {
	t.Parallel()

	// The kernel only hands out ports from its automatic range, to bind(":0")
	// and to outgoing connections. A lease port below it cannot be taken that
	// way while its node is stopped between generations.
	automaticLow := automaticPortLow()
	ports := AllocateNodeLease().Ports()
	for _, port := range []int{ports.HTTP(), ports.GRPC(), ports.Peer(), ports.Raft()} {
		require.GreaterOrEqual(t, port, leasePortLow)
		require.Less(t, port, automaticLow, "port %d is in the kernel's automatic range", port)
	}
}

func TestAllocateNodeLeaseHoldsFourDistinctPortsBound(t *testing.T) {
	t.Parallel()

	lease := AllocateNodeLease()
	ports := lease.Ports()

	require.True(t, ports.Allocated())
	require.NotEqual(t, ports.HTTP(), ports.GRPC())
	require.NotEqual(t, ports.HTTP(), ports.Peer())
	require.NotEqual(t, ports.HTTP(), ports.Raft())
	require.NotEqual(t, ports.GRPC(), ports.Peer())
	require.NotEqual(t, ports.GRPC(), ports.Raft())
	require.NotEqual(t, ports.Peer(), ports.Raft())

	// The point of a lease over an allocator: the sockets are already bound, so
	// nothing else on the machine — including another test binary — can take
	// these ports between now and the moment the node adopts them.
	for _, port := range []int{ports.HTTP(), ports.GRPC(), ports.Peer(), ports.Raft()} {
		_, err := net.Listen("tcp4", fmt.Sprintf("%s:%d", loopbackHost, port))
		require.Error(t, err, "port %d must already be bound by the lease", port)
	}
}

func TestNodeLeaseRebindsTheSamePortsForARestart(t *testing.T) {
	t.Parallel()

	lease := AllocateNodeLease()
	ports := lease.Ports()

	first := lease.NextGeneration()
	require.Equal(t, ports.HTTP(), listenerPort(first.HTTP))
	require.Equal(t, ports.GRPC(), listenerPort(first.Service))
	require.Equal(t, ports.Peer(), listenerPort(first.Peer))
	require.Equal(t, ports.Raft(), listenerPort(first.Raft))

	// What the lifecycle does on stop.
	for _, listener := range []net.Listener{first.HTTP, first.Service, first.Peer, first.Raft} {
		require.NoError(t, listener.Close())
	}

	second := lease.NextGeneration()
	t.Cleanup(func() {
		for _, listener := range []net.Listener{second.HTTP, second.Service, second.Peer, second.Raft} {
			_ = listener.Close()
		}
	})

	require.Equal(t, ports, lease.Ports(), "a restart must not move the node's addresses")
	require.Equal(t, ports.HTTP(), listenerPort(second.HTTP))
	require.Equal(t, ports.GRPC(), listenerPort(second.Service))
	require.Equal(t, ports.Peer(), listenerPort(second.Peer))
	require.Equal(t, ports.Raft(), listenerPort(second.Raft))
	require.NotSame(t, first.HTTP, second.HTTP, "a consumed generation must not be handed out again")
}

func TestNodeLeasePanicsWhenTheNodeWasNotStopped(t *testing.T) {
	t.Parallel()

	lease := AllocateNodeLease()

	generation := lease.NextGeneration()
	t.Cleanup(func() {
		for _, listener := range []net.Listener{generation.HTTP, generation.Service, generation.Peer, generation.Raft} {
			_ = listener.Close()
		}
	})

	// Rebinding while the previous generation still holds the port cannot
	// succeed. Saying so beats handing back a half-bound generation.
	defer func() {
		reason := recover()
		require.NotNil(t, reason, "rebinding a still-bound port must panic")
		require.Contains(t, fmt.Sprint(reason), "rebinding",
			"the panic must name the restart rebind, not something unrelated")
	}()

	_ = lease.NextGeneration()
}

func TestAllocateDeadAddressLeavesNothingListening(t *testing.T) {
	t.Parallel()

	address := AllocateDeadAddress()

	host, port, err := net.SplitHostPort(address)
	require.NoError(t, err)
	require.Equal(t, loopbackHost, host)

	conn, err := net.Dial("tcp4", address)
	if err == nil {
		_ = conn.Close()
		t.Fatalf("a dead address must refuse connections, but %s accepted one", address)
	}

	// Released at the OS level, but from the allocator's range: the kernel
	// cannot hand it out on its own, and the allocator never offers it again
	// (TestPortAllocatorNeverOffersAPortTwice).
	var number int
	_, err = fmt.Sscanf(port, "%d", &number)
	require.NoError(t, err)
	require.GreaterOrEqual(t, number, leasePortLow)
	require.Less(t, number, automaticPortLow())
}

func TestZeroValueNodePortsIsNotAllocated(t *testing.T) {
	t.Parallel()

	require.False(t, NodePorts{}.Allocated())
}

func TestDefaultTestInstrumentsRejectsUnallocatedPorts(t *testing.T) {
	t.Parallel()

	// A zero-value NodePorts would configure --http-port 0 and let the OS pick
	// a port the test can never learn. Fail loudly instead.
	require.Panics(t, func() {
		_ = DefaultTestInstruments(TestNodeConfig{
			NodeID:    1,
			ClusterID: "test-cluster",
		})
	})
}

func TestHealthDiskThresholdsConfigureBothTestVolumes(t *testing.T) {
	t.Parallel()

	cfg := &testservice.RunConfiguration{}
	require.NoError(t, withHealthDiskThresholds(1, 0.99).Instrument(context.Background(), cfg))
	require.Equal(t, []string{
		"--health-wal-threshold", "1",
		"--health-data-threshold", "1",
		"--health-wal-resume-threshold", "0.99",
		"--health-data-resume-threshold", "0.99",
	}, cfg.GetArgs())
}
