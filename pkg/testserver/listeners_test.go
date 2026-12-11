package testserver

import (
	"context"
	"flag"
	"fmt"
	"net"
	"strconv"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/go-libs/v5/pkg/testing/testservice"
)

func TestPortSetClaimsEachPortOnce(t *testing.T) {
	t.Parallel()

	set := &portSet{ports: map[int]struct{}{}}

	require.True(t, set.claim(40001))
	require.False(t, set.claim(40001), "a claimed port must not be handed out twice")
	require.True(t, set.claim(40002))
}

func TestBindFreshSkipsClaimedAndBusyPorts(t *testing.T) {
	t.Parallel()

	set := &portSet{ports: map[int]struct{}{}}
	require.True(t, set.claim(101))

	var tried []int
	got, err := set.bindFresh(portRange{first: 100, end: 104}, 1, func(port int) (net.Listener, error) {
		tried = append(tried, port)
		if port == 102 {
			return nil, &net.OpError{Op: "listen", Err: syscall.EADDRINUSE}
		}

		return fakeListener{port: port}, nil
	})
	require.NoError(t, err)
	require.Equal(t, 103, listenerPort(got))
	require.Equal(t, []int{102, 103}, tried, "a claimed port must not even be bound")
	require.True(t, set.claimed(103))
}

func TestBindFreshWrapsAroundTheRange(t *testing.T) {
	t.Parallel()

	set := &portSet{ports: map[int]struct{}{}}
	require.True(t, set.claim(103))

	got, err := set.bindFresh(portRange{first: 100, end: 104}, 3, func(port int) (net.Listener, error) {
		return fakeListener{port: port}, nil
	})
	require.NoError(t, err)
	require.Equal(t, 100, listenerPort(got))
}

func TestBindFreshGivesUpWhenTheRangeIsExhausted(t *testing.T) {
	t.Parallel()

	set := &portSet{ports: map[int]struct{}{}}
	require.True(t, set.claim(100))
	require.True(t, set.claim(101))

	_, err := set.bindFresh(portRange{first: 100, end: 102}, 0, func(int) (net.Listener, error) {
		return nil, &net.OpError{Op: "listen", Err: syscall.EADDRINUSE}
	})
	require.ErrorContains(t, err, "no unclaimed loopback port is free in [100, 102)")
}

func TestBindFreshReportsABindFailure(t *testing.T) {
	t.Parallel()

	set := &portSet{ports: map[int]struct{}{}}

	_, err := set.bindFresh(portRange{first: 100, end: 101}, 0, func(int) (net.Listener, error) {
		return nil, net.ErrClosed
	})
	require.ErrorIs(t, err, net.ErrClosed)
}

func TestBindLoopbackReportsABusyPortAsAddressInUse(t *testing.T) {
	t.Parallel()

	held, err := bindFresh()
	require.NoError(t, err)
	t.Cleanup(func() { _ = held.Close() })

	// bindFresh skips exactly this error, so it must be what the kernel says.
	_, err = bindLoopback(listenerPort(held))
	require.ErrorIs(t, err, syscall.EADDRINUSE)
}

func TestProcessSlicePartitionsTheWindow(t *testing.T) {
	t.Parallel()

	const total = 4

	next := portWindowStart
	for process := 1; process <= total; process++ {
		slice, err := processSlice(portWindowStart, 32768, process, total)
		require.NoError(t, err)
		require.Equal(t, next, slice.first, "process %d's slice must follow the previous one", process)
		require.GreaterOrEqual(t, slice.size(), minSlicePorts)
		next = slice.end
	}

	require.LessOrEqual(t, next, 32768, "no slice may reach into the ephemeral range")
}

func TestProcessSliceRejectsAnUnusableWindow(t *testing.T) {
	t.Parallel()

	_, err := processSlice(portWindowStart, portWindowStart+4*minSlicePorts-1, 4, 4)
	require.ErrorContains(t, err, "the kernel's ephemeral port range starts too low")

	_, err = processSlice(portWindowStart, 32768, 3, 2)
	require.ErrorContains(t, err, "parallel process 3 of 2 is out of range")
}

func TestGinkgoParallelismReadsGinkgoFlags(t *testing.T) {
	t.Parallel()

	flags := flag.NewFlagSet("ginkgo", flag.ContinueOnError)
	flags.Int("ginkgo.parallel.process", 1, "")
	flags.Int("ginkgo.parallel.total", 1, "")
	require.NoError(t, flags.Parse([]string{"-ginkgo.parallel.process=3", "-ginkgo.parallel.total=4"}))

	process, total, err := ginkgoParallelism(flags.Lookup)
	require.NoError(t, err)
	require.Equal(t, 3, process)
	require.Equal(t, 4, total)
}

func TestGinkgoParallelismDefaultsToOneProcessWithoutGinkgo(t *testing.T) {
	t.Parallel()

	process, total, err := ginkgoParallelism(flag.NewFlagSet("plain", flag.ContinueOnError).Lookup)
	require.NoError(t, err)
	require.Equal(t, 1, process)
	require.Equal(t, 1, total)
}

func TestFixturePortsStayBelowTheEphemeralRange(t *testing.T) {
	t.Parallel()

	ephemeralStart, err := ephemeralPortStart()
	require.NoError(t, err)

	slice, err := allocationRange()
	require.NoError(t, err)
	require.GreaterOrEqual(t, slice.first, portWindowStart)
	require.LessOrEqual(t, slice.end, ephemeralStart)

	ports := AllocateNodeLease().Ports()

	_, dead, err := net.SplitHostPort(AllocateDeadAddress())
	require.NoError(t, err)
	deadPort, err := strconv.Atoi(dead)
	require.NoError(t, err)

	for _, port := range []int{ports.HTTP(), ports.GRPC(), ports.Peer(), ports.Raft(), deadPort} {
		require.GreaterOrEqual(t, port, slice.first)
		require.Less(t, port, slice.end)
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

	// Released at the OS level, but still spoken for here: a later allocation
	// must not hand this number to a live node.
	var number int
	_, err = fmt.Sscanf(port, "%d", &number)
	require.NoError(t, err)
	require.False(t, claimedPorts.claim(number), "a dead address must stay claimed")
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

// fakeListener stands in for a listener on a chosen port.
type fakeListener struct {
	port int
}

func (fakeListener) Accept() (net.Conn, error) { return nil, net.ErrClosed }

func (fakeListener) Close() error { return nil }

func (l fakeListener) Addr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: l.port}
}
