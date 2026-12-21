package testserver

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"

	"github.com/spf13/cobra"

	"github.com/formancehq/go-libs/v5/pkg/testing/testservice"

	"github.com/formancehq/ledger/v3/internal/pkg/network"
)

// loopbackHost is the only interface a test node listens on. Nothing outside
// the machine has any business reaching a test node, and every test dials
// 127.0.0.1 or localhost.
const loopbackHost = "127.0.0.1"

// Lease ports come from [leasePortLow, leasePortHigh), never from bind(":0").
//
// A node's ports are unbound between its stop and its restart. A port the
// kernel chose can be chosen again in that window: by bind(":0") in any process,
// or as the local port of any outgoing connection. Since the Cluster suite runs
// in parallel Ginkgo processes, a sibling process allocating its own nodes did
// exactly that, and the restart failed with "address already in use". The
// kernel never hands out a port below its automatic range on its own, so only
// an explicit bind can take one there, and every explicit bind in these suites
// goes through portAllocator.
const (
	leasePortLow = 10000
	// leasePortHigh stays below 20000, where tests/antithesis/run_model_test.sh
	// picks its own node ports outside these locks.
	leasePortHigh = 20000
	// defaultAutomaticPortLow is where Linux's automatic range starts by
	// default. macOS starts at 49152, so this bound is below both.
	defaultAutomaticPortLow = 32768
	// portBlockSize is how many consecutive ports one process takes at a time.
	portBlockSize = 64
)

// leasePorts is the process-wide allocator behind AllocateNodeLease and
// AllocateDeadAddress. It is built on first use, so packages that import
// testserver without starting a node never create its lock directory.
var leasePorts = sync.OnceValue(func() *portAllocator {
	high := min(leasePortHigh, automaticPortLow())
	if high-leasePortLow < portBlockSize {
		panic(fmt.Sprintf("testserver: the kernel's automatic port range starts at %d, leaving no room for test ports from %d",
			high, leasePortLow))
	}

	lockDir := filepath.Join(portLockRoot(), fmt.Sprintf("ledger-testserver-ports-%d", os.Getuid()))
	if err := os.MkdirAll(lockDir, 0o700); err != nil {
		panic(fmt.Sprintf("testserver: creating the port lock directory: %v", err))
	}

	return newPortAllocator(lockDir, leasePortLow, high, bindPort)
})

// automaticPortLow returns where the kernel's automatic port range starts, or
// defaultAutomaticPortLow when the system does not say.
func automaticPortLow() int {
	data, err := os.ReadFile("/proc/sys/net/ipv4/ip_local_port_range")
	if err != nil {
		return defaultAutomaticPortLow // Not Linux: macOS's range starts above the default.
	}

	fields := strings.Fields(string(data))
	if len(fields) != 2 {
		return defaultAutomaticPortLow
	}

	low, err := strconv.Atoi(fields[0])
	if err != nil {
		return defaultAutomaticPortLow
	}

	return min(low, defaultAutomaticPortLow)
}

// portAllocator hands out loopback ports from [low, high) without ever handing
// the same port out twice, in this process or in any other process that uses
// the same lock directory.
//
// The range is split into blocks of portBlockSize. A process takes a block by
// locking its file in the lock directory and keeps that lock until it exits, so
// the kernel releases it even after a crash. Ports are then taken from the
// block in order and never offered again: a stopped node keeps its ports for a
// restart, and a dead address must stay dead. A port something else already
// listens on is skipped. Separate test binaries, and the processes of one
// parallel Ginkgo run, therefore never share a port, whether or not it is
// currently bound.
type portAllocator struct {
	mu      sync.Mutex
	lockDir string
	low     int
	high    int
	bind    func(port int) (net.Listener, error)

	// blocks is the number of blocks in [low, high). The scan for a free block
	// starts at first, which differs between processes so that they rarely
	// contend for the same block file.
	blocks  int
	first   int
	scanned int

	locks  []*os.File // Held until the process exits.
	cursor int        // Next port to offer in the current block.
	end    int        // End of the current block; cursor == end means none.
}

func newPortAllocator(lockDir string, low, high int, bind func(port int) (net.Listener, error)) *portAllocator {
	blocks := (high - low) / portBlockSize

	return &portAllocator{
		lockDir: lockDir,
		low:     low,
		high:    high,
		bind:    bind,
		blocks:  blocks,
		first:   os.Getpid() % blocks,
	}
}

// allocate binds and returns the next port this allocator owns.
func (a *portAllocator) allocate() (net.Listener, error) {
	a.mu.Lock()
	defer a.mu.Unlock()

	for {
		for a.cursor < a.end {
			port := a.cursor
			a.cursor++

			listener, err := a.bind(port)
			if err == nil {
				return listener, nil
			}
			if !errors.Is(err, syscall.EADDRINUSE) {
				return nil, err
			}
			// Something outside these suites listens here. The cursor has
			// moved past it, so it is never offered again.
		}

		if err := a.takeBlock(); err != nil {
			return nil, err
		}
	}
}

// takeBlock locks the next block no other process holds and makes it current.
func (a *portAllocator) takeBlock() error {
	for a.scanned < a.blocks {
		start := a.low + ((a.first+a.scanned)%a.blocks)*portBlockSize
		a.scanned++

		lock, err := lockPortBlock(filepath.Join(a.lockDir, fmt.Sprintf("ports-%d-%d.lock", start, start+portBlockSize)))
		if errors.Is(err, errPortBlockHeld) {
			continue
		}
		if err != nil {
			return err
		}

		a.locks = append(a.locks, lock)
		a.cursor, a.end = start, start+portBlockSize

		return nil
	}

	return fmt.Errorf("every block of test ports in [%d, %d) is taken by this or another test process", a.low, a.high)
}

// errPortBlockHeld reports that another process holds a port block's lock.
var errPortBlockHeld = errors.New("port block held by another process")

func mustAllocate(role string) net.Listener {
	listener, err := leasePorts().allocate()
	if err != nil {
		panic(fmt.Sprintf("testserver: allocating the %s port: %v", role, err))
	}

	return listener
}

// bindPort binds a loopback port.
func bindPort(port int) (net.Listener, error) {
	listener, err := net.Listen("tcp4", fmt.Sprintf("%s:%d", loopbackHost, port))
	if err != nil {
		return nil, fmt.Errorf("binding %s:%d: %w", loopbackHost, port, err)
	}

	return listener, nil
}

// bindLoopbackZero binds a loopback port of the kernel's choosing. Only for
// listeners that are never rebound, such as the gateway's.
func bindLoopbackZero() (net.Listener, error) {
	return net.Listen("tcp4", loopbackHost+":0")
}

// NodePorts holds the advertised ports of one test node.
//
// The fields are unexported and allocated is set only by NodeLease, so a
// hand-written port cannot reach TestNodeConfig: that is a compile error rather
// than something a linter has to catch. Hand-picked ports are what put one
// node's Raft listener on another node's HTTP port in EN-1784.
type NodePorts struct {
	http      int
	grpc      int
	peer      int
	raft      int
	allocated bool
}

// HTTP returns the node's HTTP API port.
func (p NodePorts) HTTP() int { return p.http }

// GRPC returns the node's external service gRPC port.
func (p NodePorts) GRPC() int { return p.grpc }

// Peer returns the authenticated inter-node service gRPC port.
func (p NodePorts) Peer() int { return p.peer }

// Raft returns the node's inter-node Raft transport port.
func (p NodePorts) Raft() int { return p.raft }

// Allocated reports whether these ports came from a NodeLease. The zero value
// is not allocated, which lets callers reject a hand-built NodePorts instead of
// letting a node bind port 0.
func (p NodePorts) Allocated() bool { return p.allocated }

// CommandFactory builds the server run command around a set of bindings.
// cmd/server.NewRunCommandWithBindings satisfies it.
//
// The indirection keeps this package independent of cmd/server: the run command
// lives in package server, whose own tests are in that same package and are
// free to use this one.
type CommandFactory func(network.Bindings) *cobra.Command

// NodeLease owns one test node's four loopback ports and hands the server a
// freshly bound listener generation for every start.
//
// The point is that a port number never travels alone. AllocateNodeLease binds
// the four sockets and keeps them open, so from the moment a spec learns its
// node's ports — while it builds join addresses, gateway peer lists and phantom
// peers, before any server exists — nothing else on the machine can take them.
// The lifecycle adopts those very sockets, so there is no probe-then-bind
// window for a concurrent test binary to slip into (EN-1784).
//
// A generation is one-shot: the lifecycle releases every listener it was given,
// including the ones it never served. NextGeneration therefore rebinds the same
// ports for a restart, which is the one moment the ports are unbound. They come
// from portAllocator, below the kernel's automatic range and from a block no
// other test process uses, so neither bind(":0") nor an outgoing connection nor
// another test fixture can take them in that window. Only a process outside
// these suites that binds that exact port could; removing even that would need
// a proxy in front of every node.
type NodeLease struct {
	mu       sync.Mutex
	ports    NodePorts
	current  network.Bindings
	consumed bool
}

// AllocateNodeLease binds the four ports one test node needs.
//
// It panics rather than returning an error: every caller is a test fixture that
// cannot proceed without a node, and a failure here means the test port range
// is exhausted.
//
// Each port is bound independently. The Raft port is deliberately NOT derived
// from the gRPC port: the old raftPort = grpcPort - 1000 rule projected a number
// chosen in the "gRPC" range into the "HTTP" range, which is how gRPC 16200
// became Raft 15200 and collided with a live HTTP listener (EN-1784).
func AllocateNodeLease() *NodeLease {
	httpListener := mustAllocate("HTTP")
	serviceListener := mustAllocate("service gRPC")
	peerListener := mustAllocate("peer gRPC")
	raftListener := mustAllocate("Raft")

	return &NodeLease{
		ports: NodePorts{
			http:      listenerPort(httpListener),
			grpc:      listenerPort(serviceListener),
			peer:      listenerPort(peerListener),
			raft:      listenerPort(raftListener),
			allocated: true,
		},
		current: network.Bindings{
			HTTP:    httpListener,
			Service: serviceListener,
			Peer:    peerListener,
			Raft:    raftListener,
		},
	}
}

func listenerPort(listener net.Listener) int {
	return listener.Addr().(*net.TCPAddr).Port
}

// Ports returns the addresses this node advertises. They stay the same across
// restarts: a node's peers still hold its old Raft address, so a restart on a
// new port surfaces as a Raft failure rather than as a port mistake.
func (l *NodeLease) Ports() NodePorts {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.ports
}

// NextGeneration hands out the listeners for the next start, rebinding them when
// the previous generation has been consumed.
//
// It panics on a rebind failure for the same reason AllocateNodeLease does, and
// because the caller is a testservice command factory that cannot report an
// error. A failure here means the node's previous generation is still bound:
// stop the node before starting it again.
func (l *NodeLease) NextGeneration() network.Bindings {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.consumed {
		l.current = network.Bindings{
			HTTP:    mustBindClaimed("HTTP", l.ports.http),
			Service: mustBindClaimed("service gRPC", l.ports.grpc),
			Peer:    mustBindClaimed("peer gRPC", l.ports.peer),
			Raft:    mustBindClaimed("Raft", l.ports.raft),
		}
	}

	l.consumed = true

	return l.current
}

func mustBindClaimed(role string, p int) net.Listener {
	listener, err := bindPort(p)
	if err != nil {
		panic(fmt.Sprintf("testserver: rebinding the %s port for a restart: %v", role, err))
	}

	return listener
}

// NewService returns a test service that runs a node on this lease's ports.
//
// Every Start asks the lease for a generation, so a stopped node can be started
// again through the same lease without the caller thinking about sockets.
func (l *NodeLease) NewService(newCommand CommandFactory, opts ...testservice.Option) *testservice.Service {
	return testservice.New(func() *cobra.Command {
		return newCommand(l.NextGeneration())
	}, opts...)
}

// AllocateDeadAddress returns a loopback address that nothing will listen on.
//
// A peer that is deliberately never started still needs an address, and that
// address must stay dead: pointing a leader's Raft transport at a live listener
// in its own cluster is exactly the confusion EN-1784 was. The port comes from
// portAllocator and is released at once, so connections are refused, and the
// allocator never offers it again, to this process or to any other.
func AllocateDeadAddress() string {
	listener := mustAllocate("dead address")

	address := listener.Addr().String()

	if err := listener.Close(); err != nil {
		panic(fmt.Sprintf("testserver: releasing the dead address %s: %v", address, err))
	}

	return address
}
