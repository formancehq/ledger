package testserver

import (
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"net"
	"strconv"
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

// portWindowStart is the lowest port a test fixture binds, clear of the
// service ports developers commonly run locally.
const portWindowStart = 10000

// minSlicePorts is the fewest ports one test process may allocate from.
const minSlicePorts = 256

// claimedPorts records every port this process has handed to a test fixture.
//
// Entries are never removed. A port stays claimed after its listener closes —
// a stopped node keeps its Raft address for a restart, and a dead peer address
// must never resolve to a live node — so "claimed" means "spoken for", not
// "currently bound". The kernel guarantees uniqueness among OPEN sockets; this
// set extends that guarantee across the closed ones.
var claimedPorts = &portSet{ports: map[int]struct{}{}}

type portSet struct {
	mu    sync.Mutex
	ports map[int]struct{}
}

// claim records port and reports whether it was free to take.
func (s *portSet) claim(port int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, taken := s.ports[port]; taken {
		return false
	}

	s.ports[port] = struct{}{}

	return true
}

func (s *portSet) claimed(port int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	_, taken := s.ports[port]

	return taken
}

// portRange is the half-open port interval [first, end).
type portRange struct {
	first int
	end   int
}

func (r portRange) size() int { return r.end - r.first }

// allocationRange is the slice of ports this process allocates from.
//
// Every port lies below the kernel's ephemeral range, which is where the
// kernel picks the local port of an outgoing connection. A released port —
// a stopped node's, a dead address — can therefore only be taken by an
// explicit bind, never by a client dialing in the meantime.
//
// The window [portWindowStart, ephemeral start) is split evenly between the
// Ginkgo parallel processes, so sibling processes of one suite never allocate
// the same number. Other test binaries on the machine share the window; bind
// success keeps them apart while a port is held.
var allocationRange = sync.OnceValues(func() (portRange, error) {
	ephemeralStart, err := ephemeralPortStart()
	if err != nil {
		return portRange{}, err
	}

	process, total, err := ginkgoParallelism(flag.Lookup)
	if err != nil {
		return portRange{}, err
	}

	return processSlice(portWindowStart, ephemeralStart, process, total)
})

// ginkgoParallelism returns this process's 1-based Ginkgo parallel index and
// the process count: 1 of 1 in a binary that does not link Ginkgo. Ginkgo
// registers these flags on the standard flag set, so reading them needs no
// Ginkgo import.
func ginkgoParallelism(lookup func(name string) *flag.Flag) (process, total int, err error) {
	read := func(name string) (int, error) {
		registered := lookup(name)
		if registered == nil {
			return 1, nil
		}

		value, err := strconv.Atoi(registered.Value.String())
		if err != nil {
			return 0, fmt.Errorf("reading -%s: %w", name, err)
		}

		return value, nil
	}

	if process, err = read("ginkgo.parallel.process"); err != nil {
		return 0, 0, err
	}

	if total, err = read("ginkgo.parallel.total"); err != nil {
		return 0, 0, err
	}

	return process, total, nil
}

// processSlice returns the 1-based process's share of [windowStart, windowEnd).
func processSlice(windowStart, windowEnd, process, total int) (portRange, error) {
	if total < 1 || process < 1 || process > total {
		return portRange{}, fmt.Errorf("parallel process %d of %d is out of range", process, total)
	}

	size := (windowEnd - windowStart) / total
	if size < minSlicePorts {
		return portRange{}, fmt.Errorf(
			"ports [%d, %d) split between %d processes leave %d each, fewer than %d; "+
				"the kernel's ephemeral port range starts too low",
			windowStart, windowEnd, total, size, minSlicePorts)
	}

	first := windowStart + (process-1)*size

	return portRange{first: first, end: first + size}, nil
}

// bindLoopback binds one explicit loopback port.
func bindLoopback(port int) (net.Listener, error) {
	return net.Listen("tcp4", net.JoinHostPort(loopbackHost, strconv.Itoa(port)))
}

// bindFresh binds a port of this process's allocation range that this process
// has never claimed, and returns the listener still open.
func bindFresh() (net.Listener, error) {
	candidates, err := allocationRange()
	if err != nil {
		return nil, fmt.Errorf("choosing the test port range: %w", err)
	}

	return claimedPorts.bindFresh(candidates, rand.IntN(candidates.size()), bindLoopback)
}

// bindFresh scans candidates once, starting offset ports in and wrapping
// around, and claims the first port that is unclaimed and binds.
//
// bind is a parameter so tests can choose which ports are busy.
func (s *portSet) bindFresh(
	candidates portRange,
	offset int,
	bind func(port int) (net.Listener, error),
) (net.Listener, error) {
	for i := range candidates.size() {
		port := candidates.first + (offset+i)%candidates.size()
		if s.claimed(port) {
			continue
		}

		listener, err := bind(port)
		if errors.Is(err, syscall.EADDRINUSE) {
			continue
		}

		if err != nil {
			return nil, fmt.Errorf("binding a loopback port: %w", err)
		}

		if s.claim(port) {
			return listener, nil
		}

		// Another fixture claimed the port and released it between the check
		// and the bind. It stays claimed, so closing cannot hand it to a node.
		_ = listener.Close()
	}

	return nil, fmt.Errorf("no unclaimed loopback port is free in [%d, %d)", candidates.first, candidates.end)
}

// bindClaimed binds a port this process already owns. Used to rebind a node's
// advertised port for a restart.
func bindClaimed(port int) (net.Listener, error) {
	listener, err := bindLoopback(port)
	if err != nil {
		return nil, fmt.Errorf("rebinding %s:%d: %w", loopbackHost, port, err)
	}

	return listener, nil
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
// ports for a restart, and the ports are unheld while the node is down. The
// lease still owns the numbers, so no fixture in this process takes them; they
// lie below the kernel's ephemeral range, so no outgoing connection takes them
// as its local port; and each Ginkgo process allocates from its own slice, so
// no sibling process binds them (see allocationRange).
type NodeLease struct {
	mu       sync.Mutex
	ports    NodePorts
	current  network.Bindings
	consumed bool
}

// AllocateNodeLease binds the four ports one test node needs.
//
// It panics rather than returning an error: every caller is a test fixture that
// cannot proceed without a node, and a bind failure here means the machine is
// out of loopback ports.
//
// Each port is bound independently. The Raft port is deliberately NOT derived
// from the gRPC port: the old raftPort = grpcPort - 1000 rule projected a number
// chosen in the "gRPC" range into the "HTTP" range, which is how gRPC 16200
// became Raft 15200 and collided with a live HTTP listener (EN-1784).
func AllocateNodeLease() *NodeLease {
	httpListener := mustBindFresh("HTTP")
	serviceListener := mustBindFresh("service gRPC")
	peerListener := mustBindFresh("peer gRPC")
	raftListener := mustBindFresh("Raft")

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

func mustBindFresh(role string) net.Listener {
	listener, err := bindFresh()
	if err != nil {
		panic(fmt.Sprintf("testserver: allocating the %s port: %v", role, err))
	}

	return listener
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
	listener, err := bindClaimed(p)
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
// in its own cluster is exactly the confusion EN-1784 was. The port is bound
// long enough to claim it and then released, so connections are refused, and the
// claim keeps every later allocation in this process off that number.
func AllocateDeadAddress() string {
	listener, err := bindFresh()
	if err != nil {
		panic(fmt.Sprintf("testserver: allocating a dead address: %v", err))
	}

	address := listener.Addr().String()

	if err := listener.Close(); err != nil {
		panic(fmt.Sprintf("testserver: releasing the dead address %s: %v", address, err))
	}

	return address
}
