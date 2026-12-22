package membership

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"go.etcd.io/raft/v3/raftpb"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// Transport is the slice of *DefaultTransport that Membership must
// keep in lockstep with its peer-address cache so the Raft transport
// dials the right hosts on the next tick.
type Transport interface {
	AddPeer(id uint64, addr string)
	RemovePeer(ctx context.Context, id uint64)
}

// Pool is the slice of *transport.ConnectionPool used to forward
// client RPCs to the appropriate peer. Kept in lockstep with the cache
// the same way as Transport.
type Pool interface {
	AddPeer(id uint64, addr string) error
	RemovePeer(id uint64) error
}

// RemovalRegistry reads identities retired by durable Raft membership.
type RemovalRegistry interface {
	IsRemoved(nodeID uint64, instanceID []byte) (bool, error)
}

// Membership owns the in-memory address directory and keeps the transport and
// service pool wired to it. The Raft WAL owns durable membership.
type Membership struct {
	removed    RemovalRegistry
	transport  Transport
	pool       Pool
	selfNodeID uint64
	logger     logging.Logger

	mu        sync.RWMutex
	addresses map[uint64]ConfChangeContext
	// capabilityGate is updated from committed CapabilityState.
	// It is intentionally kept beside the membership cache so Add/Promote
	// admission observes one lock-consistent view of active requirements and
	// member identity evidence.
	requiredCapabilities     []uint32
	capabilityPolicyProvider func() (*commonpb.CapabilityState, error)
	// started gates transport / service-pool wiring. Until Start fires
	// (OnStart hook, after the local Raft gRPC server is listening),
	// Set / Remove / ReplaceRoutes mutate only the cache — the
	// transport side effect is deferred. Wiring at construction time
	// can probe remote pods before they are listening: in
	// --tls-mode=optional, pool.AddPeer probes the peer's TLS handshake
	// and returns an error if the peer isn't up. Deferring the initial
	// wire to Start avoids unnecessary probes: Start fires only after
	// the local Raft server is up, by which point the peer pods have
	// had a chance to listen. Failed probes retain the endpoint and
	// Raft retry owner. Runtime Set / Remove (from finishReady, long
	// after Start) wire inline as before.
	started bool
}

// NoopClusterPolicyProvider is an explicit dependency for isolated membership
// users that do not have a durable CapabilityState row (for example unit
// tests). Production bootstrap injects the Pebble-backed provider.
func NoopClusterPolicyProvider() (*commonpb.CapabilityState, error) { return nil, nil }

func NewMembership(removed RemovalRegistry, transport Transport, pool Pool, selfNodeID uint64, selfInstanceID []byte, logger logging.Logger, policyProvider func() (*commonpb.CapabilityState, error)) (*Membership, error) {
	if policyProvider == nil {
		return nil, errors.New("cluster policy provider is required")
	}
	if err := ValidateInstanceID(selfInstanceID); err != nil {
		return nil, fmt.Errorf("invalid self identity: %w", err)
	}

	return &Membership{
		removed:                  removed,
		transport:                transport,
		pool:                     pool,
		selfNodeID:               selfNodeID,
		logger:                   logger,
		capabilityPolicyProvider: policyProvider,
		addresses:                make(map[uint64]ConfChangeContext),
	}, nil
}

// Start wires every peer currently in the cache into the transport +
// service pool. Called from an fx OnStart hook that fires AFTER the
// local Raft gRPC server is listening, so remote pods have had a chance
// to listen too, avoiding unnecessary --tls-mode=optional probe failures.
// Failed probes retain the registered endpoint; the Raft transport keeps
// its retry owner, while service-pool consumers retry through registration.
//
// After Start returns, subsequent Set / Remove / ReplaceRoutes
// calls wire the transport inline. Start is idempotent — a second call is a
// plain re-wire of the current cache (AddPeer is a no-op for a healthy peer at
// the same address and retries a closed pooled connection).
func (m *Membership) Start() {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.started = true

	for nodeID, addr := range m.addresses {
		m.wireAdd(nodeID, addr.RaftAddress, addr.ServiceAddress)
	}
}

// wireAdd pushes or refreshes a peer in the transport + service pool. For an
// existing peer, DefaultTransport.AddPeer updates the pooled connection address
// through ConnectionPool.AddPeer while preserving the peer's existing send loop
// and queued messages. This means wireAdd is safe to call without a preceding
// wireRemove even when the Raft address changes: the retry owner survives a
// transient optional-TLS probe failure. Self is skipped because a node never
// dials itself. Deferred to Start when invoked before the local Raft gRPC server
// is listening (see the started field's comment).
//
// Caller must hold m.mu — wire mutations must stay in lockstep with
// the cache to avoid drift under concurrent route replacement / finishReady.
func (m *Membership) wireAdd(nodeID uint64, raftAddr, serviceAddr string) {
	if nodeID == m.selfNodeID || !m.started {
		return
	}

	m.transport.AddPeer(nodeID, raftAddr)

	if err := m.pool.AddPeer(nodeID, serviceAddr); err != nil {
		m.logger.WithFields(map[string]any{
			"peer_id": nodeID,
			"error":   err,
		}).Errorf("Failed to add peer to service pool")
	}
}

// wireRemove removes a peer from the transport + service pool. Self is
// skipped (would not be there). context.Background is fine: the
// transport's RemovePeer is internal bookkeeping, not a network call.
// Deferred to Start when invoked before the local Raft gRPC server is
// listening (though a remove before Start is a corner case — the peer
// wasn't wired in the first place, so this becomes a no-op either way).
//
// Caller must hold m.mu.
func (m *Membership) wireRemove(nodeID uint64) {
	if nodeID == m.selfNodeID || !m.started {
		return
	}

	m.transport.RemovePeer(context.Background(), nodeID)

	if err := m.pool.RemovePeer(nodeID); err != nil {
		m.logger.WithFields(map[string]any{
			"peer_id": nodeID,
			"error":   err,
		}).Errorf("Failed to remove peer from service pool")
	}
}

// WithPeerAddresses calls fn with the current peer address map while holding
// the read lock, preventing a concurrent route replacement from
// modifying the cache between successive reads. Callers on the orchestrate
// goroutine use this to capture a consistent snapshot of both the Raft rawNode
// state and the membership addresses: since rawNode is only written by the
// orchestrate goroutine, calling rawNode.Status() inside fn observes a view
// that is stable with respect to the locked address map.
func (m *Membership) WithPeerAddresses(fn func(map[uint64]ConfChangeContext) error) error {
	m.mu.RLock()
	defer m.mu.RUnlock()

	return fn(m.addresses)
}

// PeerAddresses returns a defensive copy of the current cache.
func (m *Membership) PeerAddresses() map[uint64]ConfChangeContext {
	m.mu.RLock()
	defer m.mu.RUnlock()

	cp := make(map[uint64]ConfChangeContext, len(m.addresses))
	for nodeID, peer := range m.addresses {
		peer.InstanceID = bytes.Clone(peer.InstanceID)
		cp[nodeID] = peer
	}

	return cp
}

// SnapshotDonorCandidates returns the current members that can be tried as
// snapshot donors, excluding this node and keeping the order deterministic.
// The cache is read under the same lock used by Rehydrate and membership
// updates, so each recovery attempt observes one consistent membership view.
func (m *Membership) SnapshotDonorCandidates() []uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()

	candidates := make([]uint64, 0, len(m.addresses))
	for nodeID := range m.addresses {
		if nodeID != m.selfNodeID {
			candidates = append(candidates, nodeID)
		}
	}
	slices.Sort(candidates)

	return candidates
}

// SetCapabilityGate publishes the committed activation gate used by
// membership transitions. The required IDs are copied and must be canonical.
func (m *Membership) SetCapabilityGate(required []uint32) error {
	if err := ValidateCapabilities(required); err != nil {
		return err
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	m.requiredCapabilities = append([]uint32(nil), required...)

	return nil
}

// CapabilityGate returns the current committed activation gate.
func (m *Membership) CapabilityGate() (required []uint32) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	return append([]uint32(nil), m.requiredCapabilities...)
}

// ValidateTransitionEvidence checks a registration context against the latest
// locally published gate. The FSM write path revalidates the same evidence
// against committed capability state, closing races with activation apply.
func (m *Membership) ValidateTransitionEvidence(ctx *ConfChangeContext) error {
	m.mu.RLock()
	required := append([]uint32(nil), m.requiredCapabilities...)
	provider := m.capabilityPolicyProvider
	m.mu.RUnlock()

	// Read the durable capability state at the admission boundary as well as the
	// published cache.  The cache is updated immediately after the Pebble
	// commit; consulting the provider closes the small window where a newly
	// activated capability is durable but the in-memory gate has not caught up
	// yet.  In that window, a proposal must be checked against the stricter,
	// committed policy rather than admitted optimistically.
	if provider != nil {
		policy, err := provider()
		if err != nil {
			return fmt.Errorf("reading committed cluster policy: %w", err)
		}
		if policy != nil {
			required = required[:0]
			for _, activation := range policy.GetActivations() {
				if activation != nil && activation.GetActive() {
					required = append(required, activation.GetId())
				}
			}
		}
	}

	return ValidateCapabilityEvidence(ctx, required)
}

// GetInstanceID returns the peer's 16-byte identity UUID from the in-memory
// cache, and ok=true when the peer is currently known. Returns (nil, false)
// when the peer is not in the cache. Removal and promotion treat a missing
// row for a configured member as an invariant failure.
//
// Used by Node.RemoveNode to pack the target's identity into the
// ConfChange context before proposing, so each node can persist the same retirement fence with the commit.
func (m *Membership) GetInstanceID(nodeID uint64) ([]byte, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	addr, ok := m.addresses[nodeID]
	if !ok {
		return nil, false
	}

	return bytes.Clone(addr.InstanceID), true
}

// Set installs a committed registration and wires its endpoints before the next Raft tick.
func (m *Membership) Set(nodeID uint64, raftAddr, serviceAddr string, instanceID []byte, capabilityIDs []uint32) error {
	if err := ValidateInstanceID(instanceID); err != nil {
		return fmt.Errorf("setting peer %d: %w", nodeID, err)
	}
	if err := ValidateCapabilities(capabilityIDs); err != nil {
		return fmt.Errorf("setting peer %d: %w", nodeID, err)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	m.addresses[nodeID] = ConfChangeContext{
		RaftAddress:    raftAddr,
		ServiceAddress: serviceAddr,
		InstanceID:     bytes.Clone(instanceID),
		Capabilities:   append([]uint32(nil), capabilityIDs...),
	}

	m.wireAdd(nodeID, raftAddr, serviceAddr)

	return nil
}

// Remove unwires a peer removed from the live Raft configuration.
func (m *Membership) Remove(nodeID uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()

	delete(m.addresses, nodeID)

	m.wireRemove(nodeID)
}

// IsRemoved reports whether the given incarnation was durably retired.
func (m *Membership) IsRemoved(nodeID uint64, instanceID []byte) (bool, error) {
	if m.removed == nil {
		return false, ValidateInstanceID(instanceID)
	}

	return m.removed.IsRemoved(nodeID, instanceID)
}

// ReplaceRoutes publishes a complete WAL directory and reconciles the transport
// and service pool under the same lock.
func (m *Membership) ReplaceRoutes(fresh map[uint64]ConfChangeContext) error {
	for id, route := range fresh {
		if err := ValidateInstanceID(route.InstanceID); err != nil {
			return fmt.Errorf("invalid identity for peer %d: %w", id, err)
		}
		if err := ValidateCapabilities(route.Capabilities); err != nil {
			return fmt.Errorf("invalid capabilities for peer %d: %w", id, err)
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	old := m.addresses
	m.addresses = fresh

	// Preserve the send loop and retry owner across endpoint changes for
	// the same incarnation. A replacement incarnation gets a new loop.
	for nodeID, addr := range fresh {
		oldAddr, existed := old[nodeID]
		if existed && oldAddr.Equal(addr) {
			continue
		}

		if existed && !bytes.Equal(oldAddr.InstanceID, addr.InstanceID) {
			m.wireRemove(nodeID)
		}

		m.wireAdd(nodeID, addr.RaftAddress, addr.ServiceAddress)
	}

	for nodeID := range old {
		if _, kept := fresh[nodeID]; !kept {
			m.wireRemove(nodeID)
		}
	}

	m.logger.WithFields(map[string]any{
		"peerCount": len(fresh),
	}).Infof("Installed Raft peer routes")

	return nil
}

// OnSnapshotInstalled checks capability policy after installing the business checkpoint.
func (m *Membership) OnSnapshotInstalled() {
	// The checkpoint and spool replay may have introduced a policy that this
	// binary cannot execute. Stop before accepting any further Raft entries.
	m.mu.RLock()
	provider := m.capabilityPolicyProvider
	m.mu.RUnlock()
	policy, err := provider()
	if err != nil {
		panic(fmt.Errorf("reading cluster policy after snapshot install: %w", err))
	}
	if err := capabilities.ValidateSupportedActive(policy, capabilities.SupportedIDs()); err != nil {
		panic(fmt.Errorf("snapshot requires unsupported capability: %w", err))
	}
}

// ValidateConfChange verifies identity and capability evidence against the
// policy at this entry's position in the FSM batch.
func (m *Membership) ValidateConfChange(entry *raftpb.Entry, effectivePolicy ...*commonpb.CapabilityState) error {
	if len(effectivePolicy) > 1 {
		return errors.New("at most one effective policy may be supplied")
	}
	if len(effectivePolicy) == 1 {
		return m.validateConfChange(entry, effectivePolicy[0], true)
	}

	return m.validateConfChange(entry, nil, false)
}

func (m *Membership) validateConfChange(entry *raftpb.Entry, effectivePolicy *commonpb.CapabilityState, hasEffectivePolicy bool) error {
	cc, ok, err := UnmarshalConfChangeV2(entry)
	if err != nil {
		return fmt.Errorf("decoding ConfChange entry: %w", err)
	}

	if !ok {
		return nil
	}
	if err := ValidateConfChangeIdentities(cc); err != nil {
		return err
	}

	validateRegistration := func(nodeID uint64, ctx *ConfChangeContext) error {
		if err := ValidateCapabilities(ctx.Capabilities); err != nil {
			return fmt.Errorf("invalid capability evidence for peer %d: %w", nodeID, err)
		}
		policy := effectivePolicy
		if !hasEffectivePolicy {
			m.mu.RLock()
			provider := m.capabilityPolicyProvider
			m.mu.RUnlock()
			if provider != nil {
				var err error
				policy, err = provider()
				if err != nil {
					return fmt.Errorf("reading committed cluster policy for peer %d: %w", nodeID, err)
				}
			}
		}
		if policy != nil || hasEffectivePolicy {
			required := make([]uint32, 0)
			if policy != nil {
				required = make([]uint32, 0, len(policy.GetActivations()))
				for _, activation := range policy.GetActivations() {
					if activation != nil && activation.GetActive() {
						required = append(required, activation.GetId())
					}
				}
			}
			slices.Sort(required)
			if err := ValidateCapabilityEvidence(ctx, required); err != nil {
				return fmt.Errorf("invalid capability evidence for peer %d: %w", nodeID, err)
			}
		}

		return nil
	}

	return WalkConfChangeContexts(cc, func(t raftpb.ConfChangeType, nodeID uint64, ctx *ConfChangeContext) error {
		switch t {
		case raftpb.ConfChangeAddNode, raftpb.ConfChangeAddLearnerNode, raftpb.ConfChangeUpdateNode:
			return validateRegistration(nodeID, ctx)
		}

		return nil
	})
}
