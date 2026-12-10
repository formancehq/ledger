package membership

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"sync"

	"go.etcd.io/raft/v3/raftpb"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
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

// Membership owns the cluster's peer-address state in two views kept in
// lockstep: the durable Pebble rows under [ZoneClusterPersistent][SubGlobPeers] and
// the in-memory cache the transport consults on every Raft tick. All
// mutators below go through this type — writing the Pebble key directly
// or mutating the cache from outside is a bug.
//
// Three mutator classes:
//
//   - FSM apply (Pebble only, through the FSM's session, atomic with
//     the surrounding business writes): every EntryConfChange* in
//     PrepareEntries fires WriteConfChange. NO cache or transport
//     mutation here — the FSM hot path must stay deterministic and
//     free of network side effects, and Pebble must be the only place
//     that mutates synchronously with the batch.
//
//   - finishReady (cache + transport, after Raft commit observation): the Node
//     updates the cache and wires the transport / service pool before the next
//     Raft tick, then submits the committed entries for asynchronous FSM apply.
//     Use Set / Remove. Pebble can briefly retain the previous row until that
//     apply batch commits; committed-WAL replay plus Rehydrate repairs the gap
//     after a crash.
//
//   - Lifecycle paths that bypass the FSM (cache + Pebble, own
//     session): bootstrap's initial-peer persistence in
//     PersistInitialPeers, and Node.ForceRemoveNode via Unregister.
type Membership struct {
	store           *PeerStore
	transport       Transport
	pool            Pool
	selfNodeID      uint64
	selfRaftAddr    string
	selfServiceAddr string
	servicePort     int
	selfInstanceID  []byte
	logger          logging.Logger

	mu        sync.RWMutex
	addresses map[uint64]ConfChangeContext
	// capabilityGate is updated from the committed ClusterPolicy projection.
	// It is intentionally kept beside the membership cache so Add/Promote
	// admission observes one lock-consistent view of active requirements and
	// member identity evidence.
	requiredCapabilities     []uint32
	capabilityPolicyProvider func() (*commonpb.ClusterPolicy, error)
	// started gates transport / service-pool wiring. Until Start fires
	// (OnStart hook, after the local Raft gRPC server is listening),
	// Set / Remove / Register / Rehydrate mutate only the cache — the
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

// InitialPeer is one identity and address to persist before the first Raft
// ConfState snapshot. Self is identified by Membership.selfNodeID.
type InitialPeer struct {
	NodeID         uint64
	RaftAddress    string
	ServiceAddress string
	InstanceID     []byte
	Capabilities   []uint32
}

// RegisterInitialPeers persists the complete initial directory in one synced
// Pebble batch before the WAL can record its ConfState. Cache and transport
// updates follow the durable commit, as with Register.
func (m *Membership) RegisterInitialPeers(peers []InitialPeer) error {
	session := m.store.OpenWriteSession()
	for i := range peers {
		peer := &peers[i]
		if peer.NodeID == m.selfNodeID {
			retained, err := m.store.localCapabilities(peer.NodeID, peer.InstanceID, peer.Capabilities)
			if err != nil {
				_ = session.Cancel()

				return fmt.Errorf("persisting initial self: %w", err)
			}
			peer.Capabilities = retained
		} else if len(peer.Capabilities) == 0 {
			if existing, ok := m.PeerAddresses()[peer.NodeID]; ok && bytes.Equal(existing.InstanceID, peer.InstanceID) {
				peer.Capabilities = existing.Capabilities
			}
		}
		if err := m.store.PutInSession(session, peer.NodeID, peer.RaftAddress, peer.ServiceAddress, peer.InstanceID, peer.Capabilities); err != nil {
			_ = session.Cancel()

			return fmt.Errorf("persisting initial peer %d: %w", peer.NodeID, err)
		}
	}
	if err := session.CommitSync(); err != nil {
		return fmt.Errorf("committing initial peers: %w", err)
	}
	for _, peer := range peers {
		if err := m.Set(peer.NodeID, peer.RaftAddress, peer.ServiceAddress, peer.InstanceID, peer.Capabilities); err != nil {
			return fmt.Errorf("setting initial peer %d: %w", peer.NodeID, err)
		}
	}

	return nil
}

// NewMembership loads the in-memory cache from Pebble. The transport +
// service pool are NOT wired here — see the started field's comment.
// self is skipped from transport / pool wiring — a node never dials
// itself — but its raft + service addresses are kept on the Membership
// so OnSnapshotInstalled can re-upsert the local row whenever a leader
// checkpoint overwrites it with a stale value.
//
// Failure to read the peer rows is fatal: without them the node would
// boot with an empty cache while the WAL ConfState still claims the
// cluster has voters.
// NoopClusterPolicyProvider is an explicit dependency for isolated membership
// users that do not have a durable ClusterPolicy projection (for example unit
// tests). Production bootstrap injects the Pebble-backed provider.
func NoopClusterPolicyProvider() (*commonpb.ClusterPolicy, error) { return nil, nil }

func NewMembership(store *PeerStore, transport Transport, pool Pool, selfNodeID uint64, selfRaftAddr, selfServiceAddr string, selfInstanceID []byte, logger logging.Logger, policyProvider func() (*commonpb.ClusterPolicy, error)) (*Membership, error) {
	return newMembership(store, transport, pool, selfNodeID, selfRaftAddr, selfServiceAddr, 0, selfInstanceID, logger, policyProvider)
}

// NewMembershipWithServicePort is the production constructor for clusters
// that use a dedicated peer service port. Legacy membership rows are migrated
// by Rehydrate after WAL replay or snapshot installation, then explicit peer
// service ports are preserved on every reload.
func NewMembershipWithServicePort(store *PeerStore, transport Transport, pool Pool, selfNodeID uint64, selfRaftAddr, selfServiceAddr string, servicePort int, selfInstanceID []byte, logger logging.Logger, policyProvider func() (*commonpb.ClusterPolicy, error)) (*Membership, error) {
	return newMembership(store, transport, pool, selfNodeID, selfRaftAddr, selfServiceAddr, servicePort, selfInstanceID, logger, policyProvider)
}

func newMembership(store *PeerStore, transport Transport, pool Pool, selfNodeID uint64, selfRaftAddr, selfServiceAddr string, servicePort int, selfInstanceID []byte, logger logging.Logger, policyProvider func() (*commonpb.ClusterPolicy, error)) (*Membership, error) {
	if policyProvider == nil {
		return nil, errors.New("cluster policy provider is required")
	}
	if err := ValidateInstanceID(selfInstanceID); err != nil {
		return nil, fmt.Errorf("invalid self identity: %w", err)
	}
	addresses, err := store.LoadAll()
	if err != nil {
		return nil, fmt.Errorf("loading peers from pebble: %w", err)
	}
	// TODO(rc.6): remove this in-memory legacy normalization once every
	// supported rc.4 store has crossed the rc.5 membership migration.
	// NewNode can start from this cache without calling Rehydrate when its
	// store is out of sync, so the peer pool must never be wired to a legacy
	// public service port during that window.
	if servicePort != 0 {
		revision, err := store.membershipFormatRevision()
		if err != nil {
			return nil, fmt.Errorf("reading membership format: %w", err)
		}
		if revision < membershipFormatRevisionPeerPort {
			addresses, err = normalizeLegacyServiceAddresses(addresses, servicePort, selfNodeID, selfServiceAddr)
			if err != nil {
				return nil, err
			}
		}
	}
	logger.WithFields(map[string]any{
		"peerCount": len(addresses),
	}).Infof("Loaded cluster membership from Pebble")

	return &Membership{
		store:                    store,
		transport:                transport,
		pool:                     pool,
		selfNodeID:               selfNodeID,
		selfRaftAddr:             selfRaftAddr,
		selfServiceAddr:          selfServiceAddr,
		servicePort:              servicePort,
		selfInstanceID:           bytes.Clone(selfInstanceID),
		logger:                   logger,
		capabilityPolicyProvider: policyProvider,
		addresses:                addresses,
	}, nil
}

func normalizeLegacyServiceAddresses(addresses map[uint64]ConfChangeContext, servicePort int, selfNodeID uint64, selfServiceAddr string) (map[uint64]ConfChangeContext, error) {
	// The supported rc.4 → rc.5 upgrade uses one Operator-managed StatefulSet
	// template, so every member has the same peer service port. Manually
	// configured per-node ports are outside this RC migration contract.
	if servicePort == 0 {
		return addresses, nil
	}
	normalized := make(map[uint64]ConfChangeContext, len(addresses))

	for nodeID, addr := range addresses {
		if nodeID == selfNodeID && addr.ServiceAddress == selfServiceAddr {
			normalized[nodeID] = addr

			continue
		}
		host, _, err := net.SplitHostPort(addr.ServiceAddress)
		if err != nil {
			return nil, fmt.Errorf("invalid legacy service address for peer %d: %w", nodeID, err)
		}

		addr.ServiceAddress = net.JoinHostPort(host, strconv.Itoa(servicePort))
		normalized[nodeID] = addr
	}

	return normalized, nil
}

// Start wires every peer currently in the cache into the transport +
// service pool. Called from an fx OnStart hook that fires AFTER the
// local Raft gRPC server is listening, so remote pods have had a chance
// to listen too, avoiding unnecessary --tls-mode=optional probe failures.
// Failed probes retain the registered endpoint; the Raft transport keeps
// its retry owner, while service-pool consumers retry through registration.
//
// After Start returns, subsequent Set / Remove / Register / Rehydrate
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
// the cache to avoid drift under concurrent Rehydrate / finishReady.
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
// the read lock, preventing a concurrent Rehydrate / OnSnapshotInstalled from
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
// against the committed policy, which closes races with policy application.
func (m *Membership) ValidateTransitionEvidence(ctx *ConfChangeContext) error {
	m.mu.RLock()
	required := append([]uint32(nil), m.requiredCapabilities...)
	provider := m.capabilityPolicyProvider
	m.mu.RUnlock()

	// Read the durable policy at the admission boundary as well as the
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
			for _, activation := range policy.GetCapabilityActivations() {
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
// ConfChange context before proposing, so every node's FSM apply lands the
// same RemovedMemberEntry atomically with the peer row delete.
func (m *Membership) GetInstanceID(nodeID uint64) ([]byte, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	addr, ok := m.addresses[nodeID]
	if !ok {
		return nil, false
	}

	return bytes.Clone(addr.InstanceID), true
}

// Set upserts a peer in the cache AND wires it into the transport +
// service pool so the Raft transport / client RPCs can reach it on the
// next tick. Used from finishReady once a ConfChange has been observed
// committed, before the matching entry is submitted for asynchronous FSM
// apply. The Pebble row may therefore lag this cache briefly; WAL replay and
// Rehydrate restore it if the process exits before local durable apply.
//
// Cache mutation and transport wiring both happen inside the lock so
// they stay in lockstep with a concurrent Rehydrate. See Rehydrate's
// locking note.
// Set upserts a peer and persists its capability evidence in the
// in-memory registration. The FSM write path stores the same fields in the
// durable PeerAddress row, while finishReady uses this method to keep the
// transport cache and evidence synchronized before resolving the proposal.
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

// Remove deletes a peer from the cache AND from the transport + service pool
// after Raft commit observation. Pebble may still contain the row until the
// asynchronous FSM batch applies its deletion.
//
// Cache mutation and transport wiring both happen inside the lock —
// see Set / Rehydrate.
func (m *Membership) Remove(nodeID uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()

	delete(m.addresses, nodeID)

	m.wireRemove(nodeID)
}

// Register writes a peer through Pebble (own session) AND the cache, in
// lockstep. Used by lifecycle paths that bypass the FSM: bootstrap
// initial-peer persistence, self refresh, and ForceRemoveNode's dual
// Unregister operation. instanceID is always the peer's 16-byte WAL/PVC
// identity. Identity-less membership rows are rejected rather than persisted
// as a partial member. capabilityIDs carries the peer's capability evidence.
// Self routing refreshes can only retain or remove previously persisted IDs;
// support additions must arrive through a committed ConfChange.
func (m *Membership) Register(nodeID uint64, raftAddr, serviceAddr string, instanceID []byte, capabilityIDs []uint32) error {
	// A restart refreshes the local addresses. Preserve evidence for another
	// peer when no new proof is available, but never preserve self evidence:
	// an empty self list is the binary's real list after a downgrade.
	if len(capabilityIDs) == 0 && nodeID != m.selfNodeID {
		if existing, ok := m.PeerAddresses()[nodeID]; ok && bytes.Equal(existing.InstanceID, instanceID) {
			capabilityIDs = existing.Capabilities
		}
	}
	var err error
	if nodeID == m.selfNodeID {
		capabilityIDs, err = m.store.PutLocal(nodeID, raftAddr, serviceAddr, instanceID, capabilityIDs)
	} else {
		err = m.store.Put(nodeID, raftAddr, serviceAddr, instanceID, capabilityIDs)
	}
	if err != nil {
		return fmt.Errorf("persisting peer %d: %w", nodeID, err)
	}

	if err := m.Set(nodeID, raftAddr, serviceAddr, instanceID, capabilityIDs); err != nil {
		return err
	}

	return nil
}

// Unregister is the dual of Register: Pebble delete + cache delete.
// Pebble first so a crash between the two leaves a state the next boot
// can heal from (LoadAll won't see the deleted peer).
func (m *Membership) Unregister(nodeID uint64) error {
	if err := m.store.Delete(nodeID); err != nil {
		return fmt.Errorf("removing peer %d from pebble: %w", nodeID, err)
	}

	m.Remove(nodeID)

	return nil
}

// UnregisterAndBlacklist removes a peer AND persists a RemovedMemberEntry
// for (nodeID, instanceID) in the same Pebble transaction. Used by
// ForceRemoveNode so a still-alive removed pod cannot silently rejoin and
// be auto-promoted (EN-1045).
//
// The two writes commit atomically inside a single dal.WriteSession — the
// closest we can get given WAL and Pebble are independent stores (see
// docs/technical/architecture/subsystems/consensus/removed-member-registry.md).
// Followers converge via the next snapshot they receive.
//
// removedAt is stamped by the leader with wall-clock time; this path runs
// outside the FSM apply hot path and is therefore free to use time (unlike
// the consensus path which is deterministic-only).
func (m *Membership) UnregisterAndBlacklist(nodeID uint64, instanceID []byte, removedAt uint64) error {
	if err := ValidateInstanceID(instanceID); err != nil {
		return fmt.Errorf("UnregisterAndBlacklist: %w", err)
	}

	return m.unregisterAndBlacklist(nodeID, instanceID, removedAt, false)
}

// CompleteForceRemove atomically consumes the durable intent with the peer deletion and tombstone.
func (m *Membership) CompleteForceRemove(nodeID uint64, instanceID []byte, removedAt uint64) error {
	if err := ValidateInstanceID(instanceID); err != nil {
		return err
	}
	intent, err := m.store.ReadForceRemoveIntent()
	if err != nil {
		return err
	}
	if intent == nil || intent.NodeID != nodeID || !bytes.Equal(intent.InstanceID, instanceID) || intent.RemovedAt != removedAt {
		return errors.New("force-remove intent does not match removed member")
	}

	return m.unregisterAndBlacklist(nodeID, instanceID, removedAt, true)
}

func (m *Membership) unregisterAndBlacklist(nodeID uint64, instanceID []byte, removedAt uint64, consumeIntent bool) error {
	session := m.store.OpenWriteSession()

	if err := m.store.DeleteInSession(session, nodeID); err != nil {
		_ = session.Cancel()

		return fmt.Errorf("deleting peer %d in force-remove batch: %w", nodeID, err)
	}

	if err := m.store.MarkRemoved(session, &raftcmdpb.RemovedMemberEntry{
		NodeId:     nodeID,
		InstanceId: instanceID,
		RemovedAt:  removedAt,
		Reason:     removedReasonForce,
	}); err != nil {
		_ = session.Cancel()

		return fmt.Errorf("writing blacklist entry in force-remove batch: %w", err)
	}

	if consumeIntent {
		if err := session.DeleteKey(forceRemoveIntentKey); err != nil {
			_ = session.Cancel()

			return fmt.Errorf("deleting force-remove intent in batch: %w", err)
		}
	}
	// Force-remove bypasses Raft apply, so neither its peer deletion nor its
	// tombstone can be reconstructed from the WAL after an abrupt exit.
	if err := session.CommitSync(); err != nil {
		return fmt.Errorf("commit force-remove batch: %w", err)
	}

	m.Remove(nodeID)

	return nil
}

// IsRemoved reports whether a tombstone exists for (nodeID, instanceID).
// Thin passthrough to PeerStore.IsRemoved kept on Membership so callers
// depend on a single membership surface.
func (m *Membership) IsRemoved(nodeID uint64, instanceID []byte) (bool, error) {
	return m.store.IsRemoved(nodeID, instanceID)
}

// PeerStore exposes the underlying store — admin RPCs use it for the
// list-removed / forget-removed paths. Prefer IsRemoved /
// UnregisterAndBlacklist on Membership for the common paths.
func (m *Membership) PeerStore() *PeerStore {
	return m.store
}

// ReconcileAgainstConfState drops every peer (Pebble + cache +
// transport + pool) whose NodeID is not in the supplied ConfState.
// Called by NewNode at boot once the durable ConfState is known, so
// that stale Pebble rows left over by an interrupted ForceRemoveNode
// (or carried in from a restored backup) cannot resurrect into the
// transport as peers that the authoritative ConfState no longer contains.
func (m *Membership) ReconcileAgainstConfState(cs *raftpb.ConfState) error {
	m.mu.RLock()
	stale := make([]uint64, 0)

	for nodeID := range m.addresses {
		if confStateContains(cs, nodeID) || nodeID == m.selfNodeID {
			continue
		}

		stale = append(stale, nodeID)
	}
	m.mu.RUnlock()

	for _, nodeID := range stale {
		m.logger.WithFields(map[string]any{
			"peer_id": nodeID,
		}).Infof("Dropping stale peer not present in ConfState")

		if err := m.Unregister(nodeID); err != nil {
			return fmt.Errorf("reconciling stale peer %d: %w", nodeID, err)
		}
	}

	return nil
}

// DropRemovedPeersAbsentFrom deletes the Pebble peer rows of removed nodes
// that cs does not contain. NewNode calls it after WAL replay and before
// Rehydrate: replay can rewrite the row of a force-removed node through FSM
// apply, for example a refresh that committed after the removal, and
// Rehydrate would otherwise load it into the cache and transport.
// replayedAdditions holds the nodes an AddNode or AddLearnerNode of the
// replayed entries registered.
//
// A row absent from cs is dropped when its exact (nodeID, instanceID)
// identity has a removal tombstone, or when its node has a tombstone for
// another identity and no replayed entry added it. The second case is a late
// refresh that changed the instance ID: the tombstone names the identity at
// removal time, the refresh rewrote the row with its new one.
//
// Other rows are kept. A crash after the WAL commit was durable but before the
// new ConfState was persisted lets replay write a committed addition that cs
// does not contain yet, even for a node removed earlier under another
// identity; that row is not stale. Replay does not apply that addition to
// Raft, so recovering its ConfState is outside this cleanup.
func (m *Membership) DropRemovedPeersAbsentFrom(cs *raftpb.ConfState, replayedAdditions map[uint64]struct{}) error {
	stored, err := m.store.LoadAll()
	if err != nil {
		return fmt.Errorf("loading peers from pebble: %w", err)
	}

	stale := make([]uint64, 0)
	for nodeID, row := range stored {
		if confStateContains(cs, nodeID) || nodeID == m.selfNodeID {
			continue
		}
		removed, err := m.store.IsRemoved(nodeID, row.InstanceID)
		if err != nil {
			return fmt.Errorf("checking removal of peer %d: %w", nodeID, err)
		}
		if !removed {
			if _, added := replayedAdditions[nodeID]; !added {
				removed, err = m.store.AnyRemovedForNodeID(nodeID)
				if err != nil {
					return fmt.Errorf("checking removal of node %d: %w", nodeID, err)
				}
			}
		}
		if removed {
			stale = append(stale, nodeID)
		}
	}
	slices.Sort(stale)

	for _, nodeID := range stale {
		m.logger.WithFields(map[string]any{
			"peer_id": nodeID,
		}).Infof("Dropping replayed peer row of a removed member")

		if err := m.Unregister(nodeID); err != nil {
			return fmt.Errorf("dropping removed peer %d: %w", nodeID, err)
		}
	}

	return nil
}

// confStateContains reports whether nodeID appears in the ConfState's
// Voters or Learners list.
func confStateContains(cs *raftpb.ConfState, nodeID uint64) bool {
	if cs == nil {
		return false
	}

	return slices.Contains(cs.GetVoters(), nodeID) || slices.Contains(cs.GetLearners(), nodeID)
}

// Rehydrate re-reads the peer rows from Pebble, computes the diff
// against the in-memory cache, publishes the new cache, and reconciles
// the transport + service pool to match (added peers wired in, removed peers
// wired out, address changes explicitly removed then re-added across both
// wiring abstractions). Pebble is considered authoritative — this method does
// NOT touch self; callers
// that need to force the local self row write it through Register or
// the store directly before invoking Rehydrate.
//
// Two call sites:
//
//   - NewNode, after Applier.RecoverAndReplay: WAL replay applied
//     ConfChange entries to Pebble through WriteConfChange (FSM hot
//     path), but the FSM intentionally does not touch the in-memory
//     cache — that side effect lives in finishReady, which does not
//     run during replay. Without this catch-up the recovered node
//     would dial the pre-crash peer set until the next snapshot
//     install or restart.
//
//   - OnSnapshotInstalled: a leader checkpoint restore has just
//     overwritten Pebble; reload to match.
//
// Locking: cache mutation AND transport/pool wiring both happen inside
// the write lock. Releasing the lock between the two would let a
// concurrent finishReady Set/Remove slip in and observe an inconsistent
// snapshot — e.g. Rehydrate publishes a new cache without peer X,
// unlocks, then a fresh Set(X) fires (cache re-adds X, transport wired
// in). Rehydrate's deferred wireRemove(X) would then unwire the
// transport while the cache still holds X, and the node would be
// unable to dial X until the next rehydrate. Holding the lock through
// wire calls is safe because Rehydrate only fires from lifecycle hooks — not
// the per-tick path. In optional TLS mode AddPeer may perform a bounded network
// probe while the lock is held; keeping cache publication and transport wiring
// atomic is more important than allowing concurrent membership reads during
// that lifecycle reconciliation.
func (m *Membership) Rehydrate() error {
	if err := m.store.migrateLegacyServiceAddressesFromPort(m.servicePort, m.selfNodeID, m.selfServiceAddr); err != nil {
		return fmt.Errorf("migrating membership format: %w", err)
	}

	fresh, err := m.store.LoadAll()
	if err != nil {
		return fmt.Errorf("loading peers from pebble: %w", err)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	old := m.addresses
	m.addresses = fresh

	// Rehydrate reconciles both wiring abstractions symmetrically, so an
	// address change is explicitly modelled as RemovePeer + AddPeer.
	for nodeID, addr := range fresh {
		oldAddr, existed := old[nodeID]
		if existed && oldAddr.Equal(addr) {
			continue
		}

		if existed {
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
	}).Infof("Rehydrated cluster membership from Pebble")

	return nil
}

// MarkNativeFormat records that a fresh RC.4 node writes peer addresses from
// its first registration. It runs before the initial peer rows are persisted.
func (m *Membership) MarkNativeFormat() error {
	return m.store.markNativeMembershipFormat()
}

// OnSnapshotInstalled refreshes the cache from Pebble after a leader
// checkpoint restore overwrites it AND reconciles the transport +
// service pool to match. The leader's checkpoint may carry a stale
// self row (e.g. our previous AdvertiseAddr before a pod restart with
// a new endpoint), so we first overwrite the self row in Pebble with
// the locally-known truth and only then reload — that way the upcoming
// LoadAll already returns the correct self and the next checkpoint we
// serve carries the fresh address. Wired on Applier; runs synchronously
// inside the maintenance task so the next Raft tick already sees the
// up-to-date cache + transport.
//
// Transient read failures are logged but not fatal: state stays at its
// pre-restore values and the next leadership/restart resyncs. An invalid
// persisted member identity is not transient and panics: continuing after a
// checkpoint introduced an identity-less configured member would violate the
// cluster's removal/admission contract.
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

	// Force-write the locally-authoritative self row to Pebble BEFORE
	// the reload, so LoadAll pulls our address rather than the leader's
	// potentially-stale view and the next checkpoint we serve is
	// already correct.
	//
	// A self-Put failure is logged but does NOT short-circuit the
	// Rehydrate below: the checkpoint restore has already swapped
	// Pebble to the leader's peer set, so skipping Rehydrate would
	// leave the in-memory cache holding pre-restore peers while Pebble
	// holds the post-restore set — a durable cache-vs-Pebble
	// divergence that persists until the next leadership change.
	// Better to fall through and let Rehydrate reload from Pebble
	// (with the leader's possibly-stale self); the next OnSnapshot
	// or restart will re-attempt the self-Put.
	selfCapabilities := capabilities.IDsAsUint32(capabilities.SupportedIDs())
	if _, err := m.store.PutLocal(m.selfNodeID, m.selfRaftAddr, m.selfServiceAddr, m.selfInstanceID, selfCapabilities); err != nil {
		m.logger.WithFields(map[string]any{
			"error": err,
		}).Errorf("Refreshing self in Pebble before snapshot reload failed; next checkpoint we serve may carry a stale self address")
	}

	if err := m.Rehydrate(); err != nil {
		if _, ok := errors.AsType[*invalidPeerIdentityError](err); ok {
			panic(fmt.Errorf("invariant: snapshot installed invalid cluster membership: %w", err))
		}

		m.logger.WithFields(map[string]any{
			"error": err,
		}).Errorf("Reloading peers from Pebble after snapshot install failed; cache left stale")
	}
}

// WriteConfChange is the FSM ConfChange handler: invoked from
// PrepareEntries for every EntryConfChange* with the in-flight
// WriteSession. It writes ONLY to the supplied Pebble batch — no cache
// mutation, no transport/pool wiring — so the FSM hot path stays
// deterministic and free of network side effects, and the in-memory
// state cannot diverge from Pebble if the surrounding batch later
// fails to commit. Cache + transport wiring happens in Node.finishReady as soon
// as the commit is observed, before asynchronous FSM submission, via
// Membership.Set / Membership.Remove.
//
// Promotions repeat the existing peer registration, making replay independent
// of the node-local membership cache.
// WriteConfChange uses the committed policy when no effective policy is given.
// An explicit policy, including nil, is the state at this entry's position in
// the FSM batch and avoids validating against an older committed policy.
func (m *Membership) WriteConfChange(entry *raftpb.Entry, session *dal.WriteSession, effectivePolicy ...*commonpb.ClusterPolicy) error {
	if len(effectivePolicy) > 1 {
		return errors.New("at most one effective policy may be supplied")
	}
	if len(effectivePolicy) == 1 {
		return m.writeConfChange(entry, session, effectivePolicy[0], true)
	}

	return m.writeConfChange(entry, session, nil, false)
}

func (m *Membership) writeConfChange(entry *raftpb.Entry, session *dal.WriteSession, effectivePolicy *commonpb.ClusterPolicy, hasEffectivePolicy bool) error {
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

	writeRegistration := func(nodeID uint64, ctx *ConfChangeContext) error {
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
				required = make([]uint32, 0, len(policy.GetCapabilityActivations()))
				for _, activation := range policy.GetCapabilityActivations() {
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
		if err := session.SetProto(peerKey(nodeID), &raftcmdpb.PeerAddress{
			NodeId:         nodeID,
			RaftAddress:    ctx.RaftAddress,
			ServiceAddress: ctx.ServiceAddress,
			InstanceId:     ctx.InstanceID,
			Capabilities:   ctx.Capabilities,
		}); err != nil {
			return fmt.Errorf("session write peer %d: %w", nodeID, err)
		}

		return nil
	}

	return WalkConfChangeContexts(cc, func(t raftpb.ConfChangeType, nodeID uint64, ctx *ConfChangeContext) error {
		switch t {
		case raftpb.ConfChangeAddNode, raftpb.ConfChangeAddLearnerNode, raftpb.ConfChangeUpdateNode:
			return writeRegistration(nodeID, ctx)
		case raftpb.ConfChangeRemoveNode:
			if err := session.DeleteKey(peerKey(nodeID)); err != nil {
				return fmt.Errorf("session delete peer %d: %w", nodeID, err)
			}
			if err := m.store.MarkRemoved(session, &raftcmdpb.RemovedMemberEntry{
				NodeId:     nodeID,
				InstanceId: ctx.InstanceID,
				Reason:     removedReasonConsensus,
				// RemovedAt is intentionally left 0 in the consensus
				// path: FSM apply must be deterministic (invariant #2),
				// wall-clock time is off limits, and the raft entry
				// index/term are not audit-friendly timestamps. The
				// force path (leader-local, not FSM apply) stamps a
				// wall-clock microsecond timestamp.
			}); err != nil {
				return err
			}
		}

		return nil
	})
}
