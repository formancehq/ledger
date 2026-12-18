package membership

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"

	"github.com/cockroachdb/pebble/v2"

	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// PeerStore persists Raft cluster membership in Pebble under two adjacent
// slices of the ClusterPersistent zone:
//
//   - [ZoneClusterPersistent][SubGlobPeers][node_id BE 8] → raftcmdpb.PeerAddress — the
//     directory of currently-configured peers with their addresses and
//     16-byte instance UUIDs. Mutations land at ConfChange apply time
//     (hot-path write through the FSM's WriteSession); recovery reads from
//     this prefix at boot (lifecycle path, outside the FSM hot path —
//     invariant 3). EN-1413.
//
//   - [ZoneClusterPersistent][SubGlobRemovedMembers][node_id BE 8][instance_id 16] →
//     raftcmdpb.RemovedMemberEntry — tombstones written on removal so a
//     still-alive pod cannot silently rejoin and be auto-promoted.
//     Consulted by JoinAsLearner admission and checkAndPromoteLearners.
//     EN-1045.
//
// Keeping both slices on the same type lets the FSM apply of a
// ConfChangeRemoveNode land both mutations (peer row delete + tombstone
// write) in the same WriteSession, and lets ForceRemoveNode's leader-local
// path do the same in a single Pebble batch (see
// Membership.UnregisterAndBlacklist).
type PeerStore struct {
	store *dal.Store
}

type invalidPeerIdentityError struct {
	nodeID uint64
	cause  error
}

func (e *invalidPeerIdentityError) Error() string {
	return fmt.Sprintf("persisted peer %d has invalid identity: %v", e.nodeID, e.cause)
}

func (e *invalidPeerIdentityError) Unwrap() error {
	return e.cause
}

// NewPeerStore returns a PeerStore backed by the given Pebble store.
func NewPeerStore(store *dal.Store) *PeerStore {
	return &PeerStore{store: store}
}

// SyncWAL makes completed membership batches durable before Raft membership changes or admission.
func (p *PeerStore) SyncWAL() error {
	return p.store.SyncWAL()
}

// ForceRemoveIntent is leader-local recovery state for an unlogged removal.
type ForceRemoveIntent struct {
	NodeID     uint64
	InstanceID []byte
	RemovedAt  uint64
}

var forceRemoveIntentKey = []byte{dal.ZoneClusterPersistent, dal.SubGlobForceRemoveIntent}

func (p *PeerStore) ReadForceRemoveIntent() (*ForceRemoveIntent, error) {
	value, closer, err := p.store.Get(forceRemoveIntentKey)
	if errors.Is(err, pebble.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("reading force-remove intent: %w", err)
	}
	defer func() { _ = closer.Close() }()
	if len(value) != 32 {
		return nil, fmt.Errorf("invalid force-remove intent length %d", len(value))
	}
	intent := &ForceRemoveIntent{NodeID: binary.BigEndian.Uint64(value[:8]), InstanceID: bytes.Clone(value[8:24]), RemovedAt: binary.BigEndian.Uint64(value[24:])}
	if intent.NodeID == 0 {
		return nil, errors.New("invalid force-remove intent node ID")
	}
	if err := ValidateInstanceID(intent.InstanceID); err != nil {
		return nil, fmt.Errorf("invalid force-remove intent identity: %w", err)
	}

	return intent, nil
}

func (p *PeerStore) WriteForceRemoveIntent(nodeID uint64, instanceID []byte, removedAt uint64) error {
	if nodeID == 0 {
		return errors.New("invalid force-remove intent node ID")
	}
	if err := ValidateInstanceID(instanceID); err != nil {
		return err
	}
	existing, err := p.ReadForceRemoveIntent()
	if err != nil {
		return err
	}
	if existing != nil {
		return errors.New("force-remove intent already pending")
	}
	var value [32]byte
	binary.BigEndian.PutUint64(value[:8], nodeID)
	copy(value[8:24], instanceID)
	binary.BigEndian.PutUint64(value[24:], removedAt)
	session := p.store.OpenWriteSession()
	if err := session.SetBytes(forceRemoveIntentKey, value[:]); err != nil {
		_ = session.Cancel()

		return err
	}
	if err := session.Commit(); err != nil {
		return err
	}

	return p.SyncWAL()
}

func (p *PeerStore) ClearForceRemoveIntent() error {
	session := p.store.OpenWriteSession()
	if err := session.DeleteKey(forceRemoveIntentKey); err != nil {
		_ = session.Cancel()

		return err
	}
	if err := session.Commit(); err != nil {
		return err
	}

	return p.SyncWAL()
}

// ForcedRemoval identifies the incarnation that still needs a logged removal.
type ForcedRemoval struct {
	NodeID     uint64
	InstanceID []byte
}

func pendingForceRemovalKey(nodeID uint64, instanceID []byte) []byte {
	key := removedMemberKey(nodeID, instanceID)
	key[1] = dal.SubGlobPendingForceRemoval

	return key
}

func pendingForceRemovalBounds() (lo, hi []byte) {
	return []byte{dal.ZoneClusterPersistent, dal.SubGlobPendingForceRemoval},
		[]byte{dal.ZoneClusterPersistent, dal.SubGlobPendingForceRemoval + 1}
}

func pendingForceRemovalNodeBounds(nodeID uint64) (lo, hi []byte) {
	lo = make([]byte, 10)
	lo[0], lo[1] = dal.ZoneClusterPersistent, dal.SubGlobPendingForceRemoval
	binary.BigEndian.PutUint64(lo[2:], nodeID)
	if nodeID == ^uint64(0) {
		_, hi = pendingForceRemovalBounds()

		return lo, hi
	}
	hi = bytes.Clone(lo)
	binary.BigEndian.PutUint64(hi[2:], nodeID+1)

	return lo, hi
}

func (p *PeerStore) PendingForceRemovals() ([]ForcedRemoval, error) {
	lo, hi := pendingForceRemovalBounds()
	handle, err := p.store.NewDirectReadHandle()
	if err != nil {
		return nil, err
	}
	defer func() { _ = handle.Close() }()
	iter, err := handle.NewIter(&pebble.IterOptions{LowerBound: lo, UpperBound: hi})
	if err != nil {
		return nil, err
	}
	defer func() { _ = iter.Close() }()

	var pending []ForcedRemoval
	for iter.First(); iter.Valid(); iter.Next() {
		key := iter.Key()
		if len(key) != removedMemberKeyLen {
			return nil, fmt.Errorf("invariant: invalid pending force-removal key length %d", len(key))
		}
		pending = append(pending, ForcedRemoval{NodeID: binary.BigEndian.Uint64(key[2:10]), InstanceID: bytes.Clone(key[10:])})
	}

	return pending, iter.Error()
}

func (p *PeerStore) HasPendingForceRemoval(nodeID uint64, instanceID []byte) (bool, error) {
	if err := ValidateInstanceID(instanceID); err != nil {
		return false, err
	}
	handle, err := p.store.NewDirectReadHandle()
	if err != nil {
		return false, err
	}
	defer func() { _ = handle.Close() }()
	_, closer, err := handle.Get(pendingForceRemovalKey(nodeID, instanceID))
	if errors.Is(err, pebble.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}

	return true, closer.Close()
}

func (p *PeerStore) HasPendingForceRemovalForNode(nodeID uint64) (bool, error) {
	lo, hi := pendingForceRemovalNodeBounds(nodeID)
	handle, err := p.store.NewDirectReadHandle()
	if err != nil {
		return false, err
	}
	defer func() { _ = handle.Close() }()
	iter, err := handle.NewIter(&pebble.IterOptions{LowerBound: lo, UpperBound: hi})
	if err != nil {
		return false, err
	}
	defer func() { _ = iter.Close() }()

	return iter.First(), iter.Error()
}

// OpenWriteSession returns a fresh write session on the underlying Pebble
// store. Used by lifecycle paths that need to combine a peer mutation with
// another mutation atomically (see EN-1045 force-remove path).
func (p *PeerStore) OpenWriteSession() *dal.WriteSession {
	return p.store.OpenWriteSession()
}

// PutLocal refreshes routing without adding uncommitted capability evidence.
// Locally unsupported IDs may be removed conservatively; new IDs require Raft.
func (p *PeerStore) PutLocal(nodeID uint64, raftAddr, serviceAddr string, instanceID []byte, advertised []uint32) ([]uint32, error) {
	retained, err := p.localCapabilities(nodeID, instanceID, advertised)
	if err != nil {
		return nil, err
	}
	if err := p.Put(nodeID, raftAddr, serviceAddr, instanceID, retained); err != nil {
		return nil, err
	}

	return retained, nil
}

func (p *PeerStore) localCapabilities(nodeID uint64, instanceID []byte, advertised []uint32) ([]uint32, error) {
	if err := ValidateCapabilities(advertised); err != nil {
		return nil, err
	}
	existing, err := dal.ReadProto[*raftcmdpb.PeerAddress](p.store, peerKey(nodeID))
	if err != nil {
		return nil, err
	}
	var retained []uint32
	if bytes.Equal(existing.GetInstanceId(), instanceID) {
		for _, capabilityID := range advertised {
			if slices.Contains(existing.GetCapabilities(), capabilityID) {
				retained = append(retained, capabilityID)
			}
		}
	}

	return retained, nil
}

// ---------------------------------------------------------------------------
// Peer directory ([ZoneClusterPersistent][SubGlobPeers]…)
// ---------------------------------------------------------------------------

// peerKeyLen is the fixed length of a peer key:
// 1 byte zone + 1 byte sub-prefix + 8 bytes big-endian NodeID.
const peerKeyLen = 1 + 1 + 8

// peerKey builds the Pebble key for the given NodeID.
func peerKey(nodeID uint64) []byte {
	key := make([]byte, peerKeyLen)
	key[0] = dal.ZoneClusterPersistent
	key[1] = dal.SubGlobPeers
	binary.BigEndian.PutUint64(key[2:], nodeID)

	return key
}

// peerKeyRange returns the [lower, upper) bounds for an iteration that
// covers every peer entry. Upper is the next byte after SubGlobPeers so
// the half-open range exactly matches the sub-prefix.
func peerKeyRange() (lower, upper []byte) {
	return []byte{dal.ZoneClusterPersistent, dal.SubGlobPeers},
		[]byte{dal.ZoneClusterPersistent, dal.SubGlobPeers + 1}
}

// Put writes (nodeID, raftAddr, serviceAddr, instanceID) to Pebble. Called
// from lifecycle paths for self and initial-peer registration. ConfChange
// apply uses the caller's WriteSession directly. Every persisted peer must
// carry the concrete member's 16-byte WAL/PVC identity.
// Put persists a peer directory row together with the capability
// evidence bound to its concrete instance. The evidence is deliberately part
// of the same Pebble value as the identity so a crash cannot expose a peer
// with a fresh instance_id and stale capabilities.
func (p *PeerStore) Put(nodeID uint64, raftAddr, serviceAddr string, instanceID []byte, capabilities []uint32) error {
	session := p.store.OpenWriteSession()
	if err := p.PutInSession(session, nodeID, raftAddr, serviceAddr, instanceID, capabilities); err != nil {
		_ = session.Cancel()

		return err
	}

	// Lifecycle writes outside Raft apply must survive a failed later hook.
	return session.CommitSync()
}

// PutInSession stages a validated peer row in a caller-owned batch. Initial
// registrations use one synchronized commit before the WAL ConfState snapshot.
func (p *PeerStore) PutInSession(session *dal.WriteSession, nodeID uint64, raftAddr, serviceAddr string, instanceID []byte, capabilities []uint32) error {
	if err := ValidateInstanceID(instanceID); err != nil {
		return fmt.Errorf("writing peer %d: %w", nodeID, err)
	}
	if err := ValidateCapabilities(capabilities); err != nil {
		return fmt.Errorf("writing peer %d: %w", nodeID, err)
	}

	if err := session.SetProto(peerKey(nodeID), &raftcmdpb.PeerAddress{
		NodeId:         nodeID,
		RaftAddress:    raftAddr,
		ServiceAddress: serviceAddr,
		InstanceId:     instanceID,
		Capabilities:   capabilities,
	}); err != nil {
		return fmt.Errorf("writing peer %d: %w", nodeID, err)
	}

	return nil
}

// Delete removes the entry for the given NodeID. Called during startup
// reconciliation against the durable ConfState; ConfChange apply uses its
// caller-owned WriteSession instead.
func (p *PeerStore) Delete(nodeID uint64) error {
	session := p.store.OpenWriteSession()
	if err := session.DeleteKey(peerKey(nodeID)); err != nil {
		_ = session.Cancel()

		return fmt.Errorf("deleting peer %d: %w", nodeID, err)
	}

	// This startup reconciliation follows the durable ConfState. Sync the
	// deletion so a failed later startup cannot restore a stale peer row.
	return session.CommitSync()
}

// DeleteInSession removes the entry for the given NodeID using the caller's
// WriteSession. Used by lifecycle paths that need to atomically combine the
// peer delete with other writes (EN-1045 ForceRemoveNode also writes a
// RemovedMemberEntry in the same batch).
func (p *PeerStore) DeleteInSession(session *dal.WriteSession, nodeID uint64) error {
	if err := session.DeleteKey(peerKey(nodeID)); err != nil {
		return fmt.Errorf("session delete peer %d: %w", nodeID, err)
	}

	return nil
}

// LoadAll iterates every peer entry in Pebble and returns a map keyed by
// NodeID. Called from NewNode at boot to seed node.peerAddresses (lifecycle
// read, not FSM hot path).
//
// An unmarshalling error on any entry surfaces a fatal startup error: a
// corrupt peer entry is an invariant violation, and silently dropping it
// would resurrect the EN-1404 "missing bootstrap voter" failure mode.
func (p *PeerStore) LoadAll() (map[uint64]ConfChangeContext, error) {
	handle, err := p.store.NewDirectReadHandle()
	if err != nil {
		return nil, fmt.Errorf("opening read handle: %w", err)
	}
	defer func() { _ = handle.Close() }()

	lower, upper := peerKeyRange()

	iter, err := handle.NewIter(&pebble.IterOptions{
		LowerBound: lower,
		UpperBound: upper,
	})
	if err != nil {
		return nil, fmt.Errorf("creating peers iterator: %w", err)
	}
	defer func() { _ = iter.Close() }()

	out := make(map[uint64]ConfChangeContext)

	for iter.First(); iter.Valid(); iter.Next() {
		key := iter.Key()
		if len(key) != peerKeyLen {
			return nil, fmt.Errorf("invariant: peer key has unexpected length %d (want %d): %x",
				len(key), peerKeyLen, key)
		}

		pa := &raftcmdpb.PeerAddress{}
		if err := pa.UnmarshalVT(iter.Value()); err != nil {
			return nil, fmt.Errorf("invariant: unmarshalling peer at key %x: %w", key, err)
		}
		if err := ValidateInstanceID(pa.GetInstanceId()); err != nil {
			return nil, fmt.Errorf("invariant: %w", &invalidPeerIdentityError{nodeID: pa.GetNodeId(), cause: err})
		}

		out[pa.GetNodeId()] = ConfChangeContext{
			RaftAddress:    pa.GetRaftAddress(),
			ServiceAddress: pa.GetServiceAddress(),
			InstanceID:     pa.GetInstanceId(),
			Capabilities:   append([]uint32(nil), pa.GetCapabilities()...),
		}
	}

	if err := iter.Error(); err != nil {
		return nil, fmt.Errorf("iterating peers: %w", err)
	}

	return out, nil
}

// ---------------------------------------------------------------------------
// Removed-member registry ([ZoneClusterPersistent][SubGlobRemovedMembers]…)
// ---------------------------------------------------------------------------

// removedMemberKeyLen is the fixed length of a removed-member key:
// 1 byte zone + 1 byte sub-prefix + 8 bytes big-endian NodeID + 16 bytes instance UUID.
const removedMemberKeyLen = 1 + 1 + 8 + InstanceIDLen

// Reason strings for RemovedMemberEntry.Reason. Stable public values (they
// surface on the admin list-removed CLI output and cross-node audit); do
// not rename without updating docs/ops.
const (
	// removedReasonConsensus tags entries written by the consensus
	// ConfChangeRemoveNode apply path (Membership.WriteConfChange).
	removedReasonConsensus = "consensus"

	// removedReasonForce tags entries written by ForceRemoveNode's
	// leader-local Pebble batch (bypasses the log; followers converge
	// via next snapshot).
	removedReasonForce = "force"
)

// removedMemberKey builds the Pebble key for (nodeID, instanceID). Panics
// on wrong-length instanceID — an invariant violation the caller must
// catch before reaching here (instanceID is the identity we blacklist on,
// silently truncating or padding would produce wrong keys).
func removedMemberKey(nodeID uint64, instanceID []byte) []byte {
	if err := ValidateInstanceID(instanceID); err != nil {
		panic(fmt.Sprintf("removedMemberKey: %v", err))
	}

	key := make([]byte, removedMemberKeyLen)
	key[0] = dal.ZoneClusterPersistent
	key[1] = dal.SubGlobRemovedMembers
	binary.BigEndian.PutUint64(key[2:10], nodeID)
	copy(key[10:], instanceID)

	return key
}

// removedMemberKeyRange returns the [lower, upper) bounds for iterating
// the whole registry.
func removedMemberKeyRange() (lower, upper []byte) {
	return []byte{dal.ZoneClusterPersistent, dal.SubGlobRemovedMembers},
		[]byte{dal.ZoneClusterPersistent, dal.SubGlobRemovedMembers + 1}
}

// removedMemberNodeIDPrefix returns the [lower, upper) bounds for iterating
// every entry belonging to the given nodeID (any instanceID).
func removedMemberNodeIDPrefix(nodeID uint64) (lower, upper []byte) {
	lo := make([]byte, 10)
	lo[0] = dal.ZoneClusterPersistent
	lo[1] = dal.SubGlobRemovedMembers
	binary.BigEndian.PutUint64(lo[2:], nodeID)

	if nodeID == ^uint64(0) {
		return lo, []byte{dal.ZoneClusterPersistent, dal.SubGlobRemovedMembers + 1}
	}

	up := make([]byte, 10)
	up[0] = dal.ZoneClusterPersistent
	up[1] = dal.SubGlobRemovedMembers
	binary.BigEndian.PutUint64(up[2:], nodeID+1)

	return lo, up
}

// MarkRemoved writes a RemovedMemberEntry to the caller's WriteSession
// (typically the in-flight FSM apply batch). The session is committed by
// its owner as part of the surrounding batch. Called from
// Membership.WriteConfChange when it observes a ConfChangeRemoveNode.
func (p *PeerStore) MarkRemoved(session *dal.WriteSession, entry *raftcmdpb.RemovedMemberEntry) error {
	if entry == nil {
		return errors.New("MarkRemoved: nil entry")
	}

	if err := ValidateInstanceID(entry.GetInstanceId()); err != nil {
		return fmt.Errorf("MarkRemoved: %w", err)
	}

	if err := session.SetProto(removedMemberKey(entry.GetNodeId(), entry.GetInstanceId()), entry); err != nil {
		return fmt.Errorf("writing removed-member entry for node %d: %w", entry.GetNodeId(), err)
	}

	return nil
}

// IsRemoved reports whether a tombstone exists for (nodeID, instanceID).
// instanceID must be exactly 16 bytes — every cluster member acquires one
// at first boot via wal.EnsureInstanceID.
func (p *PeerStore) IsRemoved(nodeID uint64, instanceID []byte) (bool, error) {
	if err := ValidateInstanceID(instanceID); err != nil {
		return false, fmt.Errorf("PeerStore.IsRemoved: %w", err)
	}

	handle, err := p.store.NewDirectReadHandle()
	if err != nil {
		return false, fmt.Errorf("opening read handle: %w", err)
	}
	defer func() { _ = handle.Close() }()

	_, closer, err := handle.Get(removedMemberKey(nodeID, instanceID))
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return false, nil
		}

		return false, fmt.Errorf("get removed-member: %w", err)
	}

	_ = closer.Close()

	return true, nil
}

// LoadAllRemoved iterates every registry entry and returns the decoded
// protos. Used by the admin `ledgerctl cluster list-removed` path and by
// tests.
func (p *PeerStore) LoadAllRemoved() ([]*raftcmdpb.RemovedMemberEntry, error) {
	handle, err := p.store.NewDirectReadHandle()
	if err != nil {
		return nil, fmt.Errorf("opening read handle: %w", err)
	}
	defer func() { _ = handle.Close() }()

	lower, upper := removedMemberKeyRange()

	iter, err := handle.NewIter(&pebble.IterOptions{
		LowerBound: lower,
		UpperBound: upper,
	})
	if err != nil {
		return nil, fmt.Errorf("creating removed-member iterator: %w", err)
	}
	defer func() { _ = iter.Close() }()

	var out []*raftcmdpb.RemovedMemberEntry

	for iter.First(); iter.Valid(); iter.Next() {
		key := iter.Key()
		if len(key) != removedMemberKeyLen {
			return nil, fmt.Errorf("invariant: removed-member key has unexpected length %d (want %d): %x",
				len(key), removedMemberKeyLen, key)
		}

		entry := &raftcmdpb.RemovedMemberEntry{}
		if err := entry.UnmarshalVT(iter.Value()); err != nil {
			return nil, fmt.Errorf("invariant: unmarshalling removed-member at key %x: %w", key, err)
		}

		out = append(out, entry)
	}

	if err := iter.Error(); err != nil {
		return nil, fmt.Errorf("iterating removed-members: %w", err)
	}

	return out, nil
}

// AnyRemovedForNodeID reports whether at least one tombstone exists with
// the given nodeID, regardless of instanceID. Fast-path pre-filter for
// admin tooling; the authoritative discrimination is still IsRemoved on
// the exact (nodeID, instanceID) tuple.
func (p *PeerStore) AnyRemovedForNodeID(nodeID uint64) (bool, error) {
	handle, err := p.store.NewDirectReadHandle()
	if err != nil {
		return false, fmt.Errorf("opening read handle: %w", err)
	}
	defer func() { _ = handle.Close() }()

	lower, upper := removedMemberNodeIDPrefix(nodeID)

	iter, err := handle.NewIter(&pebble.IterOptions{
		LowerBound: lower,
		UpperBound: upper,
	})
	if err != nil {
		return false, fmt.Errorf("creating removed-member prefix iterator: %w", err)
	}
	defer func() { _ = iter.Close() }()

	found := iter.First()

	if err := iter.Error(); err != nil {
		return false, fmt.Errorf("iterating removed-members for node %d: %w", nodeID, err)
	}

	return found, nil
}

// DeleteRemovedInSession removes a single (nodeID, instanceID) tombstone
// through the caller's WriteSession. Used by the `ledgerctl cluster
// forget-removed` admin path, which packages the delete as a technical
// FSM proposal so every node applies it deterministically.
func (p *PeerStore) DeleteRemovedInSession(session *dal.WriteSession, nodeID uint64, instanceID []byte) error {
	if err := ValidateInstanceID(instanceID); err != nil {
		return fmt.Errorf("DeleteRemovedInSession: %w", err)
	}

	if err := session.DeleteKey(removedMemberKey(nodeID, instanceID)); err != nil {
		return fmt.Errorf("deleting removed-member for node %d: %w", nodeID, err)
	}

	return nil
}
