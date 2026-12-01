// Package membership owns the invariants of Raft cluster membership
// changes (learner registration, voter promotion, node removal) and the
// composite peer view used at bootstrap.
//
// Two gRPC surfaces depend on these operations:
//
//   - ClusterService on the external ServiceServer, gated by user JWT
//     scopes (ledger:WriteCluster, ledger:ReadCluster), used by ledgerctl and
//     observability tooling.
//   - ClusterBootstrapService on the inter-node RaftServer, gated by
//     cluster-id metadata (+ cluster-secret bearer when configured),
//     used by a joining node before it has any user identity.
//
// Both adapters share the same underlying state machine:
// validate the request → propose the matching ConfChange. Only observation
// of the committed change updates membership and transport routing. A rejected
// request must never install uncommitted peer addresses. Keeping admission in
// a single type prevents the two adapters from drifting.
//
// The adapter layer is still responsible for:
//   - authentication (different on each surface),
//   - leader forwarding (different RPC clients on each surface),
//   - error-to-status mapping (different per transport).
//
// This package strictly handles the leader-local mutation. Forwarding
// from a follower never reaches it.
package membership

import (
	"context"
	"errors"
	"fmt"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/infra/membership"
	"github.com/formancehq/ledger/v3/internal/infra/node"
	"github.com/formancehq/ledger/v3/internal/infra/plan"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/commands"
	"github.com/formancehq/ledger/v3/internal/pkg/futures"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// InstanceIDLen is re-exported for transport adapters so every membership
// surface enforces the same wire identity length.
const InstanceIDLen = membership.InstanceIDLen

// Peer is the minimal view of a cluster member as returned by ListPeers.
// It is intentionally proto-free so the application layer does not leak
// gRPC types up the dependency graph; adapters convert to their own
// proto on the way out.
type Peer struct {
	ID             uint64
	RaftAddress    string
	ServiceAddress string
	InstanceID     []byte
	Capabilities   []uint32
}

// Service is the single owner of cluster membership operations.
type Service struct {
	node             *node.Node
	infraMembership  *membership.Membership
	proposalBuilder  *plan.Builder
	logger           logging.Logger
	localRaftAddr    string
	localServiceAddr string
}

var (
	ErrMemberStillPresent      = errors.New("node is still a cluster member")
	ErrRemovedIdentityNotFound = errors.New("removed identity not found")
)

func NewService(
	n *node.Node,
	infraMembership *membership.Membership,
	builder *plan.Builder,
	logger logging.Logger,
	localRaftAddr, localServiceAddr string,
) *Service {
	return &Service{
		node:             n,
		infraMembership:  infraMembership,
		proposalBuilder:  builder,
		logger:           logger.WithField("component", "cluster-membership"),
		localRaftAddr:    localRaftAddr,
		localServiceAddr: localServiceAddr,
	}
}

// ForgetRemoved clears only the specified removed incarnation through Raft.
// An active node ID cannot be readmitted by this recovery operation.
func (s *Service) ForgetRemoved(ctx context.Context, nodeID uint64, instanceID []byte) error {
	if nodeID == 0 {
		return errors.New("node_id must be non-zero")
	}
	if err := membership.ValidateInstanceID(instanceID); err != nil {
		return fmt.Errorf("invalid instance_id: %w", err)
	}
	if err := s.node.WaitLeaderReady(ctx); err != nil {
		return err
	}
	// Serialize the absence/tombstone preflight with ConfChanges. If the
	// caller cancels after submission, releaseAfter retains this fence until
	// the actual FSM future resolves, so a fresh identity cannot join first.
	release, err := s.node.MembershipCoordinator().AcquireClusterPolicy(ctx)
	if err != nil {
		return err
	}
	submitted := false
	defer func() {
		if !submitted {
			release(nil)
		}
	}()
	cluster, err := s.node.GetClusterState(ctx)
	if err != nil {
		return fmt.Errorf("reading cluster membership: %w", err)
	}
	for _, member := range cluster.GetNodes() {
		if member.GetId() == nodeID {
			return fmt.Errorf("%w: node %d", ErrMemberStillPresent, nodeID)
		}
	}
	removed, err := s.infraMembership.IsRemoved(nodeID, instanceID)
	if err != nil {
		return fmt.Errorf("reading removed-member registry: %w", err)
	}
	if !removed {
		return fmt.Errorf("%w: node %d with specified instance ID", ErrRemovedIdentityNotFound, nodeID)
	}
	command := commands.NewCommand()
	command.CallerSnapshot = commands.SystemCallerSnapshot(commands.ComponentClusterPeer)
	command.Payload = &raftcmdpb.Proposal_Batch{Batch: &raftcmdpb.ExecutionBatch{
		TechnicalUpdates: []*raftcmdpb.TechnicalUpdate{{
			Kind: &raftcmdpb.TechnicalUpdate_ForgetRemovedMember{ForgetRemovedMember: &raftcmdpb.ForgetRemovedMember{
				NodeId: nodeID, InstanceId: append([]byte(nil), instanceID...),
			}},
		}},
	}}
	if _, err := capabilities.PrepareProposal(command); err != nil {
		return fmt.Errorf("preparing forget-removed capability: %w", err)
	}
	if err := plan.SubmitTechnicalOnceWithApplyFuture(ctx, s.proposalBuilder, s.node, command, []plan.WriteOperation{{}}, "forget-removed", func(future *futures.Future[state.ApplyResult]) {
		submitted = true
		release(future)
	}); err != nil {
		return fmt.Errorf("forgetting removed member: %w", err)
	}

	return nil
}

// IsRemoved reports whether the (nodeID, instanceID) tuple is blacklisted
// (EN-1045). Passthrough to the infra Membership; kept on the Service so
// gRPC adapters depend only on this application-layer surface.
func (s *Service) IsRemoved(nodeID uint64, instanceID []byte) (bool, error) {
	return s.infraMembership.IsRemoved(nodeID, instanceID)
}

// AddLearner proposes administrative registration on the leader. The committed
// ConfChange observer updates membership and attempts transport wiring.
// instanceID must be the target's persisted WAL/PVC identity.
//
// Returns node.ErrNodeAlreadyInCluster on idempotent retries; adapters
// map that to their transport-specific "already-exists" status.
// AddLearner registers a learner and carries the joining binary's capability
// evidence in the committed ConfChange.
func (s *Service) AddLearner(ctx context.Context, nodeID uint64, raftAddr, serviceAddr string, instanceID []byte, capabilityIDs []uint32) error {
	return s.addLearner(ctx, nodeID, raftAddr, serviceAddr, instanceID, capabilityIDs, false)
}

// JoinAsLearner registers a node that is booting with an empty WAL and no
// CLUSTER_JOINED marker, carrying the joining binary's capability evidence
// through the committed ConfChange. Keeping this entry point distinct from the
// admin AddLearner operation preserves EN-1436's stale-progress fail-fast
// without inferring caller intent from a missing instanceID sentinel.
func (s *Service) JoinAsLearner(ctx context.Context, nodeID uint64, raftAddr, serviceAddr string, instanceID []byte, capabilityIDs []uint32) error {
	return s.addLearner(ctx, nodeID, raftAddr, serviceAddr, instanceID, capabilityIDs, true)
}

// RefreshMembership updates the durable identity, endpoints and capability
// evidence of an existing member. The node must already be present in the
// committed Raft membership; the leader commits the update through Raft.
func (s *Service) RefreshMembership(ctx context.Context, nodeID uint64, raftAddr, serviceAddr string, instanceID []byte, capabilityIDs []uint32) error {
	if err := validatePeer(nodeID, raftAddr, serviceAddr, instanceID); err != nil {
		return err
	}

	if err := s.node.RefreshMembership(ctx, nodeID, raftAddr, serviceAddr, instanceID, capabilityIDs); err != nil {
		return fmt.Errorf("refreshing membership: %w", err)
	}

	return nil
}

func (s *Service) addLearner(ctx context.Context, nodeID uint64, raftAddr, serviceAddr string, instanceID []byte, capabilityIDs []uint32, bootJoin bool) error {
	if err := validatePeer(nodeID, raftAddr, serviceAddr, instanceID); err != nil {
		return err
	}

	s.logger.WithFields(map[string]any{
		"learnerNodeID":  nodeID,
		"raftAddress":    raftAddr,
		"serviceAddress": serviceAddr,
	}).Infof("AddLearner: proposing ConfChange")

	// A learner does not contribute to the current voter quorum, so its
	// addition can commit before connecting to it. finishReady attempts to wire
	// the committed endpoints before resolving the proposal's future. Pre-wiring
	// here would replace live routing even when identity admission rejects.

	var err error
	if bootJoin {
		err = s.node.JoinAsLearner(ctx, nodeID, raftAddr, serviceAddr, instanceID, capabilityIDs)
	} else {
		err = s.node.AddLearner(ctx, nodeID, raftAddr, serviceAddr, instanceID, capabilityIDs)
	}
	if err != nil {
		return fmt.Errorf("adding learner: %w", err)
	}

	return nil
}

// PromoteLearner proposes the promote-to-voter ConfChange. Caller must
// have routed to the leader.
func (s *Service) PromoteLearner(ctx context.Context, nodeID uint64) error {
	if nodeID == 0 {
		return errors.New("node_id must be non-zero")
	}

	if err := s.node.PromoteLearner(ctx, nodeID); err != nil {
		return fmt.Errorf("promoting learner: %w", err)
	}

	return nil
}

// RemoveNode proposes the removal of a node from the cluster. When
// force is true the removal bypasses Raft consensus and must be issued
// directly on the leader (used by the operator when a pod is gone and
// the consensus path is stuck).
func (s *Service) RemoveNode(ctx context.Context, nodeID uint64, force bool) error {
	if nodeID == 0 {
		return errors.New("node_id must be non-zero")
	}

	if force {
		if err := s.node.ForceRemoveNode(ctx, nodeID); err != nil {
			return fmt.Errorf("force-removing node: %w", err)
		}

		return nil
	}

	if err := s.node.RemoveNode(ctx, nodeID); err != nil {
		return fmt.Errorf("removing node: %w", err)
	}

	return nil
}

// ListPeers returns the current cluster members enriched with their
// Raft and service addresses. The local node fills in its own
// addresses from the constructor; remote addresses and identities come
// from the same membership snapshot as the configured member list.
func (s *Service) ListPeers(ctx context.Context) ([]Peer, error) {
	configuredPeers, err := s.node.GetConfiguredPeers(ctx)
	if err != nil {
		return nil, fmt.Errorf("reading cluster state: %w", err)
	}

	localNodeID := s.node.GetNodeID()
	peers := make([]Peer, 0, len(configuredPeers))

	for _, peer := range configuredPeers {
		nodeID := peer.ID

		raftAddr, serviceAddr := peer.Address, peer.ServiceAddress
		if nodeID == localNodeID {
			raftAddr = s.localRaftAddr
			serviceAddr = s.localServiceAddr
		}

		if raftAddr == "" || serviceAddr == "" {
			continue
		}

		peers = append(peers, Peer{
			ID:             nodeID,
			RaftAddress:    raftAddr,
			ServiceAddress: serviceAddr,
			InstanceID:     peer.InstanceID,
			Capabilities:   append([]uint32(nil), peer.Capabilities...),
		})
	}

	return peers, nil
}

func validatePeer(nodeID uint64, raftAddr, serviceAddr string, instanceID []byte) error {
	if nodeID == 0 {
		return errors.New("node_id must be non-zero")
	}

	if raftAddr == "" {
		return errors.New("raft_address is required")
	}

	if serviceAddr == "" {
		return errors.New("service_address is required")
	}

	if err := membership.ValidateInstanceID(instanceID); err != nil {
		return err
	}

	return nil
}
