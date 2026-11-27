package grpc

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	ggrpc "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	backupapp "github.com/formancehq/ledger/v3/internal/application/backup"
	"github.com/formancehq/ledger/v3/internal/application/indexbuilder"
	"github.com/formancehq/ledger/v3/internal/application/membership"
	"github.com/formancehq/ledger/v3/internal/infra/backup"
	"github.com/formancehq/ledger/v3/internal/infra/cache"
	raftmembership "github.com/formancehq/ledger/v3/internal/infra/membership"
	"github.com/formancehq/ledger/v3/internal/infra/monitoring/diskusage"
	"github.com/formancehq/ledger/v3/internal/infra/node"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/infra/transport"
	"github.com/formancehq/ledger/v3/internal/pkg/version"
	"github.com/formancehq/ledger/v3/internal/proto/clusterpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/inputvalidation"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

type ClusterServiceServerImpl struct {
	clusterpb.UnimplementedClusterServiceServer

	node             *node.Node
	raftTransport    *node.DefaultTransport
	servicePool      *transport.ConnectionPool
	collector        *diskusage.Collector
	store            *dal.Store
	readStore        *readstore.Store
	cache            *cache.Cache
	sharedState      *state.SharedState
	indexBuilder     *indexbuilder.Builder
	membership       *membership.Service
	logger           logging.Logger
	localRaftAddr    string // This node's own Raft advertise address
	localServiceAddr string // This node's own gRPC service address
	clusterID        string
	info             version.Info
	backupOrchestra  *backupapp.Orchestrator
	forwarder        nodeForwarder
	breakdownScan    chan struct{}
}

func NewClusterServiceServer(
	node *node.Node,
	raftTransport *node.DefaultTransport,
	servicePool *transport.ConnectionPool,
	collector *diskusage.Collector,
	store *dal.Store,
	cache *cache.Cache,
	sharedState *state.SharedState,
	indexBuilder *indexbuilder.Builder,
	readStore *readstore.Store,
	membershipSvc *membership.Service,
	backupOrchestra *backupapp.Orchestrator,
	logger logging.Logger,
	localRaftAddr string,
	localServiceAddr string,
	clusterID string,
	info version.Info,
) clusterpb.ClusterServiceServer {
	return &ClusterServiceServerImpl{
		node:             node,
		raftTransport:    raftTransport,
		servicePool:      servicePool,
		collector:        collector,
		store:            store,
		readStore:        readStore,
		cache:            cache,
		sharedState:      sharedState,
		indexBuilder:     indexBuilder,
		membership:       membershipSvc,
		backupOrchestra:  backupOrchestra,
		logger:           logger.WithField("component", "cluster-server"),
		localRaftAddr:    localRaftAddr,
		localServiceAddr: localServiceAddr,
		clusterID:        clusterID,
		info:             info,
		forwarder:        nodeForwarder{node: node, servicePool: servicePool},
		breakdownScan:    make(chan struct{}, 1),
	}
}

func (impl *ClusterServiceServerImpl) GetClusterState(ctx context.Context, req *clusterpb.GetClusterStateRequest) (*clusterpb.ClusterState, error) {
	if req.GetNodeId() == 0 {
		// No node ID specified, route to leader
		if impl.node.IsLeader() {
			return impl.getClusterStateLocal(ctx)
		}

		leaderID := impl.node.GetLeader()
		if leaderID == 0 {
			impl.logger.WithFields(map[string]any{
				"localNodeID": impl.node.GetNodeID(),
			}).Infof("GetClusterState: no leader known, returning ErrNoLeader")

			return nil, commonpb.ErrNoLeader
		}

		conn := impl.servicePool.GetConnection(leaderID)
		if conn == nil {
			return nil, commonpb.ErrNoLeader
		}

		return clusterpb.NewClusterServiceClient(conn).GetClusterState(ctx, req)
	}

	// Specific node ID requested — use shared resolver.
	conn, err := impl.forwarder.resolve(req.GetNodeId())
	if err != nil {
		return nil, err
	}

	if conn != nil {
		return clusterpb.NewClusterServiceClient(conn).GetClusterState(ctx, req)
	}

	return impl.getClusterStateLocal(ctx)
}

// mapNodeVersion returns the peer's self-reported version, or "" when the peer
// is unreachable (peerState == nil) or runs a binary that predates the
// node_version field (empty NodeVersion). It deliberately does NOT fall back to
// the local node's version — doing so would mask the very version skew this
// per-node reporting exists to surface. GetNodeVersion is nil-safe.
func mapNodeVersion(peerState *clusterpb.ClusterState) string {
	return peerState.GetNodeVersion()
}

// getClusterStateLocal returns cluster state with peer address information populated.
func (impl *ClusterServiceServerImpl) getClusterStateLocal(ctx context.Context) (*clusterpb.ClusterState, error) {
	clusterState, err := impl.node.GetClusterState(ctx)
	if err != nil {
		return nil, err
	}

	// Populate maintenance mode from shared state
	clusterState.MaintenanceMode = impl.sharedState.MaintenanceMode()
	clusterState.NodeVersion = impl.info.Version
	clusterState.SupportsDrain = true
	clusterState.DrainEpoch, clusterState.DrainIndex = impl.sharedState.Drain()
	// Read the full persisted cluster config (includes bloom filter settings).
	// Fall back to a minimal config with just the rotation threshold if not yet persisted.
	if persistedState, err := query.ReadClusterState(impl.store); err == nil && persistedState != nil {
		clusterState.ClusterConfig = persistedState.GetConfig()
	} else {
		clusterState.ClusterConfig = &commonpb.ClusterConfig{
			RotationThreshold: impl.cache.GenerationThreshold(),
		}
	}

	// Populate local index builder progress on ClusterState (for backward compat / single-node view)
	localIndexProgress := &clusterpb.IndexProgress{
		LastIndexedSequence: impl.indexBuilder.LastIndexedSequence(),
		PebbleLastSequence:  impl.indexBuilder.PebbleLastSequence(),
	}
	clusterState.IndexProgress = localIndexProgress

	// Populate peer addresses, sync progress, and index progress from each node
	localNodeID := impl.node.GetNodeID()

	for _, nodeInfo := range clusterState.GetNodes() {
		nodeID := nodeInfo.GetId()
		if nodeID == localNodeID {
			nodeInfo.RaftAddress = impl.localRaftAddr
			nodeInfo.ServiceAddress = impl.localServiceAddr
			// Local sync progress is already in clusterState.SyncProgress
			nodeInfo.SyncProgress = clusterState.GetSyncProgress()
			nodeInfo.IndexProgress = localIndexProgress
			nodeInfo.Version = impl.info.Version
		} else {
			nodeInfo.RaftAddress = impl.raftTransport.GetPeerAddress(nodeID)
			nodeInfo.ServiceAddress = impl.servicePool.GetPeerAddress(nodeID)
			// Query the peer for its sync progress and index progress
			peerState := impl.fetchPeerState(ctx, nodeID)
			if peerState != nil {
				nodeInfo.SyncProgress = peerState.GetSyncProgress()
				nodeInfo.IndexProgress = peerState.GetIndexProgress()
			}
			nodeInfo.Version = mapNodeVersion(peerState)
		}
	}

	return clusterState, nil
}

// BeginDrain is accepted only after every current member confirms support for
// the marker semantics. An older binary cannot apply the new technical update
// deterministically, so mixed-version clusters fail closed until rollout ends.
func (impl *ClusterServiceServerImpl) BeginDrain(ctx context.Context, req *clusterpb.BeginDrainRequest) (*clusterpb.BeginDrainResponse, error) {
	if err := req.ValidateInput(); err != nil {
		inputvalidation.MustMatch(err, "epoch", "")

		return nil, status.Error(codes.InvalidArgument, "drain epoch must contain 1 to 128 bytes")
	}
	if len(req.GetEpoch()) > 128 {
		return nil, status.Error(codes.InvalidArgument, "drain epoch must contain 1 to 128 bytes")
	}
	if !impl.node.IsLeader() {
		leader, err := impl.leaderClient()
		if err != nil {
			return nil, err
		}

		return leader.BeginDrain(ctx, req)
	}
	if currentEpoch, index := impl.sharedState.Drain(); index != 0 {
		if currentEpoch != req.GetEpoch() {
			return nil, status.Error(codes.FailedPrecondition, "cluster is already draining under another epoch")
		}
		decision, err := impl.node.BeginDrain(ctx, req.GetEpoch(), nil, 0, nil)
		if err != nil {
			return nil, drainBeginError(err)
		}

		return &clusterpb.BeginDrainResponse{CutoffIndex: decision.GetIndex(), Members: decision.GetMembers()}, nil
	}
	var decision *raftcmdpb.DrainState
	err := impl.node.WithStableDrainMembership(ctx, func(ctx context.Context, lock *raftmembership.SubmitLock) error {
		members, term, err := impl.preflightDrainMembers(ctx, false)
		if err != nil {
			return err
		}
		decision, err = impl.node.BeginDrain(ctx, req.GetEpoch(), members, term, lock)

		return err
	})
	if err != nil {
		return nil, drainBeginError(err)
	}
	impl.logger.WithFields(map[string]any{
		"epoch": decision.GetEpoch(), "cutoffIndex": decision.GetIndex(),
		"members": decision.GetMembers(), "actor": "cluster-write caller",
	}).Infof("controlled shutdown barrier committed")

	return &clusterpb.BeginDrainResponse{CutoffIndex: decision.GetIndex(), Members: decision.GetMembers()}, nil
}

// EndDrain lifts the active epoch only after every current member confirms
// that it can apply the Raft-ordered release marker.
func (impl *ClusterServiceServerImpl) EndDrain(ctx context.Context, req *clusterpb.EndDrainRequest) (*clusterpb.EndDrainResponse, error) {
	if err := req.ValidateInput(); err != nil {
		inputvalidation.MustMatch(err, "epoch", "")

		return nil, status.Error(codes.InvalidArgument, "drain epoch must contain 1 to 128 bytes")
	}
	if len(req.GetEpoch()) > 128 {
		return nil, status.Error(codes.InvalidArgument, "drain epoch must contain 1 to 128 bytes")
	}
	if !impl.node.IsLeader() {
		leader, err := impl.leaderClient()
		if err != nil {
			return nil, err
		}

		return leader.EndDrain(ctx, req)
	}
	var decision *raftcmdpb.DrainState
	err := impl.node.WithStableDrainMembership(ctx, func(ctx context.Context, lock *raftmembership.SubmitLock) error {
		_, term, err := impl.preflightDrainMembers(ctx, true)
		if err != nil {
			return err
		}
		decision, err = impl.node.EndDrain(ctx, req.GetEpoch(), term, lock)

		return err
	})
	if err != nil {
		return nil, drainBeginError(err)
	}
	impl.logger.WithFields(map[string]any{
		"epoch": decision.GetEpoch(), "releaseIndex": decision.GetReleasedIndex(),
		"members": decision.GetMembers(), "actor": "cluster-write caller",
	}).Infof("controlled shutdown barrier released")

	return &clusterpb.EndDrainResponse{ReleaseIndex: decision.GetReleasedIndex(), Members: decision.GetMembers()}, nil
}

func (impl *ClusterServiceServerImpl) preflightDrainMembers(ctx context.Context, requireRelease bool) ([]uint64, uint64, error) {
	state, err := impl.node.GetClusterState(ctx)
	if err != nil {
		return nil, 0, err
	}
	term := state.GetRaftStatus().GetTerm()
	if state.GetState() != "Leader" || len(state.GetNodes()) == 0 || term == 0 {
		return nil, 0, status.Error(codes.FailedPrecondition, "cluster membership unavailable")
	}
	members := make([]uint64, 0, len(state.GetNodes()))
	for _, member := range state.GetNodes() {
		if err := ctx.Err(); err != nil {
			return nil, 0, status.FromContextError(err).Err()
		}
		id := member.GetId()
		if id == 0 {
			return nil, 0, status.Error(codes.FailedPrecondition, "cluster membership contains node zero")
		}
		if id != impl.node.GetNodeID() {
			conn := impl.servicePool.GetConnection(id)
			if conn == nil {
				return nil, 0, status.Errorf(codes.Unavailable, "member %d is unreachable", id)
			}
			peerCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			peer, err := clusterpb.NewClusterServiceClient(conn).GetDrainStatus(peerCtx, &clusterpb.GetDrainStatusRequest{})
			cancel()
			if err != nil {
				return nil, 0, drainPeerPreflightError(ctx, id, err)
			}
			if peer.GetLocalNode() != id || !peer.GetSupportsDrain() {
				return nil, 0, status.Errorf(codes.FailedPrecondition, "member %d has not confirmed drain support", id)
			}
			if requireRelease && !peer.GetSupportsRelease() {
				return nil, 0, status.Errorf(codes.FailedPrecondition, "member %d has not confirmed drain release support", id)
			}
		}
		members = append(members, id)
	}

	return members, term, nil
}

func drainPeerPreflightError(ctx context.Context, id uint64, err error) error {
	if ctx.Err() != nil {
		return status.FromContextError(ctx.Err()).Err()
	}
	if status.Code(err) == codes.Unimplemented {
		return status.Errorf(codes.FailedPrecondition, "member %d has not confirmed drain support", id)
	}

	return status.Errorf(codes.Unavailable, "member %d drain preflight: %v", id, err)
}

func drainBeginError(err error) error {
	// A force removal preempted the drain before it proposed its marker. The
	// wrapped error may carry a peer's Canceled status from the preflight;
	// report the standard retryable code instead.
	if errors.Is(err, raftmembership.ErrConfChangePreempted) {
		return status.Error(codes.Unavailable, err.Error())
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	switch {
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, err.Error())
	case errors.Is(err, node.ErrDrainEpochConflict), errors.Is(err, node.ErrDrainEpochReused), errors.Is(err, node.ErrNoActiveDrain):
		return status.Error(codes.FailedPrecondition, err.Error())
	default:
		return status.Error(codes.Unavailable, err.Error())
	}
}

func (impl *ClusterServiceServerImpl) GetDrainStatus(ctx context.Context, _ *clusterpb.GetDrainStatusRequest) (*clusterpb.DrainStatus, error) {
	local, err := impl.node.GetClusterState(ctx)
	if err != nil {
		return nil, err
	}
	epoch, index, releaseIndex := impl.sharedState.DrainSnapshot()
	persisted := local.GetRaftStatus().GetLastPersistedIndex()
	if target := max(index, releaseIndex); target != 0 && persisted >= target {
		if err := impl.node.SyncDrainWAL(); err != nil {
			return nil, status.Errorf(codes.Unavailable, "syncing drain marker WAL: %v", err)
		}
	}

	return &clusterpb.DrainStatus{
		LocalNode: local.GetLocalNode(), SupportsDrain: true, SupportsRelease: true,
		DrainEpoch: epoch, DrainIndex: index, ReleaseIndex: releaseIndex,
		LastPersistedIndex: persisted,
		SyncStatus:         local.GetSyncProgress().GetStatus(),
	}, nil
}

// fetchPeerState queries a peer node for its local cluster state (sync progress, index progress, etc).
// Returns nil if the peer is unreachable.
func (impl *ClusterServiceServerImpl) fetchPeerState(ctx context.Context, nodeID uint64) *clusterpb.ClusterState {
	conn := impl.servicePool.GetConnection(nodeID)
	if conn == nil {
		return nil
	}

	// Short timeout — this is best-effort and must not slow down the status command.
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	client := clusterpb.NewClusterServiceClient(conn)

	peerState, err := client.GetClusterState(ctx, &clusterpb.GetClusterStateRequest{
		NodeId: nodeID,
	})
	if err != nil {
		return nil
	}

	return peerState
}

// leaderClient returns a ClusterServiceClient connected to the current leader.
// Returns commonpb.ErrNoLeader if no leader is known or unreachable.
func (impl *ClusterServiceServerImpl) leaderClient() (clusterpb.ClusterServiceClient, error) {
	leaderID := impl.node.GetLeader()
	if leaderID == 0 {
		return nil, commonpb.ErrNoLeader
	}

	grpcConn := impl.servicePool.GetConnection(leaderID)
	if grpcConn == nil {
		return nil, commonpb.ErrNoLeader
	}

	return clusterpb.NewClusterServiceClient(grpcConn), nil
}

func (impl *ClusterServiceServerImpl) TransferLeadership(ctx context.Context, req *clusterpb.TransferLeadershipRequest) (*clusterpb.TransferLeadershipResponse, error) {
	if err := req.ValidateInput(); err != nil {
		inputvalidation.MustMatch(err, "transferee", "")

		return nil, errors.New("transferee node ID must be non-zero")
	}

	transferee := req.GetTransferee()

	// If this node is not the leader, forward to the leader
	if !impl.node.IsLeader() {
		client, err := impl.leaderClient()
		if err != nil {
			return nil, err
		}

		return client.TransferLeadership(ctx, req)
	}

	err := impl.node.TransferLeader(ctx, transferee)
	if err != nil {
		return nil, fmt.Errorf("leadership transfer failed: %w", err)
	}

	return &clusterpb.TransferLeadershipResponse{
		NewLeader: req.GetTransferee(),
	}, nil
}

func (impl *ClusterServiceServerImpl) GetDiskUsage(ctx context.Context, _ *clusterpb.GetDiskUsageRequest) (*clusterpb.DiskUsage, error) {
	now := time.Now()

	return &clusterpb.DiskUsage{
		WalVolume:  volumeUsageResponse(impl.collector.WALVolume.Load(), now),
		DataVolume: volumeUsageResponse(impl.collector.DataVolume.Load(), now),
	}, nil
}

func (impl *ClusterServiceServerImpl) GetDataVolumeBreakdown(ctx context.Context, _ *clusterpb.GetDataVolumeBreakdownRequest) (*clusterpb.DataVolumeBreakdown, error) {
	select {
	case impl.breakdownScan <- struct{}{}:
		defer func() { <-impl.breakdownScan }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	result := diskusage.CollectBreakdown(ctx, impl.store.DataDir(), impl.readStore.Path(), impl.node.GetNodeID())
	categories := make([]*clusterpb.DataVolumeCategory, 0, len(result.Categories))
	for _, name := range []string{"primarySst", "primaryWal", "primaryOther", "secondaryReadIndex", "secondaryUsage", "primaryCheckpoints", "queryCheckpoints", "temporary", "other"} {
		categories = append(categories, &clusterpb.DataVolumeCategory{Name: name, AllocatedBytes: result.CategoryBytes(name)})
	}

	return &clusterpb.DataVolumeBreakdown{
		NodeId: result.NodeID, DataDir: result.DataDir,
		DataVolume: volumeUsageResponse(impl.collector.DataVolume.Load(), time.Now()),
		Categories: categories, ScannedAllocatedBytes: result.ScannedAllocatedBytes,
		SharedInodes: result.SharedInodes, Complete: result.Complete, Errors: result.Errors,
		ReadIndexOutsideDataDir: result.ReadIndexOutsideDataDir,
	}, nil
}

func volumeUsageResponse(sample diskusage.VolumeSample, now time.Time) *clusterpb.VolumeUsage {
	var (
		observedAtUS uint64
		sampleAgeMS  uint64
	)
	if !sample.ObservedAt.IsZero() {
		observedAtUS = uint64(sample.ObservedAt.UnixMicro())
		if age := now.Sub(sample.ObservedAt); age > 0 {
			sampleAgeMS = uint64(age.Milliseconds()) // #nosec G115 -- The age is strictly positive before it is converted to milliseconds.
		}
	}

	return &clusterpb.VolumeUsage{
		UsedBytes:    uint64(sample.UsedBytes),  // #nosec G115 -- The disk collector supplies a count of used bytes.
		TotalBytes:   uint64(sample.TotalBytes), // #nosec G115 -- The disk collector supplies a count of total bytes.
		ObservedAtUs: observedAtUS,
		SampleAgeMs:  sampleAgeMS,
		Valid:        sample.Valid,
		Error:        sample.Error,
	}
}

func (impl *ClusterServiceServerImpl) GetNodeTime(ctx context.Context, _ *clusterpb.GetNodeTimeRequest) (*clusterpb.NodeTime, error) {
	return &clusterpb.NodeTime{
		TimestampUs: uint64(time.Now().UnixMicro()),
	}, nil
}

func (impl *ClusterServiceServerImpl) AddLearner(ctx context.Context, req *clusterpb.AddLearnerRequest) (*clusterpb.AddLearnerResponse, error) {
	if err := raftmembership.ValidateInstanceID(req.GetInstanceId()); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	impl.logger.WithFields(map[string]any{
		"requestedNodeID":      req.GetNodeId(),
		"requestedRaftAddress": req.GetRaftAddress(),
		"requestedServiceAddr": req.GetServiceAddress(),
		"isLeader":             impl.node.IsLeader(),
		"localNodeID":          impl.node.GetNodeID(),
	}).Infof("AddLearner: received request")

	if !impl.node.IsLeader() {
		client, err := impl.leaderClient()
		if err != nil {
			impl.logger.Infof("AddLearner: not leader and leader unreachable, returning ErrNoLeader")

			return nil, err
		}

		impl.logger.Infof("AddLearner: forwarding to leader")

		return client.AddLearner(ctx, req)
	}

	// Administrative registration is allowed only for a concrete peer
	// incarnation. The caller must read the target's persisted INSTANCE_ID;
	// creating an identity-less phantom member is forbidden.
	if err := impl.membership.AddLearner(ctx, req.GetNodeId(), req.GetRaftAddress(), req.GetServiceAddress(), req.GetInstanceId(), req.GetCapabilities()); err != nil {
		return nil, err
	}

	return &clusterpb.AddLearnerResponse{}, nil
}

func (impl *ClusterServiceServerImpl) PromoteLearner(ctx context.Context, req *clusterpb.PromoteLearnerRequest) (*clusterpb.PromoteLearnerResponse, error) {
	if !impl.node.IsLeader() {
		client, err := impl.leaderClient()
		if err != nil {
			return nil, err
		}

		return client.PromoteLearner(ctx, req)
	}

	if err := impl.membership.PromoteLearner(ctx, req.GetNodeId()); err != nil {
		return nil, err
	}

	return &clusterpb.PromoteLearnerResponse{}, nil
}

func (impl *ClusterServiceServerImpl) RemoveNode(ctx context.Context, req *clusterpb.RemoveNodeRequest) (*clusterpb.RemoveNodeResponse, error) {
	// Force-remove bypasses consensus and must run on the leader directly.
	// Do NOT forward: the operator already exec's into the leader pod.
	if req.GetForce() && !impl.node.IsLeader() {
		return nil, errors.New("force-remove must be executed on the leader node")
	}

	if !req.GetForce() && !impl.node.IsLeader() {
		client, err := impl.leaderClient()
		if err != nil {
			return nil, err
		}

		return client.RemoveNode(ctx, req)
	}

	if err := impl.membership.RemoveNode(ctx, req.GetNodeId(), req.GetForce()); err != nil {
		return nil, err
	}

	return &clusterpb.RemoveNodeResponse{}, nil
}

func (impl *ClusterServiceServerImpl) CompactPrimary(ctx context.Context, _ *clusterpb.CompactPrimaryRequest) (*clusterpb.CompactPrimaryResponse, error) {
	start := time.Now()

	err := impl.store.CompactAll()
	if err != nil {
		return nil, fmt.Errorf("compaction failed: %w", err)
	}

	return &clusterpb.CompactPrimaryResponse{
		DurationMs: time.Since(start).Milliseconds(),
	}, nil
}

func (impl *ClusterServiceServerImpl) CompactSecondary(ctx context.Context, _ *clusterpb.CompactSecondaryRequest) (*clusterpb.CompactSecondaryResponse, error) {
	start := time.Now()

	sizeBefore, sizeAfter, err := impl.readStore.Compact(ctx)
	if err != nil {
		return nil, fmt.Errorf("read index compaction failed: %w", err)
	}

	return &clusterpb.CompactSecondaryResponse{
		DurationMs:      time.Since(start).Milliseconds(),
		SizeBeforeBytes: uint64(sizeBefore), // #nosec G115 -- Compact returns the nonnegative size of the local Pebble store.
		SizeAfterBytes:  uint64(sizeAfter),  // #nosec G115 -- Compact returns the nonnegative size of the local Pebble store.
	}, nil
}

func (impl *ClusterServiceServerImpl) CreateCheckpoint(ctx context.Context, _ *clusterpb.CreateCheckpointRequest) (*clusterpb.CreateCheckpointResponse, error) {
	checkpointID, err := impl.store.CreateSnapshot()
	if err != nil {
		return nil, fmt.Errorf("checkpoint creation failed: %w", err)
	}

	return &clusterpb.CreateCheckpointResponse{
		CheckpointId: checkpointID,
	}, nil
}

func (impl *ClusterServiceServerImpl) ListQueryCheckpoints(ctx context.Context, _ *clusterpb.ListQueryCheckpointsRequest) (*clusterpb.ListQueryCheckpointsResponse, error) {
	handle, err := impl.store.NewReadHandle()
	if err != nil {
		return nil, fmt.Errorf("creating read handle: %w", err)
	}
	defer func() { _ = handle.Close() }()

	cps, err := query.ListQueryCheckpoints(handle)
	if err != nil {
		return nil, fmt.Errorf("listing query checkpoints: %w", err)
	}

	checkpoints := make([]*clusterpb.QueryCheckpointInfo, 0, len(cps))
	for _, cp := range cps {
		checkpoints = append(checkpoints, queryCheckpointToInfo(cp))
	}

	return &clusterpb.ListQueryCheckpointsResponse{Checkpoints: checkpoints}, nil
}

func (impl *ClusterServiceServerImpl) GetQueryCheckpointInfo(ctx context.Context, req *clusterpb.GetQueryCheckpointInfoRequest) (*clusterpb.QueryCheckpointInfo, error) {
	handle, err := impl.store.NewReadHandle()
	if err != nil {
		return nil, fmt.Errorf("creating read handle: %w", err)
	}
	defer func() { _ = handle.Close() }()

	cp, err := query.ReadQueryCheckpoint(handle, req.GetCheckpointId())
	if err != nil {
		return nil, fmt.Errorf("getting query checkpoint info: %w", err)
	}

	if cp == nil {
		// Use NotFoundError so the gRPC layer maps this to codes.NotFound
		// rather than the sanitized codes.Unknown that bare fmt.Errorf
		// gets in convertToGRPCError. A follower whose Pebble has not yet
		// applied the checkpoint legitimately returns nil here right
		// after List on another node has already seen it; clients
		// (notably the Antithesis cross-node oracle) need a typed code
		// to classify this as transient and retry.
		return nil, commonpb.NewNotFoundError("query checkpoint %d not found", req.GetCheckpointId())
	}

	return queryCheckpointToInfo(cp), nil
}

func (impl *ClusterServiceServerImpl) GetQueryCheckpointSchedule(ctx context.Context, _ *clusterpb.GetQueryCheckpointScheduleRequest) (*clusterpb.GetQueryCheckpointScheduleResponse, error) {
	handle, err := impl.store.NewReadHandle()
	if err != nil {
		return nil, fmt.Errorf("creating read handle: %w", err)
	}

	defer func() { _ = handle.Close() }()

	cronExpr, err := query.ReadQueryCheckpointSchedule(handle)
	if err != nil {
		return nil, fmt.Errorf("loading query checkpoint schedule: %w", err)
	}

	return &clusterpb.GetQueryCheckpointScheduleResponse{Cron: cronExpr}, nil
}

func queryCheckpointToInfo(cp *raftcmdpb.QueryCheckpointState) *clusterpb.QueryCheckpointInfo {
	return &clusterpb.QueryCheckpointInfo{
		CheckpointId: cp.GetCheckpointId(),
		MaxSequence:  cp.GetMaxSequence(),
		CreatedAt:    cp.GetCreatedAt(),
	}
}

// extractBackupDestination builds the FSM destination tuple and the
// configured Storage driver from an inbound RPC. The bucketId falls
// back to the local clusterID when the caller leaves it blank, which
// matches the previous in-handler behaviour.
//
// Cluster-wide mutual exclusion lives inside the FSM (BackupJobsState):
// a concurrent Backup against a byte-equal destination — same node or
// any other — gets state.ErrBackupInProgress back through the apply
// path; the orchestrator surfaces it as-is to the handler.
func (impl *ClusterServiceServerImpl) extractBackupDestination(storageProto *commonpb.BackupStorage, basePath, bucketIDRaw string) (backup.Storage, *raftcmdpb.BackupDestination, error) {
	cfg, err := storageConfigFromProto(storageProto)
	if err != nil {
		return nil, nil, err
	}

	storage, err := backup.NewStorage(cfg)
	if err != nil {
		return nil, nil, fmt.Errorf("creating backup storage: %w", err)
	}

	bucketID := bucketIDRaw
	if bucketID == "" {
		bucketID = impl.clusterID
	}

	dst := &raftcmdpb.BackupDestination{
		BasePath: basePath,
		BucketId: bucketID,
	}

	switch cfg.Driver {
	case "s3":
		dst.Target = &raftcmdpb.BackupDestination_S3{
			S3: &raftcmdpb.S3BackupTarget{
				Bucket:   cfg.S3Bucket,
				Region:   cfg.S3Region,
				Endpoint: cfg.S3Endpoint,
			},
		}
	case "azure":
		dst.Target = &raftcmdpb.BackupDestination_Azure{
			Azure: &raftcmdpb.AzureBackupTarget{
				AccountName: cfg.AzureAccountName,
				Container:   cfg.AzureContainer,
				Endpoint:    cfg.AzureEndpoint,
			},
		}
	default:
		return nil, nil, fmt.Errorf("backup destination: unsupported driver %q", cfg.Driver)
	}

	return storage, dst, nil
}

func (impl *ClusterServiceServerImpl) Backup(ctx context.Context, req *clusterpb.BackupRequest) (*clusterpb.BackupResponse, error) {
	// Forward to leader if not leader. The orchestrator only runs on the
	// leader (it is the proposer); a follower would just spin forever
	// trying to push proposals.
	if !impl.node.IsLeader() {
		client, err := impl.leaderClient()
		if err != nil {
			return nil, err
		}

		return client.Backup(ctx, req)
	}

	storage, dst, err := impl.extractBackupDestination(req.GetStorage(), req.GetBasePath(), req.GetBucketId())
	if err != nil {
		return nil, err
	}

	result, err := impl.backupOrchestra.RunFull(ctx, dst, storage, backupCredentials(req.GetStorage()))
	if err != nil {
		if errors.Is(err, state.ErrBackupInProgress) {
			return nil, fmt.Errorf("backup already in progress for this destination: %w", err)
		}

		return nil, fmt.Errorf("backup failed: %w", err)
	}

	return &clusterpb.BackupResponse{
		FilesUploaded:     backupFileCount(result.FilesUploaded),
		FilesDeleted:      backupFileCount(result.FilesDeleted),
		OrphansDeleted:    backupFileCount(result.OrphansDeleted),
		TotalFiles:        backupFileCount(result.TotalFiles),
		DurationMs:        result.Duration.Milliseconds(),
		LastLogSequence:   result.LastLogSequence,
		LastAuditSequence: result.LastAuditSequence,
		LastAppliedIndex:  result.LastAppliedIndex,
	}, nil
}

// StartBackup acknowledges only the committed Start. The executor continues
// under the leader lifecycle after this RPC returns.
func (impl *ClusterServiceServerImpl) StartBackup(ctx context.Context, req *clusterpb.BackupRequest) (*clusterpb.StartBackupResponse, error) {
	if !impl.node.IsLeader() {
		client, err := impl.leaderClient()
		if err != nil {
			return nil, err
		}

		return client.StartBackup(ctx, req)
	}
	storage, dst, err := impl.extractBackupDestination(req.GetStorage(), req.GetBasePath(), req.GetBucketId())
	if err != nil {
		return nil, err
	}
	job, err := impl.backupOrchestra.StartFull(ctx, dst, storage, backupCredentials(req.GetStorage()))
	if err != nil {
		return nil, fmt.Errorf("start backup: %w", err)
	}

	return &clusterpb.StartBackupResponse{JobId: job.GetJobId(), StartedAtAppliedIndex: job.GetStartedAtAppliedIndex()}, nil
}

// backupCredentials maps the public provider oneof into the Raft job envelope.
func backupCredentials(storage *commonpb.BackupStorage) *raftcmdpb.BackupCredentials {
	if s3 := storage.GetS3(); s3 != nil {
		if s3.GetAccessKeyId() == "" && s3.GetSecretAccessKey() == "" {
			return nil
		}

		return &raftcmdpb.BackupCredentials{Provider: &raftcmdpb.BackupCredentials_S3{S3: &raftcmdpb.S3BackupCredentials{
			AccessKeyId: s3.GetAccessKeyId(), SecretAccessKey: s3.GetSecretAccessKey(),
		}}}
	}
	if azure := storage.GetAzure(); azure != nil {
		if azure.GetAccountKey() == "" {
			return nil
		}

		return &raftcmdpb.BackupCredentials{Provider: &raftcmdpb.BackupCredentials_Azure{Azure: &raftcmdpb.AzureBackupCredentials{
			AccountKey: azure.GetAccountKey(),
		}}}
	}

	return nil
}

// backupFileCount preserves the published uint32 response fields without
// wrapping counts when a completed backup processed more files than fit.
func backupFileCount(count int) uint32 {
	if int64(count) > math.MaxUint32 {
		return math.MaxUint32
	}
	if count < 0 {
		return 0
	}

	return uint32(count) // #nosec G115 -- The preceding checks bound count to the uint32 range.
}

func (impl *ClusterServiceServerImpl) IncrementalBackup(ctx context.Context, req *clusterpb.IncrementalBackupRequest) (*clusterpb.IncrementalBackupResponse, error) {
	// Incremental used to skip the leader-routing step because log/audit
	// sequences are identical across replicas. Now the FSM owns the
	// destination slot and only the leader can drive a Raft proposal,
	// so we forward like the full path.
	if !impl.node.IsLeader() {
		client, err := impl.leaderClient()
		if err != nil {
			return nil, err
		}

		return client.IncrementalBackup(ctx, req)
	}

	storage, dst, err := impl.extractBackupDestination(req.GetStorage(), req.GetBasePath(), req.GetBucketId())
	if err != nil {
		return nil, err
	}

	// Preserve the published RPC while making every new backup a checkpoint.
	// The old response has no file counters; its export counters remain zero.
	result, err := impl.backupOrchestra.RunFull(ctx, dst, storage, backupCredentials(req.GetStorage()))
	if err != nil {
		if errors.Is(err, state.ErrBackupInProgress) {
			return nil, fmt.Errorf("backup already in progress for this destination: %w", err)
		}

		return nil, fmt.Errorf("backup failed: %w", err)
	}

	return &clusterpb.IncrementalBackupResponse{
		LogEntriesExported:   0,
		AuditEntriesExported: 0,
		SegmentsUploaded:     0,
		OrphansDeleted:       backupFileCount(result.OrphansDeleted),
		DurationMs:           result.Duration.Milliseconds(),
		LastLogSequence:      result.LastLogSequence,
		LastAuditSequence:    result.LastAuditSequence,
	}, nil
}

func RegisterClusterService(registrar ggrpc.ServiceRegistrar, clusterServiceServer clusterpb.ClusterServiceServer) {
	clusterpb.RegisterClusterServiceServer(registrar, clusterServiceServer)
}
