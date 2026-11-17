package http

import (
	"context"

	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	internalauth "github.com/formancehq/ledger/v3/internal/adapter/auth"
	"github.com/formancehq/ledger/v3/internal/application/ctrl"
	"github.com/formancehq/ledger/v3/internal/domain/crypto/signing"
	"github.com/formancehq/ledger/v3/internal/infra/node"
	"github.com/formancehq/ledger/v3/internal/pkg/sensitive"
	"github.com/formancehq/ledger/v3/internal/proto/clusterpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

type Server struct {
	logger         logging.Logger
	backend        Backend
	authCfg        internalauth.AuthConfig
	bulkMaxSize    int
	redactor       *sensitive.Service
	responseSigner *signing.ResponseSigner
}

// NewServer creates a new server instance (used by handlers).
func NewServer(logger logging.Logger, backend Backend, authCfg internalauth.AuthConfig, bulkMaxSize int, redactor *sensitive.Service) *Server {
	return &Server{
		logger:      logger,
		backend:     backend,
		authCfg:     authCfg,
		bulkMaxSize: bulkMaxSize,
		redactor:    redactor,
	}
}

// applyUnsigned wraps Requests into unsigned Envelopes and forwards to the
// backend. Signed transaction routes use applyRequests instead; signing always
// remains client-side.
func (s *Server) applyUnsigned(ctx context.Context, idempotencyKey string, reqs ...*servicepb.Request) ([]*commonpb.Log, error) {
	result, err := s.backend.Apply(ctx, servicepb.UnsignedApplyRequest(idempotencyKey, reqs...))
	if err != nil {
		return nil, err
	}

	receiptState(ctx).record(result)

	return result.Logs, nil
}

// applyRequests never signs or reserializes a client's payload. PeekBatch is
// non-authoritative inspection: matching the full batch prevents route/scope
// tunneling, and backend.Apply still verifies the original signature and policy.
func (s *Server) applyRequests(ctx context.Context, key string, requests ...*servicepb.Request) ([]*commonpb.Log, error) {
	envelope := signedBatchFromContext(ctx)
	if envelope == nil {
		return s.applyUnsigned(ctx, key, requests...)
	}
	apply := servicepb.SignedApplyRequest(envelope)
	batch, err := servicepb.PeekBatch(apply)
	if err != nil || !proto.Equal(batch, &servicepb.ApplyBatch{IdempotencyKey: key, Requests: requests}) {
		return nil, signing.ErrInvalidSignature
	}
	result, err := s.backend.Apply(ctx, apply)
	if err != nil {
		return nil, err
	}

	receiptState(ctx).record(result)

	return result.Logs, nil
}

//go:generate mockgen -write_source_comment=false -write_package_comment=false -source server.go -destination backend_generated_test.go -typed -package http Backend

type Backend interface {
	ctrl.Controller
	GetClusterState(context context.Context) (*clusterpb.ClusterState, error)
	IsHealthy() bool
	IsReady() bool
	NotReadyReasons() []string
	IsClusterReady() bool
	NotClusterReadyReasons() []string
}

type DefaultBackend struct {
	ctrl.Controller

	Node *node.Node
}

func (b *DefaultBackend) GetClusterState(ctx context.Context) (*clusterpb.ClusterState, error) {
	return b.Node.GetClusterState(ctx)
}

func (b *DefaultBackend) IsHealthy() bool {
	return b.Node.IsHealthy()
}

// IsReady returns true once the local Raft loop has started, regardless of
// whether a leader has been elected. This is the StatefulSet readiness gate:
// it must return true even during a cold-start where quorum is not yet
// achievable, otherwise OrderedReady deadlocks the cluster on first boot.
// Use IsClusterReady for the stricter "the node can actually serve traffic"
// signal.
func (b *DefaultBackend) IsReady() bool {
	return b.Node.IsStarted()
}

// NotReadyReasons returns a list of human-readable reasons why the node is not
// ready (i.e. its Raft loop has not started yet). Returns nil when the node is
// ready.
func (b *DefaultBackend) NotReadyReasons() []string {
	if !b.Node.IsStarted() {
		return []string{"raft loop has not started"}
	}

	return nil
}

// IsClusterReady returns true when the node is part of a healthy cluster: the
// local Raft state machine is connected (leader or follower) and a leader has
// been elected. Disk and clock skew gate writes (see admission), not cluster
// readiness. This is the strict signal for "this node can serve
// cluster-dependent traffic"; expose it on /clusterz for monitoring and
// clients that need cluster-availability semantics.
func (b *DefaultBackend) IsClusterReady() bool {
	return b.Node.IsHealthy() && b.Node.GetLeader() != 0
}

// NotClusterReadyReasons returns a list of human-readable reasons why the
// cluster-readiness check is failing. Returns nil when IsClusterReady is true.
func (b *DefaultBackend) NotClusterReadyReasons() []string {
	var reasons []string
	if !b.Node.IsHealthy() {
		reasons = append(reasons, "raft state machine is not healthy")
	}
	if b.Node.GetLeader() == 0 {
		reasons = append(reasons, "no leader elected")
	}

	return reasons
}

var _ Backend = (*DefaultBackend)(nil)

func NewDefaultBackend(node *node.Node, ctrl ctrl.Controller) *DefaultBackend {
	return &DefaultBackend{
		Node:       node,
		Controller: ctrl,
	}
}
