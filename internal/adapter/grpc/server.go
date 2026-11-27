package grpc

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"runtime/debug"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/aws/smithy-go"
	"github.com/soheilhy/cmux"
	"go.etcd.io/raft/v3"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	ggrpc "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/encoding"
	_ "google.golang.org/grpc/encoding/proto"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/adapter/apitrace"
	internalauth "github.com/formancehq/ledger/v3/internal/adapter/auth"
	"github.com/formancehq/ledger/v3/internal/adapter/grpcerr"
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/crypto/signing"
	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/infra/node"
	"github.com/formancehq/ledger/v3/internal/infra/plan"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/infra/transport"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// vtFallbackCodec is a gRPC codec that uses vtprotobuf when available
// and falls back to standard proto.Marshal/Unmarshal otherwise.
// This is necessary because the process registers a single global codec,
// and non-VT messages (e.g. OpenTelemetry OTLP) must still work.
type vtFallbackCodec struct{}

func (vtFallbackCodec) Name() string { return "proto" }

func (vtFallbackCodec) Marshal(v any) ([]byte, error) {
	if m, ok := v.(interface{ MarshalVT() ([]byte, error) }); ok {
		return m.MarshalVT()
	}

	if m, ok := v.(proto.Message); ok {
		return proto.Marshal(m)
	}

	return nil, fmt.Errorf("failed to marshal: %T is not a proto.Message", v)
}

func (vtFallbackCodec) Unmarshal(data []byte, v any) error {
	if m, ok := v.(interface{ UnmarshalVT([]byte) error }); ok {
		return m.UnmarshalVT(data)
	}

	if m, ok := v.(proto.Message); ok {
		return proto.Unmarshal(data, m)
	}

	return fmt.Errorf("failed to unmarshal: %T is not a proto.Message", v)
}

func init() {
	encoding.RegisterCodec(vtFallbackCodec{})
}

// baseServer holds the listener and one or both gRPC servers.
//
// Modes:
//   - tlsCfg == nil, acceptPlaintext == true  → plaintext only (TLS disabled).
//   - tlsCfg != nil, acceptPlaintext == false → TLS only (TLS required).
//   - tlsCfg != nil, acceptPlaintext == true  → dual listener via cmux
//     (TLS optional, used as a transitional state during a TLS toggle).
//
// In dual mode, both servers share the same registered services via the
// multiRegistrar returned by GetServer.
type baseServer struct {
	tlsServer       *ggrpc.Server
	plaintextServer *ggrpc.Server
	tlsConfig       *tls.Config

	listener net.Listener
	// listened records that Listen bound the port. closeListener clears
	// listener but never this flag, so Serve can tell a shutdown that beat the
	// serve goroutine apart from a Serve that was never preceded by a Listen.
	listened bool
	mu       sync.Mutex

	// injected is a listener bound by the caller, set by WithListener. When it
	// is present Listen adopts it instead of binding host:port. Held apart from
	// listener so closeListener cannot resurrect it: an adopted listener is
	// one-shot, and a second Listen on the same server must not hand a closed
	// socket to Serve.
	injected net.Listener

	logger logging.Logger
	host   string // bind host; empty means "0.0.0.0"
	port   int
	name   string

	validatePublicRPCPolicies bool
}

// multiRegistrar fans out RegisterService calls to every underlying gRPC
// server. It implements grpc.ServiceRegistrar.
type multiRegistrar struct {
	servers []*ggrpc.Server
}

func (m *multiRegistrar) RegisterService(desc *ggrpc.ServiceDesc, impl any) {
	for _, s := range m.servers {
		s.RegisterService(desc, impl)
	}
}

// underlying returns the non-nil grpc.Server instances backing this server.
func (s *baseServer) underlying() []*ggrpc.Server {
	servers := make([]*ggrpc.Server, 0, 2)
	if s.tlsServer != nil {
		servers = append(servers, s.tlsServer)
	}

	if s.plaintextServer != nil {
		servers = append(servers, s.plaintextServer)
	}

	return servers
}

// GetServer returns a grpc.ServiceRegistrar that registers handlers on every
// underlying gRPC server (one or two, depending on the TLS mode).
func (s *baseServer) GetServer() ggrpc.ServiceRegistrar {
	return &multiRegistrar{servers: s.underlying()}
}

// registerReflection enables gRPC reflection on every underlying server.
func (s *baseServer) registerReflection() {
	for _, srv := range s.underlying() {
		reflection.Register(srv)
	}
}

// Listen binds the server's port, or adopts the listener WithListener supplied.
//
// It returns the bind error synchronously so callers can fail startup with a
// proper error. This used to happen inside the serving goroutine, where the
// only way to report it was panic(err) — which killed the process and, in the
// e2e suites, destroyed the report of the spec that was actually failing
// (EN-1784).
func (s *baseServer) Listen() error {
	if s.validatePublicRPCPolicies {
		for _, srv := range s.underlying() {
			if err := validatePublicRPCPolicies(srv.GetServiceInfo()); err != nil {
				return fmt.Errorf("%s authentication policy validation failed: %w", s.name, err)
			}
		}
	}

	host := s.host
	if host == "" {
		host = "0.0.0.0"
	}

	lis := s.injected
	if lis == nil {
		var err error

		lis, err = net.Listen("tcp4", fmt.Sprintf("%s:%d", host, s.port))
		if err != nil {
			return fmt.Errorf("failed to listen on %s:%d: %w", host, s.port, err)
		}
	}

	s.mu.Lock()
	s.listener = lis
	s.listened = true
	s.mu.Unlock()

	s.logger.
		WithFields(map[string]any{
			"addr":      lis.Addr().String(),
			"tls":       s.tlsServer != nil,
			"plaintext": s.plaintextServer != nil,
			"adopted":   s.injected != nil,
		}).
		Infof("Starting %s server", s.name)

	return nil
}

// Serve serves the listener bound by Listen and blocks until the server stops.
//
// serveSingle and serveDual already tolerate ErrServerStopped and
// net.ErrClosed, so a normal shutdown returns nil.
func (s *baseServer) Serve() error {
	s.mu.Lock()
	lis, listened := s.listener, s.listened
	s.mu.Unlock()

	if !listened {
		return fmt.Errorf("%s server: Serve called before a successful Listen", s.name)
	}

	if lis == nil {
		// Stop closed the listener before this call was scheduled. Callers run
		// Serve on its own goroutine, so a startup that fails in a later hook
		// reaches Stop first. That is a normal shutdown, not a failure.
		return nil
	}

	switch {
	case s.tlsServer != nil && s.plaintextServer != nil:
		return s.serveDual(lis)
	case s.tlsServer != nil:
		return s.serveSingle(s.tlsServer, lis)
	default:
		return s.serveSingle(s.plaintextServer, lis)
	}
}

func (s *baseServer) serveSingle(server *ggrpc.Server, lis net.Listener) error {
	if err := server.Serve(lis); err != nil && !errors.Is(err, ggrpc.ErrServerStopped) && !errors.Is(err, net.ErrClosed) {
		return fmt.Errorf("%s server failed: %w", s.name, err)
	}

	return nil
}

// serveDual multiplexes TLS and plaintext connections on the same listener
// via cmux. TLS connections are routed to s.tlsServer, which performs the
// handshake through gRPC transport credentials. Plaintext HTTP/2 connections
// are routed to s.plaintextServer.
func (s *baseServer) serveDual(lis net.Listener) error {
	m := cmux.New(lis)
	tlsListener := m.Match(cmux.TLS())
	plainListener := m.Match(cmux.HTTP2())

	errCh := make(chan error, 3)

	go func() {
		errCh <- s.tlsServer.Serve(tlsListener)
	}()

	go func() {
		errCh <- s.plaintextServer.Serve(plainListener)
	}()

	go func() {
		errCh <- m.Serve()
	}()

	// Wait for the first goroutine to exit. Any error other than the
	// expected shutdown errors is surfaced.
	for range 3 {
		err := <-errCh
		if err != nil && !errors.Is(err, ggrpc.ErrServerStopped) && !errors.Is(err, net.ErrClosed) && !errors.Is(err, cmux.ErrServerClosed) {
			// cmux returns ErrServerClosed-like errors when the listener
			// is closed; tolerate them.
			if err.Error() == "mux: listener closed" {
				continue
			}

			return fmt.Errorf("%s server failed: %w", s.name, err)
		}
	}

	return nil
}

func (s *baseServer) stopImmediate() {
	for _, srv := range s.underlying() {
		srv.Stop()
	}
}

func (s *baseServer) stopGraceful(timeout time.Duration) {
	done := make(chan struct{})

	go func() {
		var wg sync.WaitGroup

		for _, srv := range s.underlying() {
			wg.Add(1)

			go func(srv *ggrpc.Server) {
				defer wg.Done()
				srv.GracefulStop()
			}(srv)
		}

		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(timeout):
		s.logger.Infof("Graceful stop timed out, forcing stop")
		s.stopImmediate()
		<-done
	}
}

func (s *baseServer) closeListener() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.listener != nil {
		_ = s.listener.Close()
		s.listener = nil
	}
}

// RaftServer is the gRPC server for Raft transport (internal inter-node communication).
type RaftServer struct {
	*baseServer
}

func (s *RaftServer) Stop() error {
	s.logger.Infof("Stopping %s server", s.name)
	s.stopImmediate()
	s.closeListener()

	return nil
}

// ServiceServer is the gRPC server for service API (external client-facing).
type ServiceServer struct {
	*baseServer
}

// Stop gracefully shuts down the service server, waiting up to 2 seconds for
// in-flight handlers to complete before forcing a stop. This prevents panics
// from handlers accessing resources (e.g. pebble) that are closed after the
// gRPC server stops.
func (s *ServiceServer) Stop() error {
	s.logger.Infof("Stopping %s server", s.name)
	s.stopGraceful(2 * time.Second)
	s.closeListener()

	return nil
}

// newCorrelationID returns a short hex token. It is mentioned in the
// generic error message returned to clients and logged alongside the
// raw cause server-side, so ops can grep the logs for the same string
// the user reports.
func newCorrelationID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		// rand.Read returning an error on a server is exceptional. Fall
		// back to a non-secret deterministic token so the caller still
		// has SOMETHING to quote.
		return fmt.Sprintf("ts-%d", time.Now().UnixNano())
	}

	return hex.EncodeToString(b[:])
}

// handlePanic records a panic with its stack trace on the current OTel
// span, logs it server-side, and returns a SANITIZED error to the
// caller. The raw panic value and stack used to be embedded in the
// gRPC error message — internal file paths, goroutine state, and
// invariant strings disclosed to any client (#326). We now only return
// a generic codes.Internal carrying a correlation ID; ops resolves
// `correlation_id=<id>` against the logs.
func handlePanic(ctx context.Context, logger logging.Logger, r any, stack []byte) error {
	correlationID := newCorrelationID()
	fields := apitrace.Fields(ctx)
	fields["correlation_id"] = correlationID
	logger.WithFields(fields).Errorf("gRPC handler panicked: %v\n%s", r, stack)

	trace.SpanFromContext(ctx).SetAttributes(attribute.String("correlation_id", correlationID))
	apitrace.RecordPanic(ctx, r, stack)

	return status.Errorf(codes.Internal, "internal server error (correlation ID: %s)", correlationID)
}

// recoveryInterceptor catches panics and records stack traces on the OTel span.
func recoveryInterceptor(logger logging.Logger) ggrpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *ggrpc.UnaryServerInfo, handler ggrpc.UnaryHandler) (resp any, err error) {
		defer func() {
			if r := recover(); r != nil {
				err = handlePanic(ctx, logger, r, debug.Stack())
			}
		}()

		return handler(ctx, req)
	}
}

// recoveryStreamInterceptor catches panics in streaming RPCs and records stack traces on the OTel span.
func recoveryStreamInterceptor(logger logging.Logger) ggrpc.StreamServerInterceptor {
	return func(srv any, ss ggrpc.ServerStream, info *ggrpc.StreamServerInfo, handler ggrpc.StreamHandler) (err error) {
		defer func() {
			if r := recover(); r != nil {
				err = handlePanic(ss.Context(), logger, r, debug.Stack())
			}
		}()

		return handler(srv, ss)
	}
}

// loggingInterceptor logs every unary RPC with method, duration, and status code.
func loggingInterceptor(logger logging.Logger, slowThreshold time.Duration) ggrpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *ggrpc.UnaryServerInfo, handler ggrpc.UnaryHandler) (any, error) {
		start := time.Now()
		resp, err := handler(ctx, req)
		duration := time.Since(start)

		fields := map[string]any{
			"method":   info.FullMethod,
			"duration": duration.String(),
			"code":     status.Code(err).String(),
		}
		requestLogger := logger.WithContext(ctx)
		switch {
		case err != nil:
			fields["error"] = err.Error()
			requestLogger.WithFields(fields).Errorf("gRPC call failed")
		case duration > slowThreshold:
			fields["slow"] = true
			requestLogger.WithFields(fields).Infof("gRPC call slow")
		default:
			if logger.Enabled(logging.TraceLevel) {
				requestLogger.WithFields(fields).Tracef("gRPC call")
			}
		}

		return resp, err
	}
}

// loggingStreamInterceptor logs every streaming RPC with method, duration, and status code.
func loggingStreamInterceptor(logger logging.Logger, slowThreshold time.Duration) ggrpc.StreamServerInterceptor {
	return func(srv any, ss ggrpc.ServerStream, info *ggrpc.StreamServerInfo, handler ggrpc.StreamHandler) error {
		start := time.Now()
		err := handler(srv, ss)
		duration := time.Since(start)

		code := status.Code(err)
		fields := map[string]any{
			"method":   info.FullMethod,
			"duration": duration.String(),
			"code":     code.String(),
		}
		requestLogger := logger.WithContext(ss.Context())
		switch {
		case err != nil && code != codes.Canceled && code != codes.DeadlineExceeded:
			fields["error"] = err.Error()
			requestLogger.WithFields(fields).Errorf("gRPC stream failed")
		case err != nil:
			if logger.Enabled(logging.TraceLevel) {
				fields["error"] = err.Error()
				requestLogger.WithFields(fields).Tracef("gRPC stream canceled")
			}
		case duration > slowThreshold:
			fields["slow"] = true
			requestLogger.WithFields(fields).Infof("gRPC stream slow")
		default:
			if logger.Enabled(logging.TraceLevel) {
				requestLogger.WithFields(fields).Tracef("gRPC stream")
			}
		}

		return err
	}
}

// errorConversionInterceptor converts known errors to proper gRPC status codes.
func errorConversionInterceptor(logger logging.Logger) ggrpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *ggrpc.UnaryServerInfo, handler ggrpc.UnaryHandler) (any, error) {
		resp, err := handler(ctx, req)
		if err != nil {
			err = convertToGRPCErrorWithContext(ctx, err, logger)
			if trailer := maintenanceRetryPushback(err); trailer != nil {
				if trailerErr := ggrpc.SetTrailer(ctx, trailer); trailerErr != nil {
					logger.Errorf("setting maintenance retry pushback: %v", trailerErr)
				}
			}
		}

		return resp, err
	}
}

// errorConversionStreamInterceptor converts known errors to proper gRPC status codes for streaming RPCs.
func errorConversionStreamInterceptor(logger logging.Logger) ggrpc.StreamServerInterceptor {
	return func(srv any, ss ggrpc.ServerStream, info *ggrpc.StreamServerInfo, handler ggrpc.StreamHandler) error {
		err := handler(srv, ss)
		if err != nil {
			err = convertToGRPCErrorWithContext(ss.Context(), err, logger)
			if trailer := maintenanceRetryPushback(err); trailer != nil {
				ss.SetTrailer(trailer)
			}
		}

		return err
	}
}

// convertToGRPCError converts known errors to proper gRPC status errors.
// The bulk of the work is delegated to classifiableToGRPCStatus: any error
// that declares its own ErrorKind (every typed *Err* and BusinessError itself,
// plus the transport and read-path guards that carry no public reason) flows
// through a single exhaustive Kind switch. The remaining branches below cover
// unclassified errors (signing, raft, AWS smithy, etc.).
// Unmapped errors are logged with a correlation ID and replaced with a
// generic codes.Unknown so internal implementation details (Pebble
// strings, file paths, invariant messages) are not disclosed to API
// clients (#326).
func convertToGRPCError(err error, logger logging.Logger) error {
	return convertToGRPCErrorWithContext(context.Background(), err, logger)
}

func convertToGRPCErrorWithContext(ctx context.Context, err error, logger logging.Logger) error {
	return deadlineCancellationToDeadlineExceeded(ctx, classifyGRPCError(ctx, err, logger))
}

// deadlineCancellationToDeadlineExceeded reports a Canceled status as
// DeadlineExceeded once the incoming deadline has passed. grpc-go cancels a
// handler's context from its own deadline timer, which can fire before the
// context's deadline timer; a forwarded call then fails with Canceled although
// nobody cancelled it. grpc-go's client applies the same rule to RST_STREAM.
func deadlineCancellationToDeadlineExceeded(ctx context.Context, err error) error {
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.Canceled {
		return err
	}
	deadline, ok := ctx.Deadline()
	if !ok || time.Now().Before(deadline) {
		return err
	}
	converted := st.Proto()
	converted.Code = int32(codes.DeadlineExceeded)

	return status.FromProto(converted).Err()
}

func classifyGRPCError(ctx context.Context, err error, logger logging.Logger) error {
	// Re-emit decoded statuses verbatim: outer routing context is diagnostic,
	// not part of the upstream public message.
	if st := grpcerr.OriginalStatus(err); st != nil {
		return st.Err()
	}

	// Already a gRPC status error, return as-is
	if _, ok := status.FromError(err); ok {
		return err
	}

	// Preserve signing rejection identity across a follower forwarding hop.
	if st := grpcerr.SigningStatus(err); st != nil {
		return st.Err()
	}
	if errors.Is(err, signing.ErrKeyAlgorithmMismatch) {
		return status.Error(codes.PermissionDenied, err.Error())
	}
	if errors.Is(err, signing.ErrUnsupportedAlgorithm) {
		return status.Error(codes.FailedPrecondition, err.Error())
	}

	// A RemoveNode response can outlive the Raft mutation it initiated: the
	// ConfChange is committed before the async FSM batch makes the durable
	// removed-member tombstone visible. Preserve that distinction on the wire
	// so clients know membership already changed and can verify the postcondition.
	if removalCommitted, ok := errors.AsType[*node.RemoveNodeCommittedError](err); ok {
		st := status.New(codes.Unavailable, removalCommitted.Error())

		detailed, detailErr := st.WithDetails(&errdetails.ErrorInfo{
			Reason: "RAFT_NODE_REMOVAL_COMMITTED",
			Domain: errorDomain,
			Metadata: map[string]string{
				"nodeId":         strconv.FormatUint(removalCommitted.NodeID, 10),
				"committedIndex": strconv.FormatUint(removalCommitted.CommittedIndex, 10),
			},
		})
		if detailErr == nil {
			return detailed.Err()
		}

		return st.Err()
	}

	// An operation on a node that is not a member, such as a refresh. Removal
	// does not return it: RemoveNode verifies that no unapplied entry would add
	// an absent node and then succeeds, or fails with FailedPrecondition. Older
	// servers returned NotFound for an absent removal target.
	if errors.Is(err, node.ErrNodeNotInCluster) {
		st := status.New(codes.NotFound, err.Error())

		detailed, detailErr := st.WithDetails(&errdetails.ErrorInfo{
			Reason: "RAFT_NODE_NOT_IN_CLUSTER",
			Domain: errorDomain,
		})
		if detailErr == nil {
			return detailed.Err()
		}

		return st.Err()
	}

	// Convert context deadline/cancellation from internal timeouts (e.g. proposeTimeout)
	// to Unavailable so the client retry policy handles them.
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return status.Error(codes.Unavailable, err.Error())
	}

	// A proposal requiring a capability that a current member cannot apply has
	// not entered Raft. Callers can retry after the rolling upgrade and
	// replicated activation complete, using the same idempotency key.
	if errors.Is(err, capabilities.ErrCapabilityUnsupported) || errors.Is(err, capabilities.ErrActivationPending) {
		st := status.New(codes.Unavailable, "required capability is unavailable during cluster upgrade")
		detailed, detailErr := st.WithDetails(&errdetails.ErrorInfo{
			Reason: "CAPABILITY_UNAVAILABLE",
			Domain: errorDomain,
		})
		if detailErr == nil {
			return detailed.Err()
		}

		return st.Err()
	}

	// Convert Raft transient errors to Unavailable (client should retry).
	// ErrStopped: the local Raft run ended before a cluster command completed.
	// A retry can route to another live node while this one restarts.
	// ErrProposalDropped: the leader lost leadership while processing the proposal.
	// ErrLeadershipLost: the proposal was truncated by a later term, so it did
	// not commit — retrying re-applies it exactly once.
	// ErrNotLeader/ErrNodeSyncing: node cannot serve the request right now.
	// ErrTransferLeaderTimeout: leadership transfer did not complete in time.
	// ErrNoLeader: target peer doesn't know who the leader is yet (election
	// still in progress, or it just joined and hasn't received the heartbeat).
	// ErrNodeNotReachable: forwarder lost its conn-pool entry for the target
	// peer (network partition / pod restart in flight). Recovers as soon as
	// the pool re-converges.
	if errors.Is(err, raft.ErrStopped) ||
		errors.Is(err, raft.ErrProposalDropped) ||
		errors.Is(err, node.ErrLeadershipLost) ||
		errors.Is(err, node.ErrNotLeader) ||
		errors.Is(err, node.ErrNodeSyncing) ||
		errors.Is(err, node.ErrTransferLeaderTimeout) ||
		errors.Is(err, commonpb.ErrNoLeader) ||
		errors.Is(err, plan.ErrCacheHorizonExceeded) ||
		errors.Is(err, ErrNodeNotReachable) {
		return status.Error(codes.Unavailable, err.Error())
	}

	// Convert leadership transfer client errors to FailedPrecondition.
	if errors.Is(err, node.ErrUnknownTransferee) ||
		errors.Is(err, node.ErrLearnerNotEligible) {
		return status.Error(codes.FailedPrecondition, err.Error())
	}

	// Backup-destination busy: stable retry signal so clients can distinguish
	// a normal concurrent-backup rejection from an opaque server error. The
	// FSM Start path rejects duplicate destinations and duplicate job_ids;
	// both surface here through state's typed sentinels.
	if errors.Is(err, state.ErrBackupInProgress) ||
		errors.Is(err, state.ErrBackupJobIDCollision) {
		return status.Error(codes.FailedPrecondition, err.Error())
	}

	// Convert ErrNodeAlreadyInCluster to AlreadyExists (idempotent AddLearner).
	if errors.Is(err, node.ErrNodeAlreadyInCluster) {
		return status.Error(codes.AlreadyExists, err.Error())
	}

	// EN-1436: stale raft Progress (non-zero Match for a node whose caller
	// cannot own that state) is a precondition failure, not an idempotent
	// success. The bootstrap JoinAsLearner path builds its own richer status
	// (with the STALE_RAFT_PROGRESS detail and remediation); this generic
	// mapping covers the admin cluster.AddLearner path.
	if errors.Is(err, node.ErrNodeStaleProgress) {
		return status.Error(codes.FailedPrecondition, err.Error())
	}

	// A force removal refused because an unapplied ConfChange would re-add
	// the node succeeds after the operator removes the other unreachable
	// voters and the change applies.
	if errors.Is(err, node.ErrForceRemovePendingConfChange) {
		return status.Error(codes.FailedPrecondition, err.Error())
	}

	// A capability-dependent proposal is refused until the replicated policy
	// activates it and every member advertises support. This is an operator
	// precondition, not an unexpected server failure.
	if errors.Is(err, capabilities.ErrCapabilityUnsupported) {
		st, detailErr := status.New(codes.FailedPrecondition, capabilities.ErrCapabilityUnsupported.Error()).WithDetails(
			&errdetails.ErrorInfo{Reason: grpcerr.CapabilityUnsupportedReason, Domain: errorDomain})
		if detailErr == nil {
			return st.Err()
		}

		return status.Error(codes.FailedPrecondition, capabilities.ErrCapabilityUnsupported.Error())
	}
	if errors.Is(err, capabilities.ErrActivationPending) {
		st, detailErr := status.New(codes.Unavailable, capabilities.ErrActivationPending.Error()).WithDetails(
			&errdetails.ErrorInfo{Reason: grpcerr.CapabilityActivationPendingReason, Domain: errorDomain})
		if detailErr == nil {
			return st.Err()
		}

		return status.Error(codes.Unavailable, capabilities.ErrActivationPending.Error())
	}

	// Convert ErrNodeRemoved to FailedPrecondition (EN-1045 blacklist).
	if errors.Is(err, node.ErrNodeRemoved) {
		return status.Error(codes.FailedPrecondition, err.Error())
	}

	// Convert NotFoundError to NotFound
	if notFoundErr, ok := errors.AsType[*commonpb.NotFoundError](err); ok {
		return status.Error(codes.NotFound, notFoundErr.Error())
	}

	// Classified errors: anything that can name its own ErrorKind — every
	// typed *Err* and sentinel from the domain, a BusinessError carrying one,
	// a transport guard, a read-path argument check — flows through one
	// exhaustive Kind switch in classifiableToGRPCStatus. Kind is all the
	// status code needs; the Reason and its metadata are read there only from
	// the errors that own a public wire contract. The mirror catch-up guard
	// above adds a generic ErrorInfo solely to preserve forwarding semantics.
	if c, ok := errors.AsType[domain.Classifiable](err); ok {
		if c.Kind() == domain.KindInternal {
			recordGRPCInternalError(ctx, logger, err)
		}

		return classifiableToGRPCStatus(c).Err()
	}

	// Convert AWS S3/infrastructure errors to FailedPrecondition so clients
	// can distinguish infrastructure misconfiguration from application bugs.
	// APIError covers S3 API errors (NoSuchBucket, AccessDenied, etc.).
	// OperationError covers transport-level failures (DNS, connection refused).
	if apiErr, ok := errors.AsType[smithy.APIError](err); ok {
		st := status.New(codes.FailedPrecondition, err.Error())

		detailed, detailErr := st.WithDetails(&errdetails.ErrorInfo{
			Reason: "EXTERNAL_SERVICE_ERROR",
			Domain: errorDomain,
			Metadata: map[string]string{
				"code":    apiErr.ErrorCode(),
				"service": "s3",
			},
		})
		if detailErr == nil {
			return detailed.Err()
		}

		return st.Err()
	}

	if opErr, ok := errors.AsType[*smithy.OperationError](err); ok {
		st := status.New(codes.FailedPrecondition, err.Error())

		detailed, detailErr := st.WithDetails(&errdetails.ErrorInfo{
			Reason: "EXTERNAL_SERVICE_ERROR",
			Domain: errorDomain,
			Metadata: map[string]string{
				"service":   opErr.Service(),
				"operation": opErr.Operation(),
			},
		})
		if detailErr == nil {
			return detailed.Err()
		}

		return st.Err()
	}

	// Default: sanitize. The raw error may contain Pebble error strings,
	// file system paths, or internal invariant messages; do not leak any
	// of that to the client. Log server-side with a correlation ID and
	// return a generic Unknown.
	correlationID := recordGRPCInternalError(ctx, logger, err)

	return status.Errorf(codes.Unknown, "unknown server error (correlation ID: %s)", correlationID)
}

// internalGRPCError sanitizes a known internal read failure at its source while
// retaining Internal (the unmapped-error boundary deliberately uses Unknown).
func internalGRPCError(ctx context.Context, logger logging.Logger, err error) error {
	correlationID := recordGRPCInternalError(ctx, logger, err)

	return status.Errorf(codes.Internal, "internal server error (correlation ID: %s)", correlationID)
}

func recordGRPCInternalError(ctx context.Context, logger logging.Logger, err error) string {
	correlationID := newCorrelationID()
	fields := apitrace.Fields(ctx)
	fields["correlation_id"] = correlationID
	logger.WithContext(ctx).WithFields(fields).Errorf("Internal gRPC handler error: %v", err)
	apitrace.Stamp(ctx, correlationID, err)

	return correlationID
}

// Option configures a Raft or Service gRPC server.
type Option func(*baseServer)

// WithListener makes the server serve a listener the caller already bound,
// instead of binding host:port itself in Listen.
//
// The server takes ownership: Stop closes the listener like any it bound
// itself. host and port stay meaningful for logs and for the address the node
// advertises to its peers, so an injected listener must be bound to the same
// port the configuration names — nothing re-derives the advertised address
// from listener.Addr().
func WithListener(listener net.Listener) Option {
	return func(bs *baseServer) {
		bs.injected = listener
	}
}

var infrastructureRPCMethods = map[string]struct{}{
	"/grpc.health.v1.Health/Check":                                   {},
	"/grpc.health.v1.Health/List":                                    {},
	"/grpc.health.v1.Health/Watch":                                   {},
	"/grpc.reflection.v1.ServerReflection/ServerReflectionInfo":      {},
	"/grpc.reflection.v1alpha.ServerReflection/ServerReflectionInfo": {},
}

func isInfrastructureRPCMethod(fullMethod string) bool {
	_, ok := infrastructureRPCMethods[fullMethod]

	return ok
}

func validatePublicRPCPolicies(services map[string]ggrpc.ServiceInfo) error {
	unregisteredPolicies := commonpb.AllRPCAuthPolicies()
	for serviceName, service := range services {
		for _, method := range service.Methods {
			fullMethod := "/" + serviceName + "/" + method.Name
			if isInfrastructureRPCMethod(fullMethod) {
				continue
			}

			if _, err := commonpb.RPCAuthPolicyForMethod(fullMethod); err != nil {
				return err
			}

			delete(unregisteredPolicies, fullMethod)
		}
	}

	if len(unregisteredPolicies) > 0 {
		methods := make([]string, 0, len(unregisteredPolicies))
		for method := range unregisteredPolicies {
			methods = append(methods, method)
		}
		slices.Sort(methods)

		return fmt.Errorf("authentication policy has no registered RPC: %s", methods[0])
	}

	return nil
}

// buildBaseServer constructs the baseServer fields shared by RaftServer and
// ServiceServer. It instantiates one or two underlying gRPC servers based on
// the (tlsCfg, acceptPlaintext) combination.
//
// host controls the bind address; empty defaults to "0.0.0.0" (every
// interface). Restore mode passes "127.0.0.1" to keep the destructive RPCs
// off the public network unless an operator explicitly opts in.
//
// Invariant: at least one of (tlsCfg != nil, acceptPlaintext) must hold.
func buildBaseServer(name, host string, port int, logger logging.Logger, tlsCfg *tls.Config, acceptPlaintext bool, opts []ggrpc.ServerOption) (*baseServer, error) {
	if tlsCfg == nil && !acceptPlaintext {
		return nil, fmt.Errorf("%s: cannot construct server with neither TLS nor plaintext enabled", name)
	}

	bs := &baseServer{
		host:      host,
		port:      port,
		logger:    logger,
		name:      name,
		tlsConfig: tlsCfg,
	}

	if tlsCfg != nil {
		bs.tlsServer = ggrpc.NewServer(append(slices.Clone(opts), ggrpc.Creds(credentials.NewTLS(tlsCfg)))...)
	}

	if acceptPlaintext {
		bs.plaintextServer = ggrpc.NewServer(opts...)
	}

	return bs, nil
}

// NewRaftServer creates a new gRPC server for Raft transport (internal).
// This server is optimized for high-throughput inter-node communication
// and does not include OpenTelemetry instrumentation to minimize overhead.
//
// (tlsCfg, acceptPlaintext) maps to the TLS mode:
//   - (nil, true):  plaintext only
//   - (cfg, false): TLS only
//   - (cfg, true):  dual listener (cmux), used as a transitional state
//
// clusterSecret guards TLS RPCs on this server (transport stream + snapshot
// service). When empty, the server runs unauthenticated — historical default,
// matches single-node setups that never set --cluster-secret. When set, the
// caller MUST present `authorization: Bearer <clusterSecret>` on every TLS call
// or the RPC is rejected with codes.Unauthenticated (#310). Optional-mode
// plaintext calls are admitted only for legacy peers during migration. The service peer
// listener uses a separate x-ledger-peer-auth metadata value; this server is
// the Raft-plane listener and keeps the standard authorization header.
func NewRaftServer(port int, logger logging.Logger, tlsCfg *tls.Config, acceptPlaintext bool, clusterSecret string, opts ...Option) (*RaftServer, error) {
	serverOpts := []ggrpc.ServerOption{
		ggrpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 5 * time.Second, PermitWithoutStream: true}),
		ggrpc.InitialWindowSize(transport.GRPCInitialWindowSize),
		ggrpc.InitialConnWindowSize(transport.GRPCInitialConnWindowSize),
		ggrpc.ReadBufferSize(transport.GRPCReadBufferSize),
		ggrpc.WriteBufferSize(transport.GRPCWriteBufferSize),
		ggrpc.MaxRecvMsgSize(transport.GRPCMaxMsgSize),
		ggrpc.MaxSendMsgSize(transport.GRPCMaxMsgSize),
	}

	if unary, stream := raftAuthInterceptors(clusterSecret); unary != nil {
		serverOpts = append(serverOpts,
			ggrpc.ChainUnaryInterceptor(unary),
			ggrpc.ChainStreamInterceptor(stream),
		)
	}

	bs, err := buildBaseServer("Raft gRPC", "", port, logger, tlsCfg, acceptPlaintext, serverOpts)
	if err != nil {
		return nil, err
	}

	for _, opt := range opts {
		opt(bs)
	}

	srv := &RaftServer{baseServer: bs}
	srv.registerReflection()

	return srv, nil
}

// serviceMaxMsgSize caps a message on the PUBLIC service plane. It is
// deliberately its own constant rather than transport.GRPCMaxMsgSize: that one
// is the internal Raft/snapshot transport envelope, sized for chunked snapshot
// streaming between nodes, and the public request contract must be able to move
// without changing how peers replicate (EN-1829).
//
// This is a transport backstop, not the metadata contract. What a caller may
// store as metadata is bounded by the replicated cluster policy
// (domain.MetadataLimits), enforced identically for HTTP, public gRPC, bulk and
// mirror admission — a transport cap cannot express per-entry or per-entity
// bounds, and a caller under this cap can still be rejected by those ceilings.
//
// The value stays at 64 MiB because RestoreService streams restore payloads on
// this same server (see server_restore.go): lowering it to the HTTP body cap
// would break restore.
const serviceMaxMsgSize = 64 << 20

// ServiceAuthPolicy selects the startup authentication-policy validation for
// the services registered by the caller.
type ServiceAuthPolicy uint8

const (
	ServiceAuthPolicyPublic ServiceAuthPolicy = iota + 1
	ServiceAuthPolicyPeer
	ServiceAuthPolicyRestore
)

// NewServiceServer builds the shared public/restore transport and interceptor
// chain. Public mode evaluates credentials and enforces generated auth policies
// before invoking handlers, and validates that registered methods and policies
// match exactly before Listen binds. Restore mode does not install the JWT
// interceptors and is outside the BucketService and ClusterService inventory.
// See NewRaftServer for the (tlsCfg, acceptPlaintext) semantics.
func NewServiceServer(authPolicy ServiceAuthPolicy, authCfg internalauth.AuthConfig, host string, port int, logger logging.Logger, debug bool, slowThreshold time.Duration, tlsCfg *tls.Config, acceptPlaintext bool, opts ...Option) (*ServiceServer, error) {
	if authPolicy != ServiceAuthPolicyPublic && authPolicy != ServiceAuthPolicyPeer && authPolicy != ServiceAuthPolicyRestore {
		return nil, fmt.Errorf("unknown service authentication policy %d", authPolicy)
	}

	// Recovery interceptor must be first (outermost) to catch panics from all handlers.
	// Logging is placed before error conversion so that on the response path
	// (innermost-first), error conversion runs first and logging sees the
	// proper gRPC status code instead of "Unknown" for domain errors.
	unaryInterceptors := []ggrpc.UnaryServerInterceptor{
		recoveryInterceptor(logger),
		loggerInterceptor(logger),
		consistencyInterceptor(),
		loggingInterceptor(logger, slowThreshold),
		errorConversionInterceptor(logger),
		protocolVersionInterceptor(),
	}
	streamInterceptors := []ggrpc.StreamServerInterceptor{
		recoveryStreamInterceptor(logger),
		loggerStreamInterceptor(logger),
		consistencyStreamInterceptor(),
		loggingStreamInterceptor(logger, slowThreshold),
		errorConversionStreamInterceptor(logger),
		protocolVersionStreamInterceptor(),
	}
	if authPolicy == ServiceAuthPolicyPublic || authPolicy == ServiceAuthPolicyPeer {
		peerOnly := authPolicy == ServiceAuthPolicyPeer
		// Stamp the query-profile clock before authentication so profiled reads
		// measure the same preparation span as their HTTP counterparts.
		unaryInterceptors = append(unaryInterceptors, queryProfileClockUnaryInterceptor(logger, slowThreshold), authUnaryInterceptor(authCfg, peerOnly))
		streamInterceptors = append(streamInterceptors, queryProfileClockStreamInterceptor(logger, slowThreshold), authStreamInterceptor(authCfg, peerOnly))
	}

	serverOpts := []ggrpc.ServerOption{
		ggrpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 5 * time.Second, PermitWithoutStream: true}),
		ggrpc.StatsHandler(otelgrpc.NewServerHandler()),
		ggrpc.InitialWindowSize(transport.GRPCInitialWindowSize),
		ggrpc.InitialConnWindowSize(transport.GRPCInitialConnWindowSize),
		ggrpc.ReadBufferSize(transport.GRPCReadBufferSize),
		ggrpc.WriteBufferSize(transport.GRPCWriteBufferSize),
		ggrpc.MaxRecvMsgSize(serviceMaxMsgSize),
		ggrpc.MaxSendMsgSize(serviceMaxMsgSize),
		ggrpc.ChainUnaryInterceptor(unaryInterceptors...),
		ggrpc.ChainStreamInterceptor(streamInterceptors...),
	}

	bs, err := buildBaseServer("Service gRPC", host, port, logger, tlsCfg, acceptPlaintext, serverOpts)
	if err != nil {
		return nil, err
	}

	for _, opt := range opts {
		opt(bs)
	}
	bs.validatePublicRPCPolicies = authPolicy == ServiceAuthPolicyPublic || authPolicy == ServiceAuthPolicyPeer

	srv := &ServiceServer{baseServer: bs}
	srv.registerReflection()

	return srv, nil
}
