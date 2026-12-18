package testserver

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/proto/clusterbootstrappb"
	"github.com/formancehq/ledger/v3/internal/proto/rafttransportpb"
	"github.com/formancehq/ledger/v3/internal/proto/snapshotpb"
)

// MessageInterceptor allows intercepting messages between nodes
// Return true to allow the message to pass through, false to block it.
type MessageInterceptor interface {
	// InterceptRequest is called for each outgoing message from a node
	// fromNodeID: the ID of the node sending the message (1-based)
	// toNodeID: the ID of the node receiving the message (1-based)
	// msg: the Raft message being sent
	// Returns true to allow the message, false to block it
	InterceptRequest(msg *raftpb.Message) bool
}

type MessageInterceptorFunc func(msg *raftpb.Message) bool

func (f MessageInterceptorFunc) InterceptRequest(msg *raftpb.Message) bool {
	return f(msg)
}

// PrepareSnapshotInterceptor decides whether a PrepareSnapshot call reaches
// the backend node. Returning false holds the call until the requester gives
// up, which keeps the requester mid-sync: its WAL already carries the
// leader's snapshot while its store does not.
type PrepareSnapshotInterceptor func(req *snapshotpb.PrepareSnapshotRequest) bool

// Gateway is a gRPC gateway that forwards requests to backend nodes
// Each port forwards to a specific node, allowing network manipulation during tests.
type Gateway struct {
	logger logging.Logger
	// ports are filled in by Start, which binds one loopback port per node.
	ports                      []int
	nodes                      []string // node addresses (e.g., "127.0.0.1:8000")
	servers                    []*grpc.Server
	listeners                  []net.Listener
	conns                      []*grpc.ClientConn // client connections to backend nodes
	interceptor                MessageInterceptor
	prepareSnapshotInterceptor PrepareSnapshotInterceptor
	interceptorMu              sync.RWMutex
	wg                         sync.WaitGroup
}

// NewGateway creates a new gateway that forwards to the given node addresses.
//
// Start binds one loopback port per node; the gateway does not take port
// numbers, so no caller can hand it a port a node is about to use.
func NewGateway(logger logging.Logger, nodes []string) (*Gateway, error) {
	if len(nodes) == 0 {
		return nil, errors.New("at least one node address is required")
	}

	return &Gateway{
		logger:    logger,
		ports:     make([]int, len(nodes)),
		nodes:     nodes,
		servers:   make([]*grpc.Server, len(nodes)),
		listeners: make([]net.Listener, len(nodes)),
		conns:     make([]*grpc.ClientConn, len(nodes)),
	}, nil
}

// SetInterceptor sets the message interceptor for the gateway
// The interceptor will be called for all messages passing through the gateway
// Pass nil to remove the interceptor.
func (g *Gateway) SetInterceptor(interceptor MessageInterceptor) {
	g.interceptorMu.Lock()
	defer g.interceptorMu.Unlock()

	g.interceptor = interceptor
}

// GetInterceptor returns the current message interceptor.
func (g *Gateway) GetInterceptor() MessageInterceptor {
	g.interceptorMu.RLock()
	defer g.interceptorMu.RUnlock()

	return g.interceptor
}

// SetPrepareSnapshotInterceptor sets the interceptor consulted on every
// PrepareSnapshot call passing through the gateway. Pass nil to remove it.
func (g *Gateway) SetPrepareSnapshotInterceptor(interceptor PrepareSnapshotInterceptor) {
	g.interceptorMu.Lock()
	defer g.interceptorMu.Unlock()

	g.prepareSnapshotInterceptor = interceptor
}

func (g *Gateway) allowPrepareSnapshot(req *snapshotpb.PrepareSnapshotRequest) bool {
	g.interceptorMu.RLock()
	interceptor := g.prepareSnapshotInterceptor
	g.interceptorMu.RUnlock()

	return interceptor == nil || interceptor(req)
}

// RemoveInterceptor removes the message interceptor from the gateway
// This is equivalent to calling SetInterceptor(nil).
func (g *Gateway) RemoveInterceptor() {
	g.interceptorMu.Lock()
	defer g.interceptorMu.Unlock()

	g.interceptor = nil
}

// Address returns the loopback address allocated for the proxy in front of the
// node at nodeIndex. Start must have completed before Address is called.
func (g *Gateway) Address(nodeIndex int) string {
	if nodeIndex < 0 || nodeIndex >= len(g.ports) {
		panic(fmt.Sprintf("testserver: gateway node index %d is outside [0, %d)", nodeIndex, len(g.ports)))
	}
	if g.ports[nodeIndex] == 0 {
		panic("testserver: gateway must be started before requesting an address")
	}

	return fmt.Sprintf("127.0.0.1:%d", g.ports[nodeIndex])
}

// Start starts the gateway servers on all configured ports.
func (g *Gateway) Start(ctx context.Context) error {
	for i, nodeAddr := range g.nodes {
		// Bind first: the port belongs in the log fields the proxies carry. A
		// gateway is never restarted, so a port the kernel chooses is enough.
		lis, err := bindLoopbackZero()
		if err != nil {
			return fmt.Errorf("failed to bind a gateway port for node %s: %w", nodeAddr, err)
		}

		port := listenerPort(lis)
		g.ports[i] = port

		// Create gRPC client connection to the backend node
		conn, err := grpc.NewClient(nodeAddr,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
		if err != nil {
			_ = lis.Close()

			return fmt.Errorf("failed to create connection to node %s: %w", nodeAddr, err)
		}

		// Store connection for cleanup
		g.conns[i] = conn

		// Create gRPC server
		server := grpc.NewServer(grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime: 5 * time.Second, PermitWithoutStream: true,
		}))

		// Register Raft-related services only (RaftTransportService and SnapshotService)
		// These are the internal inter-node communication services that the gateway proxies
		rafttransportpb.RegisterRaftTransportServiceServer(server, &raftTransportGateway{
			logger: g.logger.WithFields(map[string]any{
				"gateway_port": port,
				"node_addr":    nodeAddr,
			}),
			client:  rafttransportpb.NewRaftTransportServiceClient(conn),
			gateway: g,
		})

		snapshotpb.RegisterSnapshotServiceServer(server, &snapshotServiceGateway{
			logger: g.logger.WithFields(map[string]any{
				"gateway_port": port,
				"node_addr":    nodeAddr,
			}),
			client:  snapshotpb.NewSnapshotServiceClient(conn),
			gateway: g,
		})

		clusterbootstrappb.RegisterClusterBootstrapServiceServer(server, &clusterBootstrapServiceGateway{
			client: clusterbootstrappb.NewClusterBootstrapServiceClient(conn),
		})

		g.servers[i] = server
		g.listeners[i] = lis

		// Start server in goroutine
		g.wg.Add(1)

		go func(idx int, srv *grpc.Server, l net.Listener) {
			defer g.wg.Done()

			g.logger.WithFields(map[string]any{
				"port":      port,
				"node_addr": nodeAddr,
			}).Infof("Gateway server started on port %d forwarding to %s", port, nodeAddr)

			err := srv.Serve(l)
			if err != nil {
				g.logger.WithFields(map[string]any{
					"port":      port,
					"node_addr": nodeAddr,
					"error":     err,
				}).Errorf("Gateway server error")
			}
		}(i, server, lis)
	}

	return nil
}

// Stop stops all gateway servers and closes connections.
func (g *Gateway) Stop(ctx context.Context) error {
	for i, server := range g.servers {
		if server != nil {
			g.logger.WithFields(map[string]any{
				"port": g.ports[i],
			}).Infof("Stopping gateway server on port %d", g.ports[i])
			// Raft streams are intentionally long-lived. GracefulStop waits for
			// them to finish, while the streams wait for the proxy to close, so
			// an exercised gateway can deadlock during test cleanup. Stop cancels
			// the streams and waits for their handlers; the waitgroup below
			// verifies that every Serve goroutine returned.
			server.Stop()
		}

		if g.listeners[i] != nil {
			_ = g.listeners[i].Close()
		}

		if g.conns[i] != nil {
			_ = g.conns[i].Close()
		}
	}

	// Wait for all servers to stop
	done := make(chan struct{})

	go func() {
		g.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// raftTransportGateway forwards RaftTransportService calls.
type raftTransportGateway struct {
	rafttransportpb.UnimplementedRaftTransportServiceServer

	logger  logging.Logger
	client  rafttransportpb.RaftTransportServiceClient
	gateway *Gateway
}

func (g *raftTransportGateway) StreamMessages(stream grpc.BidiStreamingServer[rafttransportpb.SendMessageRequest, rafttransportpb.SendMessageResponse]) error {
	ctx := stream.Context()

	md, _ := metadata.FromIncomingContext(ctx)

	// Create client stream to backend
	clientStream, err := g.client.StreamMessages(metadata.NewOutgoingContext(ctx, md))
	if err != nil {
		return fmt.Errorf("failed to create client stream: %w", err)
	}

	// Forward messages bidirectionally
	errCh := make(chan error, 2)

	// Forward from client to backend
	go func() {
		defer func() {
			_ = clientStream.CloseSend()
		}()

		for {
			req, err := stream.Recv()
			if err != nil {
				if !errors.Is(err, io.EOF) {
					errCh <- fmt.Errorf("failed to receive from client: %w", err)
				} else {
					errCh <- nil
				}

				return
			}

			// Handle ping messages (pass through)
			if req.GetPing() != nil {
				err := clientStream.Send(req)
				if err != nil {
					errCh <- fmt.Errorf("failed to send ping to backend: %w", err)

					return
				}

				continue
			}

			// Handle raft batch messages
			if req.GetRaft() == nil {
				continue
			}

			// Filter messages through interceptor
			interceptor := g.gateway.GetInterceptor()
			if interceptor == nil {
				// No interceptor, forward as-is
				err := clientStream.Send(req)
				if err != nil {
					errCh <- fmt.Errorf("failed to send to backend: %w", err)

					return
				}

				continue
			}

			// Apply interceptor to each message in the batch
			filteredMessages := make([]*rafttransportpb.RaftRequestMessage, 0, len(req.GetRaft().GetMessages()))
			for _, raftReqMsg := range req.GetRaft().GetMessages() {
				raftMsg := &raftpb.Message{}

				err := proto.Unmarshal(raftReqMsg.GetMessage(), raftMsg)
				if err != nil {
					g.logger.WithFields(map[string]any{
						"error": err,
					}).Errorf("Failed to unmarshal Raft message for interception")
					// Include message even if unmarshal fails
					filteredMessages = append(filteredMessages, raftReqMsg)

					continue
				}

				// Check interceptor
				if !interceptor.InterceptRequest(raftMsg) {
					if g.logger.Enabled(logging.DebugLevel) {
						g.logger.WithFields(map[string]any{
							"from_node": raftMsg.GetFrom(),
							"to_node":   raftMsg.GetTo(),
							"msg_type":  raftMsg.GetType().String(),
						}).Debugf("Message blocked by interceptor")
					}

					continue // Skip this message
				}

				filteredMessages = append(filteredMessages, raftReqMsg)
			}

			// If all messages were filtered out, skip sending
			if len(filteredMessages) == 0 {
				continue
			}

			// Send filtered batch
			filteredReq := &rafttransportpb.SendMessageRequest{
				Message: &rafttransportpb.SendMessageRequest_Raft{
					Raft: &rafttransportpb.RaftRequestBatch{
						Messages: filteredMessages,
					},
				},
			}
			if err := clientStream.Send(filteredReq); err != nil {
				errCh <- fmt.Errorf("failed to send to backend: %w", err)

				return
			}
		}
	}()

	// Forward from backend to client
	go func() {
		for {
			resp, err := clientStream.Recv()
			if err != nil {
				if !errors.Is(err, io.EOF) {
					errCh <- fmt.Errorf("failed to receive from backend: %w", err)
				} else {
					errCh <- nil
				}

				return
			}

			// Note: RaftResponseMessage doesn't contain the Raft message itself,
			// only Success/Error status. Interception of responses would require
			// tracking request IDs, which is more complex. For now, we only
			// intercept requests where we have the full Raft message.

			if err := stream.Send(resp); err != nil {
				errCh <- fmt.Errorf("failed to send to client: %w", err)

				return
			}
		}
	}()

	// Wait for first error or both streams to close
	err1 := <-errCh
	err2 := <-errCh

	if err1 != nil {
		return err1
	}

	return err2
}

// snapshotServiceGateway forwards SnapshotService calls.
type snapshotServiceGateway struct {
	snapshotpb.UnimplementedSnapshotServiceServer

	logger  logging.Logger
	client  snapshotpb.SnapshotServiceClient
	gateway *Gateway
}

func (g *snapshotServiceGateway) CheckSnapshotReadiness(ctx context.Context, req *snapshotpb.CheckSnapshotReadinessRequest) (*snapshotpb.CheckSnapshotReadinessResponse, error) {
	return g.client.CheckSnapshotReadiness(forwardIncomingMetadata(ctx), req)
}

func (g *snapshotServiceGateway) PrepareSnapshot(ctx context.Context, req *snapshotpb.PrepareSnapshotRequest) (*snapshotpb.PrepareSnapshotResponse, error) {
	if !g.gateway.allowPrepareSnapshot(req) {
		<-ctx.Done()

		return nil, status.FromContextError(ctx.Err()).Err()
	}

	return g.client.PrepareSnapshot(forwardIncomingMetadata(ctx), req)
}

func (g *snapshotServiceGateway) FetchFile(req *snapshotpb.FetchFileRequest, stream grpc.ServerStreamingServer[snapshotpb.FetchFileResponse]) error {
	ctx := forwardIncomingMetadata(stream.Context())

	clientStream, err := g.client.FetchFile(ctx, req)
	if err != nil {
		return fmt.Errorf("failed to create client stream: %w", err)
	}

	for {
		msg, err := clientStream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}

			return fmt.Errorf("failed to receive from backend: %w", err)
		}

		if err := stream.Send(msg); err != nil {
			return fmt.Errorf("failed to send to client: %w", err)
		}
	}
}

func (g *snapshotServiceGateway) CloseSession(ctx context.Context, req *snapshotpb.CloseSessionRequest) (*snapshotpb.CloseSessionResponse, error) {
	return g.client.CloseSession(forwardIncomingMetadata(ctx), req)
}

type clusterBootstrapServiceGateway struct {
	clusterbootstrappb.UnimplementedClusterBootstrapServiceServer

	client clusterbootstrappb.ClusterBootstrapServiceClient
}

func (g *clusterBootstrapServiceGateway) GetPeers(ctx context.Context, req *clusterbootstrappb.GetPeersRequest) (*clusterbootstrappb.GetPeersResponse, error) {
	return g.client.GetPeers(forwardIncomingMetadata(ctx), req)
}

func (g *clusterBootstrapServiceGateway) JoinAsLearner(ctx context.Context, req *clusterbootstrappb.JoinAsLearnerRequest) (*clusterbootstrappb.JoinAsLearnerResponse, error) {
	return g.client.JoinAsLearner(forwardIncomingMetadata(ctx), req)
}

func (g *clusterBootstrapServiceGateway) RefreshMembership(ctx context.Context, req *clusterbootstrappb.RefreshMembershipRequest) (*clusterbootstrappb.RefreshMembershipResponse, error) {
	return g.client.RefreshMembership(forwardIncomingMetadata(ctx), req)
}

func forwardIncomingMetadata(ctx context.Context) context.Context {
	md, _ := metadata.FromIncomingContext(ctx)

	return metadata.NewOutgoingContext(ctx, md)
}
