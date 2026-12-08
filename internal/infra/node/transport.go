package node

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/protoadapt"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/monitoring/otlplogs"
	"github.com/formancehq/ledger/v3/internal/infra/transport"
	"github.com/formancehq/ledger/v3/internal/proto/rafttransportpb"
)

//go:generate mockgen -write_source_comment=false -write_package_comment=false -source transport.go -destination transport_generated_test.go -typed -package node . Transport
type Transport interface {
	Unreachable() <-chan uint64
	RecvHighPriority() <-chan []*raftpb.Message
	RecvMediumPriority() <-chan []*raftpb.Message
	RecvLowPriority() <-chan []*raftpb.Message
	Send(msg []*raftpb.Message)
}

// These sizes include the length-delimited field framing in raft_transport.proto:
// RaftRequestBatch.messages = 1 and SendMessageRequest.raft = 1.
func raftRequestMessageWireSize(message *rafttransportpb.RaftRequestMessage) int {
	return protowire.SizeTag(1) + protowire.SizeBytes(proto.Size(message))
}

func raftRequestWireSize(batchPayloadSize int) int {
	return protowire.SizeTag(1) + protowire.SizeBytes(batchPayloadSize)
}

// DefaultTransport handles network communication between Raft nodes using gRPC
// It wraps GRPCClientPool and manages Raft-specific message routing and channels.
type DefaultTransport struct {
	rafttransportpb.UnimplementedRaftTransportServiceServer

	connectionPool *transport.ConnectionPool

	// 3 priority queues for incoming message batches (high to low priority)
	highPriorityRecvCh   chan []*raftpb.Message // Heartbeats
	mediumPriorityRecvCh chan []*raftpb.Message // Votes, responses
	lowPriorityRecvCh    chan []*raftpb.Message // Data messages

	// Channels for outgoing messages per peer
	peersMu sync.RWMutex
	peers   map[uint64]*peerConnection

	// Channel for reporting unreachable peers
	unreachableCh chan uint64

	logger        logging.Logger
	globalMeter   metric.Meter
	meterProvider metric.MeterProvider
	config        TransportConfig
	nodeID        uint64
	clusterID     string

	bufferSize           int
	pendingSendQueue     chan []*raftpb.Message
	stopCh               chan struct{}
	stopDone             chan struct{}
	stopOnce             sync.Once
	stopErr              error // published by closing stopDone
	advertiseAddr        string
	serviceAdvertiseAddr string
	// Metrics for recv queues (indexed by priority: 0=high, 1=medium, 2=low)
	recvQueueLoadHistogram [3]metric.Int64Histogram
	recvQueueFullCounter   [3]metric.Int64Counter
	recvQueueAttributes    [3]attribute.Set
	recvQueueInflight      [3]atomic.Int32

	// Metrics for unreachable queue
	unreachableLoadHistogram metric.Int64Histogram
	unreachableFullCounter   metric.Int64Counter
	unreachableInflight      atomic.Int32

	// Metrics for pending send queue
	pendingSendLoadHistogram metric.Int64Histogram
	pendingSendFullCounter   metric.Int64Counter
	pendingSendInflight      atomic.Int32

	// stopped is set at the beginning of Stop() to guard channel sends
	// from orphaned goroutines that outlive the transport shutdown.
	stopped atomic.Bool
}

func (t *DefaultTransport) RecvHighPriority() <-chan []*raftpb.Message {
	return t.highPriorityRecvCh
}

func (t *DefaultTransport) RecvMediumPriority() <-chan []*raftpb.Message {
	return t.mediumPriorityRecvCh
}

func (t *DefaultTransport) RecvLowPriority() <-chan []*raftpb.Message {
	return t.lowPriorityRecvCh
}

type TransportConfig struct {
	Reception []int
	Send      []int
}

// Validate checks that Reception and Send hold the three priority slots the
// transport reads at startup, that each capacity is non-negative, and that
// no value is large enough to OOM the channel allocator.
func (c TransportConfig) Validate() error {
	for _, side := range []struct {
		name   string
		queues []int
	}{
		{"raft-transport-reception-queues", c.Reception},
		{"raft-transport-send-queues", c.Send},
	} {
		if len(side.queues) != 3 {
			return fmt.Errorf("--%s must have exactly 3 entries (high/medium/low priority); got %d",
				side.name, len(side.queues))
		}

		for i, v := range side.queues {
			if v < 0 || v > maxQueueCapacity {
				return fmt.Errorf("--%s[%d] must be in [0, %d] (got %d)",
					side.name, i, maxQueueCapacity, v)
			}
		}
	}

	return nil
}

// NewTransport creates a new transport with a gRPC connection pool and client pool.
func NewTransport(
	logger logging.Logger,
	connectionPool *transport.ConnectionPool,
	meterProvider metric.MeterProvider,
	nodeID uint64,
	config TransportConfig,
	clusterID string,
	bufferSize int,
	advertiseAddr string,
	serviceAdvertiseAddr string,
) *DefaultTransport {
	meter := meterProvider.Meter("raft.transport")

	const (
		unreachableCapacity = 100
		pendingSendCapacity = 100
	)

	t := &DefaultTransport{
		connectionPool:       connectionPool,
		highPriorityRecvCh:   make(chan []*raftpb.Message, config.Reception[0]),
		mediumPriorityRecvCh: make(chan []*raftpb.Message, config.Reception[1]),
		lowPriorityRecvCh:    make(chan []*raftpb.Message, config.Reception[2]),
		peers:                make(map[uint64]*peerConnection),
		unreachableCh:        make(chan uint64, unreachableCapacity),
		globalMeter:          meter,
		meterProvider:        meterProvider,
		logger:               logger,
		config:               config,
		nodeID:               nodeID,
		clusterID:            clusterID,
		bufferSize:           bufferSize,
		stopCh:               make(chan struct{}),
		stopDone:             make(chan struct{}),
		pendingSendQueue:     make(chan []*raftpb.Message, pendingSendCapacity),
		advertiseAddr:        advertiseAddr,
		serviceAdvertiseAddr: serviceAdvertiseAddr,
	}

	// Initialize recv queue metrics for each priority level
	priorityNames := []string{"high", "medium", "low"}
	for priority, name := range priorityNames {
		t.recvQueueAttributes[priority] = attribute.NewSet(
			attribute.Int("priority", priority),
			attribute.String("priority_name", name),
		)
		m := meterProvider.Meter("raft.transport", metric.WithInstrumentationAttributes(
			attribute.Int("priority", priority),
			attribute.String("priority_name", name),
		))

		var err error

		t.recvQueueFullCounter[priority], err = m.Int64Counter("raft.transport.recv.overflows", metric.WithUnit("{batch}"))
		if err != nil {
			panic(err)
		}

		t.recvQueueLoadHistogram[priority], err = m.Int64Histogram(
			"raft.transport.recv.load",
			metric.WithUnit("{batch}"),
			metric.WithExplicitBucketBoundaries(expBoundaries(12, config.Reception[priority])...),
		)
		if err != nil {
			panic(err)
		}
	}

	// Initialize unreachable queue metrics
	var err error

	t.unreachableFullCounter, err = meter.Int64Counter("raft.transport.unreachable.overflows", metric.WithUnit("{peer}"))
	if err != nil {
		panic(err)
	}

	t.unreachableLoadHistogram, err = meter.Int64Histogram(
		"raft.transport.unreachable.load",
		metric.WithUnit("{peer}"),
		metric.WithExplicitBucketBoundaries(expBoundaries(12, unreachableCapacity)...),
	)
	if err != nil {
		panic(err)
	}

	// Initialize pending send queue metrics
	t.pendingSendFullCounter, err = meter.Int64Counter("raft.send.pending_batch.overflows", metric.WithUnit("{batch}"))
	if err != nil {
		panic(err)
	}

	t.pendingSendLoadHistogram, err = meter.Int64Histogram(
		"raft.send.pending_batch.load",
		metric.WithUnit("{batch}"),
		metric.WithExplicitBucketBoundaries(expBoundaries(12, pendingSendCapacity)...),
	)
	if err != nil {
		panic(err)
	}

	return t
}

// pushToRecvQueue pushes a batch of messages to the appropriate priority recv queue.
func (t *DefaultTransport) pushToRecvQueue(priority int, msgs []*raftpb.Message) bool {
	if len(msgs) == 0 {
		return true
	}

	if t.stopped.Load() {
		return false
	}

	var queue chan []*raftpb.Message

	switch priority {
	case 0: // high
		queue = t.highPriorityRecvCh
	case 1: // medium
		queue = t.mediumPriorityRecvCh
	default: // low
		priority = 2
		queue = t.lowPriorityRecvCh
	}

	select {
	case queue <- msgs:
		t.recvQueueLoadHistogram[priority].Record(
			context.Background(),
			int64(t.recvQueueInflight[priority].Add(1)),
			metric.WithAttributeSet(t.recvQueueAttributes[priority]),
		)

		return true
	default:
		t.logger.WithFields(map[string]any{
			"channel":  "raft.transport.recv",
			"priority": priority,
		}).Errorf("Channel full")
		t.recvQueueFullCounter[priority].Add(
			context.Background(),
			1,
			metric.WithAttributeSet(t.recvQueueAttributes[priority]),
		)

		return false
	}
}

// CancelPeerConnections cancels all peer reconnection loops immediately.
// Safe to call before Stop(). This allows early cancellation during service
// shutdown so reconnection loops don't block the shutdown timeout.
func (t *DefaultTransport) CancelPeerConnections() {
	t.peersMu.RLock()
	defer t.peersMu.RUnlock()

	for _, pc := range t.peers {
		pc.stopCancel()
	}
}

// Stop initiates shutdown exactly once. Cancellation bounds only this caller's
// wait; Start still joins peers and closes the pool before it returns.
func (t *DefaultTransport) Stop(ctx context.Context) error {
	t.stopOnce.Do(func() {
		t.logger.Infof("Stopping raft transport")

		// Reject new sends, cancel peer loops, then persist the dispatcher stop
		// request even when the caller has already exhausted its stop deadline.
		t.stopped.Store(true)
		t.CancelPeerConnections()
		close(t.stopCh)
	})

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.stopDone:
		return t.stopErr
	}
}

// closePeers runs on the dispatcher after its last publication. Its joins must
// outlive the Stop caller's deadline so an Fx worker join also proves cleanup.
func (t *DefaultTransport) closePeers() error {
	t.peersMu.RLock()
	peersSnapshot := make([]*peerConnection, 0, len(t.peers))
	for _, pc := range t.peers {
		peersSnapshot = append(peersSnapshot, pc)
	}
	t.peersMu.RUnlock()

	for _, pc := range peersSnapshot {
		err := pc.stop(context.Background())
		if err != nil {
			return err
		}
	}

	// Note: we intentionally do NOT close the recv/unreachable/pendingSend
	// channels here. Orphaned goroutines may still attempt sends after Stop()
	// returns; the stopped flag guards those sends. The channels will be GC'd
	// with the struct. Consumers have their own shutdown path.

	return t.connectionPool.Close()
}

// AddPeer adds a peer to the transport. An existing peer keeps its send loop
// and queues, but its pooled connection is refreshed when addr changed. A failed
// first dial retains the registered endpoint and a loop to retry it.
func (t *DefaultTransport) AddPeer(id uint64, addr string) {
	t.peersMu.Lock()
	defer t.peersMu.Unlock()

	if t.stopped.Load() {
		return
	}

	if err := t.connectionPool.AddPeer(id, addr); err != nil {
		t.logger.WithFields(map[string]any{"peer": strconv.FormatUint(id, 16), "addr": addr, "error": err}).Errorf("Failed to add peer to client pool")

		// A probe failure retains desired routing. The peer loop owns retry;
		// a closed pool rejects registration and must not acquire a new owner.
		if t.connectionPool.GetPeerAddress(id) != addr {
			return
		}
	}

	if _, exists := t.peers[id]; exists {
		return
	}

	meter := t.meterProvider.Meter("raft.transport",
		metric.WithInstrumentationAttributes(
			attribute.String("peer", strconv.FormatUint(id, 10)),
		),
	)
	logger := t.logger.WithFields(map[string]any{"peer": strconv.FormatUint(id, 16)})

	pendingResponseCounter, err := meter.Int64UpDownCounter("raft.transport.sending.pending_response.count", metric.WithUnit("{response}"))
	if err != nil {
		panic(err)
	}

	pingLatency, err := meter.Float64Histogram("raft.transport.ping.duration", metric.WithUnit("s"))
	if err != nil {
		panic(err)
	}

	stopCtx, stopCancel := context.WithCancel(context.Background())

	conn := &peerConnection{
		highPriorityCh:         make(chan []*raftpb.Message, t.config.Send[0]),
		mediumPriorityCh:       make(chan []*raftpb.Message, t.config.Send[1]),
		lowPriorityCh:          make(chan []*raftpb.Message, t.config.Send[2]),
		closeCh:                make(chan chan struct{}),
		stopCtx:                stopCtx,
		stopCancel:             stopCancel,
		loopDone:               make(chan struct{}),
		pushUnreachable:        t.pushUnreachable,
		connectionPool:         t.connectionPool,
		logger:                 logger,
		peerID:                 id,
		nodeID:                 t.nodeID,
		clusterID:              t.clusterID,
		bufferSize:             t.bufferSize,
		pendingResponseCounter: pendingResponseCounter,
		pingLatency:            pingLatency,
		reconnected:            make(chan struct{}),
		advertiseAddr:          t.advertiseAddr,
		serviceAdvertiseAddr:   t.serviceAdvertiseAddr,
		peerAttributes:         attribute.NewSet(attribute.String("peer", strconv.FormatUint(id, 10))),
	}

	// Initialize send queue metrics for each priority level
	priorityNames := []string{"high", "medium", "low"}
	for priority, name := range priorityNames {
		conn.sendQueueAttributes[priority] = attribute.NewSet(
			attribute.String("peer", strconv.FormatUint(id, 10)),
			attribute.Int("priority", priority),
			attribute.String("priority_name", name),
		)
		m := t.meterProvider.Meter("raft.transport",
			metric.WithInstrumentationAttributes(
				attribute.String("peer", strconv.FormatUint(id, 10)),
				attribute.Int("priority", priority),
				attribute.String("priority_name", name),
			),
		)

		conn.sendQueueFullCounter[priority], err = m.Int64Counter("raft.transport.peer.sending.overflows", metric.WithUnit("{batch}"))
		if err != nil {
			panic(err)
		}

		conn.sendQueueLoadHistogram[priority], err = m.Int64Histogram(
			"raft.transport.peer.sending.load",
			metric.WithUnit("{batch}"),
			metric.WithExplicitBucketBoundaries(expBoundaries(12, t.config.Send[priority])...),
		)
		if err != nil {
			panic(err)
		}
	}

	t.peers[id] = conn

	go conn.loop()
}

// RemovePeer removes a peer from the transport, stopping its connection and cleaning up resources.
func (t *DefaultTransport) RemovePeer(ctx context.Context, id uint64) {
	t.peersMu.Lock()
	conn, exists := t.peers[id]
	if !exists {
		t.peersMu.Unlock()

		return
	}
	delete(t.peers, id)
	t.peersMu.Unlock()

	err := conn.stop(ctx)
	if err != nil {
		t.logger.WithFields(map[string]any{"peer": strconv.FormatUint(id, 16), "error": err}).
			Errorf("Failed to stop peer connection")
	}

	err = t.connectionPool.RemovePeer(id)
	if err != nil {
		t.logger.WithFields(map[string]any{"peer": strconv.FormatUint(id, 16), "error": err}).
			Errorf("Failed to remove peer from connection pool")
	}
}

// Send sends a message to a peer.
func (t *DefaultTransport) Send(msgs []*raftpb.Message) {
	if len(msgs) == 0 {
		return
	}

	if t.stopped.Load() {
		return
	}

	select {
	case t.pendingSendQueue <- msgs:
		t.pendingSendLoadHistogram.Record(context.Background(), int64(t.pendingSendInflight.Add(1)))
	default:
		t.logger.WithFields(map[string]any{
			"channel": "raft.send.pending_messages",
		}).Errorf("Channel full")
		t.pendingSendFullCounter.Add(context.Background(), 1)

		// Signal Unreachable for every peer that had a message in the
		// dropped batch. pendingSendQueue is shared across peers, so we
		// can't blame a single one — but transitioning every affected
		// peer's Progress to StateProbe throttles overall outgoing load,
		// which is the correct systemic response to a full top-level
		// queue.
		reported := make(map[uint64]struct{}, len(msgs))
		for _, m := range msgs {
			to := m.GetTo()
			if _, ok := reported[to]; ok {
				continue
			}
			reported[to] = struct{}{}
			t.pushUnreachable(to)
		}
	}
}

// messagePriority returns the priority level for a raft message type.
func messagePriority(msgType raftpb.MessageType) int {
	switch msgType {
	case raftpb.MsgHeartbeat, raftpb.MsgHeartbeatResp:
		return 0 // high
	case raftpb.MsgAppResp, raftpb.MsgVote, raftpb.MsgVoteResp, raftpb.MsgPreVote, raftpb.MsgPreVoteResp:
		return 1 // medium
	default:
		return 2 // low
	}
}

func (t *DefaultTransport) Start(_ context.Context) {
	for {
		select {
		case <-t.stopCh:
			t.stopErr = t.closePeers()
			close(t.stopDone)

			return
		case msgs := <-t.pendingSendQueue:
			t.pendingSendInflight.Add(-1)

			// Group messages by peer and priority
			// Key: peerID, Value: map of priority -> messages
			msgsByPeerAndPriority := make(map[uint64]map[int][]*raftpb.Message)

			for _, msg := range msgs {
				to := msg.GetTo()
				if _, exists := msgsByPeerAndPriority[to]; !exists {
					msgsByPeerAndPriority[to] = make(map[int][]*raftpb.Message)
				}

				priority := messagePriority(msg.GetType())
				msgsByPeerAndPriority[to][priority] = append(msgsByPeerAndPriority[to][priority], msg)
			}

			// Push batches to each peer's priority queues
			for peerID, priorityMsgs := range msgsByPeerAndPriority {
				t.peersMu.RLock()
				peer, exists := t.peers[peerID]
				t.peersMu.RUnlock()

				if !exists {
					t.logger.
						WithFields(map[string]any{
							"peer": strconv.FormatUint(peerID, 16),
						}).
						Errorf("No send channel for peer, dropping messages")

					continue
				}

				for priority, batch := range priorityMsgs {
					if !peer.pushMessages(priority, batch) {
						t.logger.
							WithFields(map[string]any{
								"peer":     strconv.FormatUint(peerID, 16),
								"priority": priority,
								"count":    len(batch),
							}).
							Errorf("Send channel full, dropping messages")
					}
				}
			}
		}
	}
}

// Unreachable returns the channel for reporting unreachable peers.
func (t *DefaultTransport) Unreachable() <-chan uint64 {
	return t.unreachableCh
}

// pushUnreachable pushes a peer ID to the unreachable queue with metrics.
func (t *DefaultTransport) pushUnreachable(peerID uint64) bool {
	if t.stopped.Load() {
		return false
	}

	select {
	case t.unreachableCh <- peerID:
		t.unreachableLoadHistogram.Record(context.Background(), int64(t.unreachableInflight.Add(1)))

		return true
	default:
		t.logger.WithFields(map[string]any{
			"channel": "raft.transport.unreachable",
		}).Errorf("Channel full")
		t.unreachableFullCounter.Add(context.Background(), 1)

		return false
	}
}

// GetPeerConnection returns the gRPC connection for a specific peer, if it exists
// This allows reusing existing connections for service calls instead of creating new ones.
func (t *DefaultTransport) GetPeerConnection(peerID uint64) *grpc.ClientConn {
	return t.connectionPool.GetConnection(peerID)
}

// GetPeerAddress returns the address for a specific peer, if it exists.
func (t *DefaultTransport) GetPeerAddress(peerID uint64) string {
	return t.connectionPool.GetPeerAddress(peerID)
}

// HandleStreamMessages handles client streaming gRPC connection for receiving messages
// This maintains a persistent connection to avoid frequent reconnections
// The server receives all messages and sends a single response at the end.
func (t *DefaultTransport) StreamMessages(stream grpc.BidiStreamingServer[rafttransportpb.SendMessageRequest, rafttransportpb.SendMessageResponse]) error {
	nodeIDStr := metadata.ValueFromIncomingContext(stream.Context(), MetadataKeyNodeID)
	if len(nodeIDStr) == 0 {
		return errors.New("nodeID metadata not found in context")
	}

	peerID, err := strconv.ParseUint(nodeIDStr[0], 16, 64)
	if err != nil {
		return fmt.Errorf("failed to decode nodeID from metadata: %w", err)
	}

	// Validate cluster ID if configured
	if t.clusterID != "" {
		clusterIDStr := metadata.ValueFromIncomingContext(stream.Context(), MetadataKeyClusterID)
		if len(clusterIDStr) == 0 || clusterIDStr[0] != t.clusterID {
			return status.Errorf(codes.PermissionDenied, "invalid cluster ID")
		}
	}

	priorityStr := metadata.ValueFromIncomingContext(stream.Context(), MetadataKeyPriority)
	if len(priorityStr) == 0 {
		return errors.New("priority metadata not found in context")
	}

	priority := priorityStr[0]

	t.logger.Infof("Peer %x connected on %s priority stream!", peerID, priority)

	// Best effort to notify the send loop that the peer is now reachable
	t.peersMu.RLock()
	peer, ok := t.peers[peerID]
	t.peersMu.RUnlock()
	if ok {
		select {
		case peer.reconnected <- struct{}{}:
		default:
		}
	}

	// Receive all messages from the stream
	for {
		req, err := stream.Recv()
		if err != nil {
			return err
		}

		switch m := req.GetMessage().(type) {
		case *rafttransportpb.SendMessageRequest_Ping:
			err := stream.Send(&rafttransportpb.SendMessageResponse{
				Message: &rafttransportpb.SendMessageResponse_Pong{
					Pong: &rafttransportpb.PongResponse{
						SeqId: m.Ping.GetSeqId(),
					},
				},
			})
			if err != nil {
				return err
			}
		case *rafttransportpb.SendMessageRequest_Raft:
			// Group messages by priority, tracking request IDs per group.
			type msgGroup struct {
				msgs       []*raftpb.Message
				requestIDs []uint64
			}

			groups := [3]msgGroup{} // 0=high, 1=medium, 2=low
			responses := make([]*rafttransportpb.RaftResponseMessage, 0, len(m.Raft.GetMessages()))

			for _, raftMsg := range m.Raft.GetMessages() {
				msg := &raftpb.Message{}

				err := proto.Unmarshal(raftMsg.GetMessage(), msg)
				if err != nil {
					responses = append(responses, &rafttransportpb.RaftResponseMessage{
						Error:     fmt.Sprintf("failed to unmarshal message: %v", err),
						RequestId: raftMsg.GetId(),
					})

					continue
				}

				var pri int

				switch msg.GetType() {
				case raftpb.MsgHeartbeat, raftpb.MsgHeartbeatResp:
					pri = 0
				case raftpb.MsgAppResp, raftpb.MsgVote, raftpb.MsgVoteResp, raftpb.MsgPreVote, raftpb.MsgPreVoteResp:
					pri = 1
				default:
					pri = 2
				}

				groups[pri].msgs = append(groups[pri].msgs, msg)
				groups[pri].requestIDs = append(groups[pri].requestIDs, raftMsg.GetId())
			}

			// Push batches to priority queues and build responses
			// based on whether each group was successfully enqueued.
			for pri := range groups {
				success := t.pushToRecvQueue(pri, groups[pri].msgs)

				for _, reqID := range groups[pri].requestIDs {
					responses = append(responses, &rafttransportpb.RaftResponseMessage{
						Success:   success,
						RequestId: reqID,
					})
				}
			}

			err := stream.Send(&rafttransportpb.SendMessageResponse{
				Message: &rafttransportpb.SendMessageResponse_Raft{
					Raft: &rafttransportpb.RaftResponseBatch{
						Messages: responses,
					},
				},
			})
			if err != nil {
				t.logger.Errorf("Failed to send response to peer: %v", err)
			}
		}
	}
}

// RegisterRaftTransportService registers the RaftTransportService on the given gRPC service registrar.
func RegisterRaftTransportService(registrar grpc.ServiceRegistrar, transport *DefaultTransport) {
	transport.RegisterRaftService(registrar)
}

// RegisterRaftService registers the RaftTransportService on the given gRPC service registrar.
func (t *DefaultTransport) RegisterRaftService(registrar grpc.ServiceRegistrar) {
	rafttransportpb.RegisterRaftTransportServiceServer(registrar, t)
}

type peerConnection struct {
	// 3 priority queues for sending batches of messages (high to low priority)
	highPriorityCh   chan []*raftpb.Message // Heartbeats
	mediumPriorityCh chan []*raftpb.Message // Votes, responses
	lowPriorityCh    chan []*raftpb.Message // Data messages (MsgApp with entries)

	closeCh                chan chan struct{}
	stopCtx                context.Context    // cancelled by stop() to interrupt stream creation and Recv() calls
	stopCancel             context.CancelFunc // called by stop()
	loopDone               chan struct{}      // closed when loop() exits; stop() waits on this
	pushUnreachable        func(peerID uint64) bool
	connectionPool         *transport.ConnectionPool
	logger                 logging.Logger
	peerID                 uint64
	nodeID                 uint64
	clusterID              string
	bufferSize             int
	requestMaxBytes        int
	probeTicks             <-chan time.Time // injected probe schedule for transport tests
	livenessTimeout        time.Duration    // test override; defaults to transportLivenessTimeout
	watchdogInterval       time.Duration    // test override; defaults to 100ms
	reconnectDelay         time.Duration    // test override; defaults to 1s
	pendingResponseCounter metric.Int64UpDownCounter
	pingLatency            metric.Float64Histogram
	reconnected            chan struct{}
	messageID              uint64
	buf                    []byte
	advertiseAddr          string
	serviceAdvertiseAddr   string

	// Metrics for sending queues (indexed by priority: 0=high, 1=medium, 2=low)
	sendQueueLoadHistogram [3]metric.Int64Histogram
	sendQueueFullCounter   [3]metric.Int64Counter
	sendQueueAttributes    [3]attribute.Set
	sendQueueInflight      [3]atomic.Int32
	peerAttributes         attribute.Set

	// pubMu guards stopped vs. send-into-queue. Publishers (pushMessages)
	// hold pubMu.RLock for the duration of the send so stop() — which takes
	// pubMu.Lock before flipping stopped and closing the queues — observes
	// a quiescent state at the moment of close.
	pubMu   sync.RWMutex
	stopped bool

	// unreachableReported dedups Unreachable notifications during a drop
	// burst so we don't saturate unreachableCh (capacity 100) when a single
	// full send channel fires pushMessages hundreds of times per second.
	// CAS-set on first drop, reset by sendMessages after gRPC buffers a
	// write, so a subsequent drop can re-signal Raft. A successful Send
	// does not prove delivery; the probe watchdog checks liveness.
	unreachableReported atomic.Bool
}

// pushMessages pushes a batch of messages to the specified priority queue.
//
// Concurrency note: pushMessages is called by DefaultTransport.Start after it
// snapshots *peerConnection from t.peers under peersMu.RLock and releases
// that lock. RemovePeer can be racing against this send. To make the close
// in stop() safe (the prior never-close policy was forced by the absence of
// publisher coordination, see #315), we acquire pubMu.RLock for the
// duration of the send. stop() acquires pubMu.Lock before flipping stopped
// and closing the queues, which guarantees no in-flight send overlaps the
// close.
func (conn *peerConnection) pushMessages(priority int, msgs []*raftpb.Message) bool {
	if len(msgs) == 0 {
		return true
	}

	conn.pubMu.RLock()
	defer conn.pubMu.RUnlock()

	if conn.stopped {
		return false
	}

	var queue chan []*raftpb.Message

	switch priority {
	case 0:
		queue = conn.highPriorityCh
	case 1:
		queue = conn.mediumPriorityCh
	default:
		priority = 2
		queue = conn.lowPriorityCh
	}

	select {
	case queue <- msgs:
		conn.sendQueueLoadHistogram[priority].Record(
			context.Background(),
			int64(conn.sendQueueInflight[priority].Add(1)),
			metric.WithAttributeSet(conn.sendQueueAttributes[priority]),
		)

		return true
	default:
		conn.logger.WithFields(map[string]any{
			"channel":  "raft.transport.peer.sending",
			"priority": priority,
		}).Errorf("Channel full")
		conn.sendQueueFullCounter[priority].Add(
			context.Background(),
			1,
			metric.WithAttributeSet(conn.sendQueueAttributes[priority]),
		)

		// Signal Unreachable to Raft so it throttles this peer's Progress
		// to StateProbe instead of continuing optimistic replication.
		// Dedup via CAS: sendMessages resets the flag on the next successful
		// stream.Send(), letting subsequent drops re-signal if the channel
		// keeps refilling. If pushUnreachable itself fails because
		// unreachableCh is full, roll the flag back so a subsequent drop
		// can retry the emit — otherwise a transient unreachableCh overflow
		// permanently silences this peer's signal until sendMessages
		// succeeds, which is the exact stuck-peer case we want to avoid.
		if conn.unreachableReported.CompareAndSwap(false, true) {
			if !conn.pushUnreachable(conn.peerID) {
				conn.unreachableReported.Store(false)
			}
		}

		return false
	}
}

func (conn *peerConnection) loop() {
	defer close(conn.loopDone)
	defer otlplogs.RecoverAndLogPanics(conn.logger)

	conn.buf = make([]byte, 0, conn.bufferSize)

	for {
		select {
		case <-conn.stopCtx.Done():
			return
		case ch := <-conn.closeCh:
			close(ch)

			return
		default:
		}

		conn.logger.Infof("Creating stream to peer %x...", conn.peerID)

		grpcPeerConnection := conn.connectionPool.GetConnection(conn.peerID)
		var (
			stopped bool
			err     error
		)
		if grpcPeerConnection == nil {
			// The first optional-TLS probe can fail before a gRPC connection
			// exists. Use the same paced retry path as an established stream.
			// RemovePeer cancels and joins this owner before removing its entry.
			err = fmt.Errorf("no gRPC connection for peer %x", conn.peerID)
		} else {
			stopped, err = conn.handleConnection(grpcPeerConnection)
		}
		if stopped {
			return
		}

		if err != nil {
			conn.logger.
				WithFields(map[string]any{
					"error": err,
				}).
				Errorf("Failed to create stream to peer")
			// Report peer as unreachable
			if !conn.pushUnreachable(conn.peerID) {
				conn.logger.Errorf("Unreachable channel full, dropping unreachable")
			}

			// Wait before retrying
			//todo: make configurable
			reconnectDelay := conn.reconnectDelay
			if reconnectDelay <= 0 {
				reconnectDelay = time.Second
			}
			waitingDelayBeforeReconnect := time.Now().Add(reconnectDelay)

		drainLoop:
			for {
				select {
				case <-conn.stopCtx.Done():
					return
				case ch := <-conn.closeCh:
					close(ch)

					return
				case <-conn.highPriorityCh:
					conn.sendQueueInflight[0].Add(-1)
					conn.pushUnreachable(conn.peerID)
				case <-conn.mediumPriorityCh:
					conn.sendQueueInflight[1].Add(-1)
					conn.pushUnreachable(conn.peerID)
				case <-conn.lowPriorityCh:
					conn.sendQueueInflight[2].Add(-1)
					conn.pushUnreachable(conn.peerID)
				case <-conn.reconnected:
					// restart connection to prevent staled dns cached ip
					conn.logger.Infof("Restarting connection to peer %x...", conn.peerID)

					err := conn.connectionPool.RestartConnection(conn.peerID)
					if err != nil {
						conn.logger.Errorf("Failed to restart connection to peer: %v", err)
					}

					break drainLoop
				case <-time.After(time.Until(waitingDelayBeforeReconnect)):
					conn.logger.Infof("Restarting connection to peer %x...", conn.peerID)

					err := conn.connectionPool.RestartConnection(conn.peerID)
					if err != nil {
						conn.logger.Errorf("Failed to restart connection to peer: %v", err)
					}

					break drainLoop
				}
			}

			continue
		}
	}
}

// priorityStream represents a stream dedicated to a specific priority level.
type priorityStream struct {
	stream       grpc.BidiStreamingClient[rafttransportpb.SendMessageRequest, rafttransportpb.SendMessageResponse]
	priorityName string
}

const (
	transportProbeInterval   = time.Second
	transportLivenessTimeout = 5 * time.Second
)

// connectionLiveness belongs to one stream attempt. It does not infer delivery
// from a successful gRPC Send: that only means the message was buffered.
type connectionLiveness struct {
	mu          sync.Mutex
	timeout     time.Duration
	lastProbe   time.Time
	probeAt     time.Time
	probeID     uint64
	nextProbeID uint64
	sendAt      time.Time
}

func newConnectionLiveness() *connectionLiveness {
	return newConnectionLivenessWithTimeout(transportLivenessTimeout)
}

func newConnectionLivenessWithTimeout(timeout time.Duration) *connectionLiveness {
	if timeout <= 0 {
		timeout = transportLivenessTimeout
	}

	return &connectionLiveness{timeout: timeout, lastProbe: time.Now()}
}

func (l *connectionLiveness) beginSend() {
	l.mu.Lock()
	l.sendAt = time.Now()
	l.mu.Unlock()
}

func (l *connectionLiveness) endSend() {
	l.mu.Lock()
	l.sendAt = time.Time{}
	l.mu.Unlock()
}

func (l *connectionLiveness) beginProbe() (uint64, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.probeAt.IsZero() {
		return 0, false
	}
	l.nextProbeID++
	l.probeID = l.nextProbeID
	l.probeAt = time.Now()
	l.lastProbe = l.probeAt

	return l.probeID, true
}

func (l *connectionLiveness) acceptPong(id uint64) (time.Duration, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.probeAt.IsZero() || id != l.probeID {
		return 0, false
	}
	latency := time.Since(l.probeAt)
	l.probeAt = time.Time{}
	// The next probe cannot be due before the current one completes. Give
	// the sender a full scheduling interval after a valid delayed pong.
	l.lastProbe = time.Now()

	return latency, true
}

func (l *connectionLiveness) expired(now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	if !l.probeAt.IsZero() && now.Sub(l.probeAt) >= l.timeout {
		return true
	}
	if !l.sendAt.IsZero() {
		// A healthy flush may overlap the next probe deadline. The send has
		// its own deadline; the peer loop probes again after the flush.
		return now.Sub(l.sendAt) >= l.timeout
	}

	return now.Sub(l.lastProbe) >= l.timeout
}

func (conn *peerConnection) handleConnection(grpcPeerConnection *grpc.ClientConn) (bool, error) {
	client := rafttransportpb.NewRaftTransportServiceClient(grpcPeerConnection)

	// Use a cancelable context derived from conn.stopCtx so that:
	// 1. stop() can interrupt stream creation (via stopCancel)
	// 2. cancelling streamCtx unblocks all stream.Recv() calls in receive goroutines
	streamCtx, streamCancel := context.WithCancel(conn.stopCtx)
	defer streamCancel() // ensure cleanup on all early-return paths (e.g. createStream failure)

	// Create a stream for each priority level
	createStream := func(priorityName string) (grpc.BidiStreamingClient[rafttransportpb.SendMessageRequest, rafttransportpb.SendMessageResponse], error) {
		return client.StreamMessages(
			metadata.NewOutgoingContext(streamCtx, metadata.New(map[string]string{
				MetadataKeyNodeID:    strconv.FormatUint(conn.nodeID, 16),
				MetadataKeyPriority:  priorityName,
				MetadataKeyClusterID: conn.clusterID,
				"advertiseAddr":      conn.advertiseAddr,
				"serviceAddr":        conn.serviceAdvertiseAddr,
			})),
		)
	}

	highStream, err := createStream("high")
	if err != nil {
		return false, fmt.Errorf("failed to create high priority stream: %w", err)
	}

	defer func() { _ = highStream.CloseSend() }()

	mediumStream, err := createStream("medium")
	if err != nil {
		return false, fmt.Errorf("failed to create medium priority stream: %w", err)
	}

	defer func() { _ = mediumStream.CloseSend() }()

	lowStream, err := createStream("low")
	if err != nil {
		return false, fmt.Errorf("failed to create low priority stream: %w", err)
	}

	defer func() { _ = lowStream.CloseSend() }()

	conn.logger.Infof("Created 3 priority streams to peer")

	pending := make(map[uint64]uint64)
	liveness := newConnectionLivenessWithTimeout(conn.livenessTimeout)
	mu := sync.Mutex{}

	// drainPendingUnreachable marks all pending peers as unreachable under the lock.
	// Used on stream/send errors before returning from handleConnection.
	drainPendingUnreachable := func() {
		mu.Lock()
		for _, peerID := range pending {
			conn.pushUnreachable(peerID)
		}
		mu.Unlock()
	}

	defer func() {
		mu.Lock()
		orphaned := len(pending)
		mu.Unlock()

		if orphaned > 0 {
			conn.pendingResponseCounter.Add(
				context.Background(),
				-int64(orphaned),
				metric.WithAttributeSet(conn.peerAttributes),
			)
			conn.logger.WithFields(map[string]any{
				"orphanedMessages": orphaned,
			}).Infof("Cleaned up orphaned pending responses on connection close")
		}
	}()

	// Create a channel to signal when all receive goroutines have stopped
	var receiveWg sync.WaitGroup
	var watchdogWg sync.WaitGroup
	watchdogInterval := conn.watchdogInterval
	if watchdogInterval <= 0 {
		watchdogInterval = 100 * time.Millisecond
	}
	watchdogWg.Go(func() {
		ticker := time.NewTicker(watchdogInterval)
		defer ticker.Stop()
		for {
			select {
			case <-streamCtx.Done():
				return
			case now := <-ticker.C:
				if liveness.expired(now) {
					conn.logger.Errorf("Raft transport stream liveness deadline exceeded for peer %x", conn.peerID)
					streamCancel()

					return
				}
			}
		}
	})

	// Start a receive goroutine for each stream
	streams := []priorityStream{
		{stream: highStream, priorityName: "high"},
		{stream: mediumStream, priorityName: "medium"},
		{stream: lowStream, priorityName: "low"},
	}

	streamErrors := make(chan error, 3)

	// Ensure all receive goroutines have exited before handleConnection returns.
	// streamCancel() must run BEFORE receiveWg.Wait() to unblock Recv() calls.
	// Combined in a single defer to guarantee correct ordering (LIFO would
	// otherwise execute Wait before Cancel, causing a deadlock).
	defer func() {
		streamCancel()
		watchdogWg.Wait()
		receiveWg.Wait()
	}()

	for _, ps := range streams {
		receiveWg.Add(1)

		go func(ps priorityStream) {
			defer receiveWg.Done()

			for {
				res, err := ps.stream.Recv()
				if err != nil {
					streamErrors <- err

					return
				}

				switch msg := res.GetMessage().(type) {
				case *rafttransportpb.SendMessageResponse_Pong:
					if ps.priorityName != "high" {
						continue
					}
					latency, matched := liveness.acceptPong(msg.Pong.GetSeqId())
					if !matched {
						conn.logger.Errorf("Received unmatched ping response from peer")

						continue
					}

					conn.pingLatency.Record(
						context.Background(),
						latency.Seconds(),
						metric.WithAttributeSet(conn.peerAttributes),
					)

				case *rafttransportpb.SendMessageResponse_Raft:
					mu.Lock()
					for _, raftResp := range msg.Raft.GetMessages() {
						nodeID, ok := pending[raftResp.GetRequestId()]
						if ok {
							delete(pending, raftResp.GetRequestId())
							conn.pendingResponseCounter.Add(
								context.Background(),
								-1,
								metric.WithAttributeSet(conn.peerAttributes),
							)
						} else {
							conn.logger.
								WithFields(map[string]any{
									"request-id": raftResp.GetRequestId(),
									"priority":   ps.priorityName,
								}).
								Errorf("Received unexpected response from peer")
						}

						if !raftResp.GetSuccess() && ok {
							conn.logger.
								Errorf("Failed to send message on %s stream, peer respond with error: %s", ps.priorityName, raftResp.GetError())
							conn.pushUnreachable(nodeID)
						}
					}
					mu.Unlock()
				default:
					panic(fmt.Sprintf("received unexpected message type: %T", msg))
				}
			}
		}(ps)
	}

	probeTicks := conn.probeTicks
	if probeTicks == nil {
		pingInterval := time.NewTicker(transportProbeInterval)
		defer pingInterval.Stop()
		probeTicks = pingInterval.C
	}
	opts := proto.MarshalOptions{}
	sendProbe := func() error {
		probeID, ok := liveness.beginProbe()
		if !ok {
			return nil
		}
		// The peer loop remains the only sender on the high-priority stream.
		liveness.beginSend()
		err := highStream.Send(&rafttransportpb.SendMessageRequest{
			Message: &rafttransportpb.SendMessageRequest_Ping{
				Ping: &rafttransportpb.PingMessage{SeqId: probeID},
			},
		})
		liveness.endSend()

		return err
	}
	sendDueProbe := func() error {
		select {
		case <-probeTicks:
			return sendProbe()
		default:
			return nil
		}
	}

	// sendMessages handles sending a batch of raft messages on the specified stream
	sendMessages := func(stream grpc.BidiStreamingClient[rafttransportpb.SendMessageRequest, rafttransportpb.SendMessageResponse], msgs []*raftpb.Message) error {
		if len(msgs) == 0 {
			return nil
		}

		raftMessages := make([]*rafttransportpb.RaftRequestMessage, 0, len(msgs))
		requestMaxBytes := conn.requestMaxBytes
		if requestMaxBytes == 0 {
			requestMaxBytes = transport.GRPCMaxMsgSize
		}
		// Keep the serialized request, including its protobuf envelope, below
		// the gRPC limit. Raft's per-append and in-flight limits do not bound
		// the aggregate Ready batch received here.
		request := &rafttransportpb.SendMessageRequest{
			Message: &rafttransportpb.SendMessageRequest_Raft{
				Raft: &rafttransportpb.RaftRequestBatch{},
			},
		}
		batchPayloadSize := 0
		sendBatch := func() error {
			if len(raftMessages) == 0 {
				return nil
			}
			request.GetRaft().Messages = raftMessages
			mu.Lock()
			for _, message := range raftMessages {
				pending[message.GetId()] = conn.peerID
			}
			mu.Unlock()
			conn.pendingResponseCounter.Add(context.Background(), int64(len(raftMessages)), metric.WithAttributeSet(conn.peerAttributes))
			liveness.beginSend()
			err := stream.Send(request)
			if err != nil {
				liveness.endSend()
				mu.Lock()
				unanswered := 0
				for _, message := range raftMessages {
					if _, ok := pending[message.GetId()]; ok {
						delete(pending, message.GetId())
						unanswered++
					}
				}
				mu.Unlock()
				conn.pendingResponseCounter.Add(context.Background(), -int64(unanswered), metric.WithAttributeSet(conn.peerAttributes))
				conn.logger.WithFields(map[string]any{"error": err, "count": len(raftMessages)}).Errorf("Failed to send batch via stream")
				if !conn.pushUnreachable(conn.peerID) {
					conn.logger.Errorf("Unreachable channel full, dropping unreachable")
				}

				return err
			}
			conn.unreachableReported.Store(false)
			raftMessages = nil
			batchPayloadSize = 0

			// A large Ready can require many flushes. Give the watchdog a
			// response-bearing probe opportunity before the next flush.
			err = sendDueProbe()
			liveness.endSend()

			return err
		}

		for _, msg := range msgs {
			data, err := opts.MarshalAppend(conn.buf[:0], protoadapt.MessageV2Of(msg))
			if err != nil {
				conn.logger.
					WithFields(map[string]any{
						"error": err,
					}).
					Errorf("Failed to marshal message")

				continue
			}

			// Copy data since we reuse the buffer
			dataCopy := make([]byte, len(data))
			copy(dataCopy, data)

			mu.Lock()
			currentMessageID := conn.messageID
			conn.messageID++
			mu.Unlock()
			message := &rafttransportpb.RaftRequestMessage{
				Message: dataCopy,
				Id:      currentMessageID,
			}
			messageSize := raftRequestMessageWireSize(message)
			if raftRequestWireSize(batchPayloadSize+messageSize) > requestMaxBytes {
				if len(raftMessages) == 0 {
					if !conn.pushUnreachable(conn.peerID) {
						conn.logger.Errorf("Unreachable channel full, dropping unreachable")
					}

					return fmt.Errorf("raft message %d exceeds gRPC limit of %d bytes", currentMessageID, requestMaxBytes)
				}
				if err := sendBatch(); err != nil {
					return err
				}
				if raftRequestWireSize(messageSize) > requestMaxBytes {
					if !conn.pushUnreachable(conn.peerID) {
						conn.logger.Errorf("Unreachable channel full, dropping unreachable")
					}

					return fmt.Errorf("raft message %d exceeds gRPC limit of %d bytes", currentMessageID, requestMaxBytes)
				}
			}
			raftMessages = append(raftMessages, message)
			batchPayloadSize += messageSize
		}

		return sendBatch()
	}

	for {
		// Give a due probe one opportunity before the priority fast paths.
		// Otherwise a continuously nonempty queue can starve the ticker and
		// make the watchdog disconnect a healthy peer.
		if err := sendDueProbe(); err != nil {
			drainPendingUnreachable()

			return false, fmt.Errorf("sending probe to peer: %w", err)
		}

		// First, try non-blocking receives in priority order (high -> medium -> low)
		select {
		case msgs := <-conn.highPriorityCh:
			conn.sendQueueInflight[0].Add(-1)

			err := sendMessages(highStream, msgs)
			if err != nil {
				drainPendingUnreachable()

				return false, err
			}

			continue
		default:
		}

		select {
		case msgs := <-conn.mediumPriorityCh:
			conn.sendQueueInflight[1].Add(-1)

			err := sendMessages(mediumStream, msgs)
			if err != nil {
				drainPendingUnreachable()

				return false, err
			}

			continue
		default:
		}

		select {
		case msgs := <-conn.lowPriorityCh:
			conn.sendQueueInflight[2].Add(-1)

			err := sendMessages(lowStream, msgs)
			if err != nil {
				drainPendingUnreachable()

				return false, err
			}

			continue
		default:
		}

		// No messages available, do a blocking select on all channels
		select {
		case ch := <-conn.closeCh:
			// streamCancel() + receiveWg.Wait() are handled by defers.
			close(ch)

			return true, nil
		case err := <-streamErrors:
			drainPendingUnreachable()

			conn.logger.Errorf("Stream error: %v", err)

			return false, err
		case <-probeTicks:
			if err := sendProbe(); err != nil {
				drainPendingUnreachable()

				return false, fmt.Errorf("sending probe to peer: %w", err)
			}
		case msgs := <-conn.highPriorityCh:
			conn.sendQueueInflight[0].Add(-1)

			err := sendMessages(highStream, msgs)
			if err != nil {
				drainPendingUnreachable()

				return false, err
			}
		case msgs := <-conn.mediumPriorityCh:
			conn.sendQueueInflight[1].Add(-1)

			err := sendMessages(mediumStream, msgs)
			if err != nil {
				drainPendingUnreachable()

				return false, err
			}
		case msgs := <-conn.lowPriorityCh:
			conn.sendQueueInflight[2].Add(-1)

			err := sendMessages(lowStream, msgs)
			if err != nil {
				drainPendingUnreachable()

				return false, err
			}
		}
	}
}

func (conn *peerConnection) stop(ctx context.Context) error {
	conn.logger.Infof("Stopping peer connection")

	// Cancel the connection-level context. This unblocks:
	// 1. Any in-progress stream creation (StreamMessages call)
	// 2. All stream.Recv() calls in receive goroutines
	// 3. The drainLoop and top-of-loop checks in loop()
	// Combined, this ensures loop() exits promptly.
	conn.stopCancel()

	// Wait for loop() to fully exit, including all handleConnection defers
	// (streamCancel, receiveWg.Wait, CloseSend). This guarantees no leaked
	// goroutines from this peer connection.
	select {
	case <-conn.loopDone:
	case <-ctx.Done():
		return ctx.Err()
	}

	// loop() is gone, so no consumer drains the queues. Close them so
	// any future range-over-channel exits cleanly and the buffered
	// messages are GC'd promptly.
	//
	// Closing alone is not safe: pushMessages is called by t.Start after a
	// peer snapshot — it can race RemovePeer and would panic with "send on
	// closed channel" (the panic fires even inside a select-with-default).
	// pubMu serialises the close against in-flight sends: pushMessages
	// holds pubMu.RLock during the send; pubMu.Lock here waits for every
	// active send to finish, then we set stopped=true so subsequent calls
	// bail out before touching the channel. See #315.
	conn.pubMu.Lock()
	conn.stopped = true
	close(conn.highPriorityCh)
	close(conn.mediumPriorityCh)
	close(conn.lowPriorityCh)
	conn.pubMu.Unlock()

	return nil
}
