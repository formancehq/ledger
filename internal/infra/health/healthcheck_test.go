package health

import (
	"context"
	"math"
	"net"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/monitoring/diskusage"
	"github.com/formancehq/ledger/v3/internal/infra/transport"
	"github.com/formancehq/ledger/v3/internal/proto/clusterpb"
)

type diskUsageTestServer struct {
	clusterpb.UnimplementedClusterServiceServer

	calls atomic.Int64
}

func newFreshCollector(t *testing.T) *diskusage.Collector {
	t.Helper()

	provider := sdkmetric.NewMeterProvider()
	collector := diskusage.NewCollector(
		t.TempDir(),
		t.TempDir(),
		time.Hour,
		provider.Meter("health-check-test"),
	)
	collector.Start()
	t.Cleanup(collector.Stop)

	return collector
}

func (s *diskUsageTestServer) GetDiskUsage(context.Context, *clusterpb.GetDiskUsageRequest) (*clusterpb.DiskUsage, error) {
	s.calls.Add(1)

	return &clusterpb.DiskUsage{
		WalVolume: &clusterpb.VolumeUsage{
			UsedBytes:    10,
			TotalBytes:   100,
			ObservedAtUs: 1,
			Valid:        true,
		},
		DataVolume: &clusterpb.VolumeUsage{
			UsedBytes:    20,
			TotalBytes:   100,
			ObservedAtUs: 1,
			Valid:        true,
		},
	}, nil
}

func TestHealthChecker_LeadershipChangeInvalidatesWriteGate(t *testing.T) {
	t.Parallel()

	hc := &HealthChecker{checkNow: make(chan struct{}, 1)}
	hc.gate.Store(&gateState{leadershipEpoch: hc.leadershipEpoch.Load()})
	require.NoError(t, hc.CheckWritesAllowed())

	hc.OnLeadershipChange(false)
	require.Nil(t, hc.gate.Load())
	require.ErrorIs(t, hc.CheckWritesAllowed(), errGateNotReady)
	require.Equal(t, domain.KindUnavailable, errGateNotReady.Kind())
	require.Empty(t, hc.checkNow)

	hc.OnLeadershipChange(true)
	require.Nil(t, hc.gate.Load())
	require.ErrorIs(t, hc.CheckWritesAllowed(), errGateNotReady)
	require.Empty(t, hc.checkNow)

	hc.OnLeaderReady()
	require.Len(t, hc.checkNow, 1)
}

func TestHealthChecker_LeaderUsesFreshLocalAndRemoteSamples(t *testing.T) {
	t.Parallel()

	collector := newFreshCollector(t)

	pool := transport.NewConnectionPool(transport.TLSPolicy{}, transport.PoolConfig{})
	t.Cleanup(func() {
		require.NoError(t, pool.Close())
	})

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	handler := &diskUsageTestServer{}
	clusterpb.RegisterClusterServiceServer(server, handler)
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- server.Serve(listener)
	}()
	t.Cleanup(func() {
		server.Stop()
		require.NoError(t, <-serveErr)
	})
	require.NoError(t, pool.AddPeer(8, listener.Addr().String()))

	ns := NewMocknodeState(gomock.NewController(t))
	ns.EXPECT().IsLeader().Return(true)
	ns.EXPECT().GetNodeID().Return(uint64(7))
	ns.EXPECT().MemberIDs().Return([]uint64{7, 8})

	hc := &HealthChecker{
		node:        ns,
		collector:   collector,
		servicePool: pool,
		logger:      logging.Testing(),
		thresholds: Thresholds{
			WALBlock:   1.1,
			WALResume:  0.000000001,
			DataBlock:  1.1,
			DataResume: 0.000000001,
		},
	}

	hc.OnLeadershipChange(true)
	require.ErrorIs(t, hc.CheckWritesAllowed(), errGateNotReady)
	hc.check(make(chan struct{}))

	require.Equal(t, int64(1), handler.calls.Load())
	require.NoError(t, hc.CheckWritesAllowed())
	require.False(t, hc.gate.Load().diskBlocked)
}

func TestHealthChecker_NewLeaderCanOpenWithUnavailablePeer(t *testing.T) {
	t.Parallel()

	collector := newFreshCollector(t)
	pool := transport.NewConnectionPool(transport.TLSPolicy{}, transport.PoolConfig{})
	t.Cleanup(func() {
		require.NoError(t, pool.Close())
	})
	provider := sdkmetric.NewMeterProvider()
	pollFailures, err := provider.Meter("health-check-test").Int64Counter("test.new-leader.poll.failures")
	require.NoError(t, err)

	ns := NewMocknodeState(gomock.NewController(t))
	ns.EXPECT().IsLeader().Return(true)
	ns.EXPECT().GetNodeID().Return(uint64(7))
	ns.EXPECT().MemberIDs().Return([]uint64{7, 8})
	hc := &HealthChecker{
		node:         ns,
		collector:    collector,
		servicePool:  pool,
		logger:       logging.Testing(),
		pollFailures: pollFailures,
		thresholds: Thresholds{
			WALBlock:   1.1,
			WALResume:  1,
			DataBlock:  1.1,
			DataResume: 1,
		},
	}

	hc.OnLeadershipChange(true)
	require.ErrorIs(t, hc.CheckWritesAllowed(), errGateNotReady)
	hc.check(make(chan struct{}))

	require.NotNil(t, hc.gate.Load())
	require.NoError(t, hc.CheckWritesAllowed(), "an unavailable peer must not synthesize a permanent block for a new leader")
}

func TestHealthChecker_NewLeaderRequiresFreshLocalSample(t *testing.T) {
	t.Parallel()

	collector := &diskusage.Collector{}
	ctrl := gomock.NewController(t)
	ns := NewMocknodeState(ctrl)
	ns.EXPECT().IsLeader().Return(true)
	ns.EXPECT().GetNodeID().Return(uint64(7))
	ns.EXPECT().MemberIDs().Return([]uint64{7})
	hc := &HealthChecker{
		node:        ns,
		collector:   collector,
		servicePool: NewMockpeerConnections(ctrl),
		logger:      logging.Testing(),
		thresholds: Thresholds{
			WALBlock:   0.8,
			WALResume:  0.75,
			DataBlock:  0.8,
			DataResume: 0.75,
		},
	}

	hc.OnLeadershipChange(true)
	hc.check(make(chan struct{}))

	require.Nil(t, hc.gate.Load())
	require.ErrorIs(t, hc.CheckWritesAllowed(), errGateNotReady)
}

func TestHealthChecker_OldLeadershipEpochCannotPublish(t *testing.T) {
	t.Parallel()

	hc := &HealthChecker{}
	oldEpoch := hc.leadershipEpoch.Load()
	hc.OnLeadershipChange(false)
	hc.OnLeadershipChange(true)

	// Simulate a slow check from the previous term completing after the two
	// synchronous transition callbacks.
	hc.gate.Store(&gateState{leadershipEpoch: oldEpoch})
	require.ErrorIs(t, hc.CheckWritesAllowed(), errGateNotReady)
}

func TestHealthChecker_MissingCommittedPeerCannotClearDiskGate(t *testing.T) {
	t.Parallel()

	collector := newFreshCollector(t)
	pool := transport.NewConnectionPool(transport.TLSPolicy{}, transport.PoolConfig{})
	t.Cleanup(func() {
		require.NoError(t, pool.Close())
	})

	provider := sdkmetric.NewMeterProvider()
	pollFailures, err := provider.Meter("health-check-test").Int64Counter("test.poll.failures")
	require.NoError(t, err)

	ns := NewMocknodeState(gomock.NewController(t))
	ns.EXPECT().IsLeader().Return(true)
	ns.EXPECT().GetNodeID().Return(uint64(7))
	ns.EXPECT().MemberIDs().Return([]uint64{7, 8})

	hc := &HealthChecker{
		node:         ns,
		collector:    collector,
		servicePool:  pool,
		logger:       logging.Testing(),
		pollFailures: pollFailures,
		thresholds: Thresholds{
			WALBlock:   1.1,
			WALResume:  1,
			DataBlock:  1.1,
			DataResume: 1,
		},
	}
	hc.gate.Store(&gateState{diskBlocked: true})

	hc.check(make(chan struct{}))

	require.ErrorIs(t, hc.CheckWritesAllowed(), domain.ErrWritesBlockedDiskFull)
	require.True(t, hc.gate.Load().diskBlocked)
}

// pollTestServer answers below-resume disk usage after delay, reporting
// sampleAge as the server-computed age. It serves synctest bubbles only.
type pollTestServer struct {
	clusterpb.UnimplementedClusterServiceServer

	delay     time.Duration
	sampleAge atomic.Int64
	answered  atomic.Int32
	// nodeTimeAnswered counts clock queries answered successfully.
	nodeTimeAnswered atomic.Int32
}

func (s *pollTestServer) GetDiskUsage(ctx context.Context, _ *clusterpb.GetDiskUsageRequest) (*clusterpb.DiskUsage, error) {
	timer := time.NewTimer(s.delay)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	s.answered.Add(1)
	volume := &clusterpb.VolumeUsage{
		UsedBytes:    10,
		TotalBytes:   100,
		ObservedAtUs: 1,
		SampleAgeMs:  uint64(time.Duration(s.sampleAge.Load()).Milliseconds()),
		Valid:        true,
	}

	return &clusterpb.DiskUsage{WalVolume: volume, DataVolume: volume}, nil
}

func (s *pollTestServer) GetNodeTime(context.Context, *clusterpb.GetNodeTimeRequest) (*clusterpb.NodeTime, error) {
	s.nodeTimeAnswered.Add(1)

	return &clusterpb.NodeTime{TimestampUs: uint64(time.Now().UnixMicro())}, nil // #nosec G115 -- The current time is positive.
}

func pollTestConn(t *testing.T, impl clusterpb.ClusterServiceServer) *grpc.ClientConn {
	t.Helper()

	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	clusterpb.RegisterClusterServiceServer(server, impl)
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = server.Serve(listener) // Stop closes the listener during cleanup.
	}()
	t.Cleanup(func() {
		server.Stop()
		<-served
	})

	conn, err := grpc.NewClient("passthrough:///health-poll",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })

	return conn
}

// A sample that is fresh when read but expires while later peers are polled
// must not clear an established disk block.
func TestHealthChecker_SampleExpiringDuringPollCannotClearDiskGate(t *testing.T) {
	t.Parallel()

	const slowPoll = 3 * time.Second // below healthCheckCallTimeout
	nearlyStale := diskusage.MaximumSampleAge - 2*time.Second

	newChecker := func(t *testing.T, peers map[uint64]*grpc.ClientConn) *HealthChecker {
		t.Helper()

		ctrl := gomock.NewController(t)
		members := []uint64{7}
		pool := NewMockpeerConnections(ctrl)
		for peerID, conn := range peers {
			members = append(members, peerID)
			pool.EXPECT().GetConnection(peerID).Return(conn).AnyTimes()
		}
		slices.Sort(members)
		ns := NewMocknodeState(ctrl)
		ns.EXPECT().IsLeader().Return(true).AnyTimes()
		ns.EXPECT().GetNodeID().Return(uint64(7)).AnyTimes()
		ns.EXPECT().MemberIDs().Return(members).AnyTimes()
		pollFailures, err := sdkmetric.NewMeterProvider().Meter("health-check-test").Int64Counter("test.expiry.poll.failures")
		require.NoError(t, err)

		hc := &HealthChecker{
			node:         ns,
			collector:    newFreshCollector(t),
			servicePool:  pool,
			logger:       logging.Testing(),
			pollFailures: pollFailures,
			thresholds: Thresholds{
				WALBlock:   1.1,
				WALResume:  1,
				DataBlock:  1.1,
				DataResume: 1,
			},
		}
		hc.gate.Store(&gateState{diskBlocked: true, leadershipEpoch: hc.leadershipEpoch.Load()})

		return hc
	}

	t.Run("local", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			hc := newChecker(t, map[uint64]*grpc.ClientConn{
				8: pollTestConn(t, &pollTestServer{delay: slowPoll}),
			})

			time.Sleep(nearlyStale)
			hc.check(make(chan struct{}))
			require.ErrorIs(t, hc.CheckWritesAllowed(), domain.ErrWritesBlockedDiskFull)

			hc.collector = newFreshCollector(t)
			hc.check(make(chan struct{}))
			require.NoError(t, hc.CheckWritesAllowed())
		})
	})

	t.Run("remote", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			agingPeer := &pollTestServer{}
			agingPeer.sampleAge.Store(int64(nearlyStale))
			hc := newChecker(t, map[uint64]*grpc.ClientConn{
				8: pollTestConn(t, agingPeer),
				9: pollTestConn(t, &pollTestServer{delay: slowPoll}),
			})

			hc.check(make(chan struct{}))
			require.ErrorIs(t, hc.CheckWritesAllowed(), domain.ErrWritesBlockedDiskFull)

			agingPeer.sampleAge.Store(0)
			hc.check(make(chan struct{}))
			require.NoError(t, hc.CheckWritesAllowed())
		})
	})
}

func TestSampleAge(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, time.September, 3, 12, 0, 0, 0, time.UTC)
	require.Zero(t, sampleAge(now, time.Time{}))
	require.Zero(t, sampleAge(now, now.Add(time.Second)))
	require.Equal(t, 12*time.Second, sampleAge(now, now.Add(-12*time.Second)))
}

func TestVolumeSampleAgeSaturates(t *testing.T) {
	t.Parallel()

	require.Equal(t, 7*time.Millisecond, volumeSampleAge(7))
	require.Equal(t, time.Duration(math.MaxInt64), volumeSampleAge(math.MaxUint64))
}

func TestRemoteVolumeValidity(t *testing.T) {
	t.Parallel()

	valid := &clusterpb.VolumeUsage{
		TotalBytes:   100,
		ObservedAtUs: uint64(time.Now().UnixMicro()),
		SampleAgeMs:  uint64(diskusage.MaximumSampleAge.Milliseconds()),
		Valid:        true,
	}
	ok, diagnostic := remoteVolumeValidity(valid)
	require.True(t, ok)
	require.Empty(t, diagnostic)

	tests := []struct {
		name       string
		volume     *clusterpb.VolumeUsage
		diagnostic string
	}{
		{name: "missing volume", diagnostic: "missing"},
		{name: "failed collection", volume: &clusterpb.VolumeUsage{Error: "input/output error"}, diagnostic: "input/output error"},
		{name: "failed collection without diagnostic", volume: &clusterpb.VolumeUsage{}, diagnostic: "latest collection attempt failed"},
		{name: "zero total", volume: &clusterpb.VolumeUsage{Valid: true, ObservedAtUs: 1}, diagnostic: "totalBytes"},
		{name: "missing observation time", volume: &clusterpb.VolumeUsage{Valid: true, TotalBytes: 100}, diagnostic: "observedAtUs"},
		{
			name: "stale sample",
			volume: &clusterpb.VolumeUsage{
				Valid:        true,
				TotalBytes:   100,
				ObservedAtUs: 1,
				SampleAgeMs:  uint64(diskusage.MaximumSampleAge.Milliseconds()) + 1,
			},
			diagnostic: "stale",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ok, diagnostic := remoteVolumeValidity(tt.volume)
			require.False(t, ok)
			require.Contains(t, diagnostic, tt.diagnostic)
		})
	}
}

// TestCheckWritesAllowed_NoTornStateBetweenReasons locks in the single-atomic
// publish: while the gate flips between two distinct block reasons (disk-only
// and skew-only), a concurrent reader must never observe an "allowed" state. The
// previous two-atomic design (separate diskBlocked/skewBlocked stores) had a
// torn-read window where both bits briefly read false mid-transition; this test
// fails under that design and passes once the verdict is published atomically.
// Run under -race to also catch the data race on the old fields.
func TestCheckWritesAllowed_NoTornStateBetweenReasons(t *testing.T) {
	t.Parallel()

	hc := &HealthChecker{}
	hc.gate.Store(&gateState{diskBlocked: true})

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := range 200000 {
			if i%2 == 0 {
				hc.gate.Store(&gateState{diskBlocked: true, skewBlocked: false})
			} else {
				hc.gate.Store(&gateState{diskBlocked: false, skewBlocked: true})
			}
		}
	}()

	for {
		select {
		case <-done:
			return
		default:
			// Either reason blocks; the gate must never appear open mid-transition.
			require.Error(t, hc.CheckWritesAllowed())
		}
	}
}

// newRestartTestChecker builds a leader checking peer 8, whose connection is
// whatever conns hands out for each poll.
func newRestartTestChecker(t *testing.T, ctrl *gomock.Controller, pool *MockpeerConnections, name string) *HealthChecker {
	t.Helper()

	ns := NewMocknodeState(ctrl)
	ns.EXPECT().IsLeader().Return(true).AnyTimes()
	ns.EXPECT().GetNodeID().Return(uint64(7)).AnyTimes()
	ns.EXPECT().MemberIDs().Return([]uint64{7, 8}).AnyTimes()
	pollFailures, err := sdkmetric.NewMeterProvider().Meter("health-check-test").Int64Counter("test." + name + ".poll.failures")
	require.NoError(t, err)

	return &HealthChecker{
		node:         ns,
		collector:    newFreshCollector(t),
		servicePool:  pool,
		logger:       logging.Testing(),
		pollFailures: pollFailures,
	}
}

// A peer whose polls keep failing gets its connection re-dialed on the third
// failure, the next poll then succeeds on the replacement connection, and the
// count starts again afterwards.
func TestHealthChecker_RestartsStuckPeerConnection(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		stuck := pollTestConn(t, &pollTestServer{delay: 2 * healthCheckCallTimeout})
		replacementServer := &pollTestServer{}
		replacement := pollTestConn(t, replacementServer)

		current := stuck
		pool := NewMockpeerConnections(ctrl)
		pool.EXPECT().GetConnection(uint64(8)).DoAndReturn(func(uint64) *grpc.ClientConn { return current }).AnyTimes()
		restarts := 0
		pool.EXPECT().RestartConnectionIfCurrent(uint64(8), stuck).DoAndReturn(func(uint64, *grpc.ClientConn) (bool, error) {
			restarts++
			current = replacement

			return true, nil
		}).Times(1)

		hc := newRestartTestChecker(t, ctrl, pool, "restart")

		for range peerRestartAfterFailures - 1 {
			hc.check(make(chan struct{}))
			require.Zero(t, restarts, "no restart before the third failure")
		}

		hc.check(make(chan struct{}))
		require.Equal(t, 1, restarts, "the restart happens on the third failure")

		// The next poll goes to the replacement and succeeds, and nothing is
		// restarted again.
		hc.check(make(chan struct{}))
		hc.check(make(chan struct{}))
		require.Equal(t, 1, restarts)
		require.Equal(t, int32(2), replacementServer.answered.Load(), "the polls after the restart succeed on the replacement")
	})
}

// The clock check of the poll that triggers a restart still runs on the
// connection that was polled: the restart waits until it is done, so the check
// is a real measurement and not a failure caused by the connection being closed.
func TestHealthChecker_ClockCheckFinishesBeforeRestart(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		server := &pollTestServer{delay: 2 * healthCheckCallTimeout}
		stuck := pollTestConn(t, server)

		pool := NewMockpeerConnections(ctrl)
		pool.EXPECT().GetConnection(uint64(8)).Return(stuck).AnyTimes()
		answeredAtRestart := int32(-1)
		pool.EXPECT().RestartConnectionIfCurrent(uint64(8), stuck).DoAndReturn(func(uint64, *grpc.ClientConn) (bool, error) {
			answeredAtRestart = server.nodeTimeAnswered.Load()

			return true, nil
		}).Times(1)

		hc := newRestartTestChecker(t, ctrl, pool, "clock")
		hc.clockSkewThreshold = time.Second

		for range peerRestartAfterFailures {
			hc.check(make(chan struct{}))
		}

		require.Equal(t, int32(peerRestartAfterFailures), answeredAtRestart, "the clock check of the restarting poll was answered before the restart")
	})
}

// Failures on one connection do not add up with failures on a connection that
// replaced it, and a restart only ever targets the connection that failed.
func TestHealthChecker_ConnectionReplacedBetweenPollsResetsCount(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		oldConn := pollTestConn(t, &pollTestServer{delay: 2 * healthCheckCallTimeout})
		newConn := pollTestConn(t, &pollTestServer{delay: 2 * healthCheckCallTimeout})

		polls := 0
		results := []*grpc.ClientConn{oldConn, oldConn, newConn, newConn, newConn}
		pool := NewMockpeerConnections(ctrl)
		pool.EXPECT().GetConnection(uint64(8)).DoAndReturn(func(uint64) *grpc.ClientConn {
			conn := results[polls]
			polls++

			return conn
		}).Times(len(results))
		// Two failures on the old connection and one on the new one must not
		// restart anything. Only after three failures on the new connection is it
		// restarted, and the old connection never is.
		restarts := 0
		pool.EXPECT().RestartConnectionIfCurrent(gomock.Any(), oldConn).Times(0)
		pool.EXPECT().RestartConnectionIfCurrent(uint64(8), newConn).DoAndReturn(func(uint64, *grpc.ClientConn) (bool, error) {
			restarts++

			return true, nil
		}).Times(1)

		hc := newRestartTestChecker(t, ctrl, pool, "replaced")

		for range 3 {
			hc.check(make(chan struct{}))
		}
		require.Zero(t, restarts, "failures on the old connection do not count against the new one")

		for range 2 {
			hc.check(make(chan struct{}))
		}
		require.Equal(t, 1, restarts, "the new connection is restarted after its own third failure")
	})
}

// When the pool already replaced the connection by the time of the restart, the
// pool reports that nothing was restarted. That is not an error, and counting
// starts again.
func TestHealthChecker_RestartOfReplacedConnectionIsSkipped(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		stuck := pollTestConn(t, &pollTestServer{delay: 2 * healthCheckCallTimeout})

		pool := NewMockpeerConnections(ctrl)
		pool.EXPECT().GetConnection(uint64(8)).Return(stuck).AnyTimes()
		// Two rounds of three failures: each round ends in one restart attempt,
		// which the pool declines.
		pool.EXPECT().RestartConnectionIfCurrent(uint64(8), stuck).Return(false, nil).Times(2)

		hc := newRestartTestChecker(t, ctrl, pool, "declined")

		for range 2 * peerRestartAfterFailures {
			hc.check(make(chan struct{}))
		}
	})
}

// A successful poll clears the count, so failures separated by a success never
// add up to a re-dial.
func TestHealthChecker_SuccessClearsPeerFailureCount(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		failing := pollTestConn(t, &pollTestServer{delay: 2 * healthCheckCallTimeout})
		working := pollTestConn(t, &pollTestServer{})

		polls := 0
		results := []*grpc.ClientConn{failing, failing, working, failing, failing}
		pool := NewMockpeerConnections(ctrl)
		pool.EXPECT().GetConnection(uint64(8)).DoAndReturn(func(uint64) *grpc.ClientConn {
			conn := results[polls]
			polls++

			return conn
		}).Times(len(results))
		pool.EXPECT().RestartConnectionIfCurrent(gomock.Any(), gomock.Any()).Times(0)

		ns := NewMocknodeState(ctrl)
		ns.EXPECT().IsLeader().Return(true).AnyTimes()
		ns.EXPECT().GetNodeID().Return(uint64(7)).AnyTimes()
		ns.EXPECT().MemberIDs().Return([]uint64{7, 8}).AnyTimes()
		pollFailures, err := sdkmetric.NewMeterProvider().Meter("health-check-test").Int64Counter("test.clear.poll.failures")
		require.NoError(t, err)

		hc := &HealthChecker{
			node:         ns,
			collector:    newFreshCollector(t),
			servicePool:  pool,
			logger:       logging.Testing(),
			pollFailures: pollFailures,
		}

		for range results {
			hc.check(make(chan struct{}))
		}
	})
}

// Failures counted in one leadership term do not add up with failures of a
// later term, also when the node lost and regained leadership between two polls
// and so never ran as a follower in between.
func TestHealthChecker_LeadershipChangeClearsPeerFailureCount(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		stuck := pollTestConn(t, &pollTestServer{delay: 2 * healthCheckCallTimeout})
		pool := NewMockpeerConnections(ctrl)
		pool.EXPECT().GetConnection(uint64(8)).Return(stuck).AnyTimes()
		restarts := 0
		pool.EXPECT().RestartConnectionIfCurrent(uint64(8), stuck).DoAndReturn(func(uint64, *grpc.ClientConn) (bool, error) {
			restarts++

			return true, nil
		}).Times(1)

		hc := newRestartTestChecker(t, ctrl, pool, "term")

		hc.check(make(chan struct{}))
		hc.check(make(chan struct{}))

		// A new term starts without any follower poll in between.
		hc.OnLeadershipChange(true)

		hc.check(make(chan struct{}))
		hc.check(make(chan struct{}))
		require.Zero(t, restarts, "two failures in each of two terms are not three in a row")

		// Counting continues inside the new term.
		hc.check(make(chan struct{}))
		require.Equal(t, 1, restarts)
	})
}

// Losing leadership clears the counts too, when the node polls as a follower in
// between.
func TestHealthChecker_LeadershipLossClearsPeerFailureCount(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		stuck := pollTestConn(t, &pollTestServer{delay: 2 * healthCheckCallTimeout})
		pool := NewMockpeerConnections(ctrl)
		pool.EXPECT().GetConnection(uint64(8)).Return(stuck).AnyTimes()
		pool.EXPECT().RestartConnectionIfCurrent(gomock.Any(), gomock.Any()).Times(0)

		leader := true
		ns := NewMocknodeState(ctrl)
		ns.EXPECT().IsLeader().DoAndReturn(func() bool { return leader }).AnyTimes()
		ns.EXPECT().GetNodeID().Return(uint64(7)).AnyTimes()
		ns.EXPECT().MemberIDs().Return([]uint64{7, 8}).AnyTimes()
		pollFailures, err := sdkmetric.NewMeterProvider().Meter("health-check-test").Int64Counter("test.loss.poll.failures")
		require.NoError(t, err)

		hc := &HealthChecker{
			node:         ns,
			collector:    newFreshCollector(t),
			servicePool:  pool,
			logger:       logging.Testing(),
			pollFailures: pollFailures,
		}

		hc.check(make(chan struct{}))
		hc.check(make(chan struct{}))

		hc.OnLeadershipChange(false)
		leader = false
		hc.check(make(chan struct{}))

		hc.OnLeadershipChange(true)
		leader = true
		hc.check(make(chan struct{}))
		hc.check(make(chan struct{}))
	})
}
