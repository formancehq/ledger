package grpc

import (
	"context"
	"fmt"
	"math"
	"net"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"
	ggrpc "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/pkg/version"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/proto/signaturepb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestLogSubscriptionLimitConfiguration(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name  string
		limit int
		want  int
	}{
		{name: "default", limit: 0, want: 8},
		{name: "custom", limit: 2, want: 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			server := NewBucketServiceServer(testLogger(), nil, nil, nil, nil, nil, nil, nil, 0, "", noop.NewMeterProvider(), nil, nil, version.Info{}, tt.limit)
			require.Equal(t, tt.want, server.(*BucketServiceServerImpl).maxLogSubscriptions)
		})
	}
}

func TestLogSubscriptionLimitCoversBlockedInitialReceive(t *testing.T) {
	t.Parallel()
	impl := &BucketServiceServerImpl{maxLogSubscriptions: 1}
	listener := bufconn.Listen(1 << 20)
	server := ggrpc.NewServer()
	RegisterBucketService(server, impl)
	serveErr := make(chan error, 1)
	go func() { serveErr <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		require.NoError(t, <-serveErr)
	})
	conn, err := ggrpc.NewClient("passthrough:///subscription-capacity",
		ggrpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
		ggrpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	first, err := conn.NewStream(ctx, &ggrpc.StreamDesc{ServerStreams: true}, servicepb.BucketService_SubscribeLogs_FullMethodName)
	require.NoError(t, err)
	require.NotNil(t, first)
	require.Eventually(t, func() bool {
		impl.subscribeMu.Lock()
		defer impl.subscribeMu.Unlock()

		return impl.activeSubscriptions == 1
	}, 5*time.Second, 10*time.Millisecond)

	second, err := conn.NewStream(t.Context(), &ggrpc.StreamDesc{ServerStreams: true}, servicepb.BucketService_SubscribeLogs_FullMethodName)
	require.NoError(t, err)
	err = second.RecvMsg(&commonpb.Log{})
	require.Equal(t, codes.ResourceExhausted, status.Code(err))

	cancel()
	require.Eventually(t, func() bool {
		impl.subscribeMu.Lock()
		defer impl.subscribeMu.Unlock()

		return impl.activeSubscriptions == 0
	}, 5*time.Second, 10*time.Millisecond)

	third, err := conn.NewStream(t.Context(), &ggrpc.StreamDesc{ServerStreams: true}, servicepb.BucketService_SubscribeLogs_FullMethodName)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		impl.subscribeMu.Lock()
		defer impl.subscribeMu.Unlock()

		return impl.activeSubscriptions == 1
	}, 5*time.Second, 10*time.Millisecond)
	require.NoError(t, third.CloseSend())
	err = third.RecvMsg(&commonpb.Log{})
	require.Error(t, err)
	require.Eventually(t, func() bool {
		impl.subscribeMu.Lock()
		defer impl.subscribeMu.Unlock()

		return impl.activeSubscriptions == 0
	}, 5*time.Second, 10*time.Millisecond)
}

func TestReadLogSubscriptionPageUsesExclusiveGlobalSequence(t *testing.T) {
	t.Parallel()
	logs := []*commonpb.Log{
		{Sequence: 1, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_Apply{Apply: &commonpb.ApplyLedgerLog{LedgerName: "first", Log: &commonpb.LedgerLog{Id: 1}}}}},
		{Sequence: 2, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_Apply{Apply: &commonpb.ApplyLedgerLog{LedgerName: "second", Log: &commonpb.LedgerLog{Id: 1}}}}},
		{Sequence: 3, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_RemovedEventsSink{RemovedEventsSink: &commonpb.RemovedEventsSinkLog{Name: "old"}}}},
	}
	store, err := dal.NewStore(t.TempDir(), noopLogger{}, noop.NewMeterProvider().Meter("test"), dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	batch := store.OpenWriteSession()
	for _, log := range logs {
		key := dal.NewKeyBuilder().PutZonePrefix(dal.ZoneHistory, dal.SubHistoryLog).PutUint64(log.GetSequence()).Build()
		require.NoError(t, batch.SetProto(key, log))
	}
	require.NoError(t, batch.Commit())
	impl := &BucketServiceServerImpl{store: store}
	page, err := impl.readLogSubscriptionPage(context.Background(), 0, 3)
	require.NoError(t, err)
	require.Equal(t, logs, page)
	page, err = impl.readLogSubscriptionPage(context.Background(), 1, 3)
	require.NoError(t, err)
	require.Equal(t, logs[1:], page)
	page, err = impl.readLogSubscriptionPage(context.Background(), 3, 3)
	require.NoError(t, err)
	require.Empty(t, page)
	page, err = impl.readLogSubscriptionPage(context.Background(), 0, 2)
	require.NoError(t, err)
	require.Equal(t, logs[:2], page)
}

func TestReadLogSubscriptionPageLimitsCountAndContinues(t *testing.T) {
	t.Parallel()
	store, err := dal.NewStore(t.TempDir(), noopLogger{}, noop.NewMeterProvider().Meter("test"), dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })

	logs := make([]*commonpb.Log, 17)
	batch := store.OpenWriteSession()
	for i := range logs {
		logs[i] = &commonpb.Log{
			Sequence: uint64(i + 1),
			Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_RemovedEventsSink{
				RemovedEventsSink: &commonpb.RemovedEventsSinkLog{Name: fmt.Sprintf("sink-%02d", i+1)},
			}},
		}
		key := dal.NewKeyBuilder().PutZonePrefix(dal.ZoneHistory, dal.SubHistoryLog).PutUint64(logs[i].GetSequence()).Build()
		require.NoError(t, batch.SetProto(key, logs[i]))
	}
	require.NoError(t, batch.Commit())

	impl := &BucketServiceServerImpl{store: store}
	first, err := impl.readLogSubscriptionPage(t.Context(), 0, 17)
	require.NoError(t, err)
	require.Len(t, first, 16)
	require.Equal(t, logs[:16], first)

	second, err := impl.readLogSubscriptionPage(t.Context(), first[len(first)-1].GetSequence(), 17)
	require.NoError(t, err)
	require.Equal(t, logs[16:], second)

	final, err := impl.readLogSubscriptionPage(t.Context(), second[0].GetSequence(), 17)
	require.NoError(t, err)
	require.Empty(t, final)
}

func TestReadLogSubscriptionPageLimitsBytesAndContinues(t *testing.T) {
	t.Parallel()
	store, err := dal.NewStore(t.TempDir(), noopLogger{}, noop.NewMeterProvider().Meter("test"), dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })

	logs := []*commonpb.Log{
		{Sequence: 1, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_RemovedEventsSink{
			RemovedEventsSink: &commonpb.RemovedEventsSinkLog{Name: strings.Repeat("a", 5<<20)},
		}}},
		{Sequence: 2, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_RemovedEventsSink{
			RemovedEventsSink: &commonpb.RemovedEventsSinkLog{Name: strings.Repeat("b", 5<<20)},
		}}},
	}
	require.Less(t, logs[0].SizeVT(), 8<<20)
	require.Less(t, logs[1].SizeVT(), 8<<20)
	require.Greater(t, logs[0].SizeVT()+logs[1].SizeVT(), 8<<20)

	batch := store.OpenWriteSession()
	for _, log := range logs {
		key := dal.NewKeyBuilder().PutZonePrefix(dal.ZoneHistory, dal.SubHistoryLog).PutUint64(log.GetSequence()).Build()
		require.NoError(t, batch.SetProto(key, log))
	}
	require.NoError(t, batch.Commit())

	impl := &BucketServiceServerImpl{store: store}
	first, err := impl.readLogSubscriptionPage(t.Context(), 0, 2)
	require.NoError(t, err)
	require.Len(t, first, 1)
	require.EqualValues(t, 1, first[0].GetSequence())

	second, err := impl.readLogSubscriptionPage(t.Context(), first[0].GetSequence(), 2)
	require.NoError(t, err)
	require.Len(t, second, 1)
	require.EqualValues(t, 2, second[0].GetSequence())

	final, err := impl.readLogSubscriptionPage(t.Context(), second[0].GetSequence(), 2)
	require.NoError(t, err)
	require.Empty(t, final)
}

type capturedLogStream struct {
	servicepb.BucketService_SubscribeLogsServer

	log *commonpb.Log
}

func (s *capturedLogStream) Send(log *commonpb.Log) error {
	s.log = log

	return nil
}

type blockedLogStream struct {
	servicepb.BucketService_SubscribeLogsServer

	entered chan struct{}
	release chan struct{}
	exited  chan struct{}
}

func (s *blockedLogStream) Send(*commonpb.Log) error {
	close(s.entered)
	<-s.release
	close(s.exited)

	return nil
}

func TestSendSubscribedLogTimesOutBlockedSubscriber(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stream := &blockedLogStream{
			entered: make(chan struct{}),
			release: make(chan struct{}),
			exited:  make(chan struct{}),
		}
		defer func() {
			close(stream.release)
			synctest.Wait()
			select {
			case <-stream.exited:
			default:
				t.Error("blocked Send goroutine did not exit after release")
			}
		}()

		result := make(chan error, 1)
		go func() { result <- sendSubscribedLog(t.Context(), stream, &commonpb.Log{Sequence: 1}) }()
		synctest.Wait()
		select {
		case <-stream.entered:
		default:
			t.Fatal("Send was not called")
		}
		select {
		case err := <-result:
			require.Equal(t, codes.DeadlineExceeded, status.Code(err))
			require.ErrorContains(t, err, "log subscriber is too slow")
		case <-time.After(logSubscriptionSendTimeout + time.Second):
			t.Fatal("blocked Send did not time out")
		}
	})
}

func TestSubscribeLogsRedactsCredentialsBeforeSend(t *testing.T) {
	t.Parallel()
	const secret = "synthetic-subscription-secret" // #nosec G101 -- Synthetic test credential.
	tests := []struct {
		name   string
		log    *commonpb.Log
		marker string
	}{
		{name: "sink configuration", marker: "[redacted]", log: &commonpb.Log{Sequence: 1, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_AddedEventsSink{AddedEventsSink: &commonpb.AddedEventsSinkLog{Config: &commonpb.SinkConfig{Type: &commonpb.SinkConfig_Http{Http: &commonpb.HttpSinkConfig{Secret: secret}}}}}}}},
		{name: "mirror source", marker: "xxxxx", log: &commonpb.Log{Sequence: 2, Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_CreateLedger{CreateLedger: &commonpb.CreatedLedgerLog{MirrorSource: &commonpb.MirrorSourceConfig{Type: &commonpb.MirrorSourceConfig_Postgres{Postgres: &commonpb.PostgresMirrorSourceConfig{Dsn: "postgres://user:" + secret + "@host/ledger"}}}}}}}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tc.log.ResponseSignature = &signaturepb.SignedLog{Payload: []byte(secret)}
			stream := &capturedLogStream{}
			require.NoError(t, sendSubscribedLog(t.Context(), stream, tc.log))
			require.NotNil(t, stream.log)
			require.Nil(t, stream.log.GetResponseSignature())
			encoded, err := proto.Marshal(stream.log)
			require.NoError(t, err)
			require.NotContains(t, string(encoded), secret)
			wire, err := (vtFallbackCodec{}).Marshal(stream.log)
			require.NoError(t, err)
			require.NotContains(t, string(wire), secret)
			require.Contains(t, string(encoded), tc.marker)
			require.Equal(t, secret, string(tc.log.GetResponseSignature().GetPayload()), "source log must remain unchanged")
		})
	}
}

func TestSubscribeLogsRetainsSignatureOnUnchangedLog(t *testing.T) {
	t.Parallel()
	log := &commonpb.Log{Sequence: 3, ResponseSignature: &signaturepb.SignedLog{Payload: []byte("signed log")}}
	stream := &capturedLogStream{}
	require.NoError(t, sendSubscribedLog(t.Context(), stream, log))
	require.NotSame(t, log, stream.log)
	require.Equal(t, log.GetResponseSignature(), stream.log.GetResponseSignature())
}

func TestSubscribeLogsRejectsOverflowingCursor(t *testing.T) {
	t.Parallel()
	impl := &BucketServiceServerImpl{}
	err := impl.SubscribeLogs(&servicepb.SubscribeLogsRequest{AfterSequence: math.MaxUint64}, nil)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}
