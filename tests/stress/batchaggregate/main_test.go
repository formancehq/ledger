package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// profileWith returns a debug=1 goroutine profile in which handlers
// goroutines run a BatchAggregateVolumes handler. The handler group comes
// first, so it shares its block with the header line.
func profileWith(handlers int) string {
	profile := "goroutine profile: total 9\n"
	if handlers > 0 {
		profile += strconv.Itoa(handlers) + " @ 0x1 0x2\n" +
			"#\t0x1\tgithub.com/formancehq/ledger/v3/internal/adapter/grpc.(*BucketServiceServerImpl).BatchAggregateVolumes+0x1\n\n"
	}

	return profile + "7 @ 0x3\n#\t0x3\truntime.gopark+0x1\n"
}

func TestCountHandlers(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		profile string
		want    int
		wantErr string
	}{
		"handler group sharing the header block": {profile: profileWith(2), want: 2},
		"no handler":                             {profile: profileWith(0), want: 0},
		"handler group after another group": {
			profile: "goroutine profile: total 4\n3 @ 0x3\n#\t0x3\truntime.gopark+0x1\n\n" +
				"1 @ 0x1\n#\t0x1\tgrpc.(*BucketServiceServerImpl).BatchAggregateVolumes+0x1\n",
			want: 1,
		},
		"not a goroutine profile": {profile: "<html>proxy error</html>", wantErr: "unexpected header"},
		"handler group without a count": {
			profile: "goroutine profile: total 1\n\n@ 0x1\n#\t0x1\tBatchAggregateVolumes\n",
			wantErr: "without a count",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			got, err := countHandlers(tc.profile)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)

				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

// pprofStub serves /debug/pprof/goroutine through handle and counts reads.
func pprofStub(t *testing.T, handle func(w http.ResponseWriter, r *http.Request, read int64)) (*bench, *atomic.Int64) {
	t.Helper()

	var reads atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handle(w, r, reads.Add(1))
	}))
	t.Cleanup(srv.Close)

	return &bench{
		cfg:   config{httpAddr: srv.URL, drainLimit: 300 * time.Millisecond},
		pprof: &http.Client{Timeout: pprofTimeout},
	}, &reads
}

func TestWaitDrain_DrainedOnceAReadSeesNoHandler(t *testing.T) {
	t.Parallel()

	b, reads := pprofStub(t, func(w http.ResponseWriter, _ *http.Request, read int64) {
		handlers := 0
		if read < 3 {
			handlers = 1
		}
		_, _ = w.Write([]byte(profileWith(handlers)))
	})

	_, drained, err := b.waitDrain(context.Background())
	require.NoError(t, err)
	require.True(t, drained)
	require.Equal(t, int64(3), reads.Load(), "polls until a read shows zero handlers")
}

func TestWaitDrain_LimitExpiresWhileHandlersRun(t *testing.T) {
	t.Parallel()

	b, _ := pprofStub(t, func(w http.ResponseWriter, _ *http.Request, _ int64) {
		_, _ = w.Write([]byte(profileWith(1)))
	})

	elapsed, drained, err := b.waitDrain(context.Background())
	require.NoError(t, err)
	require.False(t, drained, "handlers still running at the limit are not a drain")
	require.GreaterOrEqual(t, elapsed, b.cfg.drainLimit)
}

// A read cut by the drain limit returns an error and no count; it must not
// pass for a read that saw zero handlers.
func TestWaitDrain_ReadCutByTheLimitIsNotADrain(t *testing.T) {
	t.Parallel()

	b, reads := pprofStub(t, func(_ http.ResponseWriter, r *http.Request, _ int64) {
		<-r.Context().Done()
	})

	_, drained, err := b.waitDrain(context.Background())
	require.NoError(t, err)
	require.False(t, drained)
	require.Equal(t, int64(1), reads.Load())
}

func TestWaitDrain_FailedReadBeforeTheLimitFailsTheRun(t *testing.T) {
	t.Parallel()

	b, _ := pprofStub(t, func(w http.ResponseWriter, _ *http.Request, _ int64) {
		http.Error(w, "boom", http.StatusInternalServerError)
	})

	_, drained, err := b.waitDrain(context.Background())
	require.ErrorContains(t, err, "500")
	require.False(t, drained)
}

func TestClosedLoopReportsServerDeadlineBeforePhaseEnds(t *testing.T) {
	t.Parallel()

	for _, code := range []codes.Code{codes.DeadlineExceeded, codes.Canceled, codes.Unavailable} {
		t.Run(code.String(), func(t *testing.T) {
			t.Parallel()

			b := &bench{}
			want := status.Error(code, "server ended the request early")
			result := b.closedLoop(t.Context(), 1, time.Minute, func(ctx context.Context) error {
				require.NoError(t, ctx.Err())

				return want
			})
			require.ErrorIs(t, result.err, want)
			require.Empty(t, result.lat)
		})
	}
}
