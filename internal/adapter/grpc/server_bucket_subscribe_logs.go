package grpc

import (
	"context"
	"errors"
	"io"
	"math"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/pkg/sensitive"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/query"
)

const (
	defaultMaxLogSubscriptions  = 8
	logSubscriptionPageSize     = 16
	logSubscriptionPageBytes    = 8 << 20
	logSubscriptionPollInterval = 250 * time.Millisecond
	logSubscriptionSendTimeout  = 10 * time.Second
)

type subscriptionSlotKey struct{}

func (impl *BucketServiceServerImpl) acquireLogSubscriptionSlot() (func(), error) {
	impl.subscribeMu.Lock()
	if impl.activeSubscriptions >= impl.maxLogSubscriptions {
		impl.subscribeMu.Unlock()

		return nil, status.Error(codes.ResourceExhausted, "too many log subscriptions")
	}
	impl.activeSubscriptions++
	impl.subscribeMu.Unlock()

	return func() {
		impl.subscribeMu.Lock()
		impl.activeSubscriptions--
		impl.subscribeMu.Unlock()
	}, nil
}

// SubscribeLogs streams committed global logs in strictly increasing sequence
// order. The caller owns the exclusive resume cursor: a send is not an ACK.
func (impl *BucketServiceServerImpl) SubscribeLogs(req *servicepb.SubscribeLogsRequest, stream servicepb.BucketService_SubscribeLogsServer) error {
	if req == nil {
		return status.Error(codes.InvalidArgument, "missing SubscribeLogs request")
	}
	if req.GetAfterSequence() == math.MaxUint64 {
		return status.Error(codes.InvalidArgument, "after_sequence cannot exceed the global sequence range")
	}
	if impl.forwarder.node == nil {
		return status.Error(codes.Unavailable, "log subscription node unavailable")
	}
	// Registration acquires the slot before the generated handler's initial
	// RecvMsg. Direct registrations still enforce the limit here.
	if stream.Context().Value(subscriptionSlotKey{}) == nil {
		release, err := impl.acquireLogSubscriptionSlot()
		if err != nil {
			return err
		}
		defer release()
	}

	ctx := stream.Context()
	sequence := req.GetAfterSequence()
	ticker := time.NewTicker(logSubscriptionPollInterval)
	defer ticker.Stop()
	horizon, err := impl.logSubscriptionHorizon(ctx)
	if err != nil {
		return err
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if sequence < horizon {
			logs, err := impl.readLogSubscriptionPage(ctx, sequence, horizon)
			if err != nil {
				return err
			}
			if len(logs) == 0 {
				return status.Error(codes.Unavailable, "committed log changed during subscription catch-up")
			}
			for _, log := range logs {
				if err := ctx.Err(); err != nil {
					return err
				}
				if log.GetSequence() <= sequence {
					return status.Error(codes.Internal, "global log reader returned an unordered log")
				}
				if err := sendSubscribedLog(ctx, stream, log); err != nil {
					return err
				}
				sequence = log.GetSequence()
			}

			continue
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			// Refresh the applied horizon after draining committed history.
		}
		horizon, err = impl.logSubscriptionHorizon(ctx)
		if err != nil {
			return err
		}
	}
}

// Default subscriptions establish a fresh applied-state horizon before each
// historical scan. Stale subscriptions use the receiving node's local store.
func (impl *BucketServiceServerImpl) prepareLogSubscriptionRead(ctx context.Context) error {
	if query.ConsistencyFromContext(ctx) == query.ConsistencyStale {
		return nil
	}
	if _, err := impl.forwarder.node.ReadIndexAndWait(ctx); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return status.FromContextError(ctxErr).Err()
		}

		return status.Errorf(codes.Unavailable, "log subscription read barrier: %v", err)
	}

	return nil
}

func (impl *BucketServiceServerImpl) logSubscriptionHorizon(ctx context.Context) (uint64, error) {
	if err := impl.prepareLogSubscriptionRead(ctx); err != nil {
		return 0, err
	}
	handle, err := impl.store.NewDirectReadHandle()
	if err != nil {
		return 0, status.Errorf(codes.Unavailable, "opening committed global log: %v", err)
	}
	defer func() { _ = handle.Close() }()
	horizon, err := query.ReadLastSequence(handle)
	if err != nil {
		return 0, status.Errorf(codes.Unavailable, "reading committed global log horizon: %v", err)
	}

	return horizon, nil
}

func (impl *BucketServiceServerImpl) readLogSubscriptionPage(ctx context.Context, after, horizon uint64) ([]*commonpb.Log, error) {
	handle, err := impl.store.NewDirectReadHandle()
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "opening committed global log: %v", err)
	}
	defer func() { _ = handle.Close() }()
	cur, err := query.ReadLogsSince(ctx, handle, after)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "reading committed global logs: %v", err)
	}
	defer func() { _ = cur.Close() }()
	logs := make([]*commonpb.Log, 0, logSubscriptionPageSize)
	pageBytes := 0
	for len(logs) < logSubscriptionPageSize {
		log, err := cur.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, status.Errorf(codes.Unavailable, "reading committed global log: %v", err)
		}
		if log.GetSequence() > horizon {
			break
		}
		size := log.SizeVT()
		if len(logs) > 0 && pageBytes+size > logSubscriptionPageBytes {
			break
		}
		logs = append(logs, log)
		pageBytes += size
		if pageBytes >= logSubscriptionPageBytes {
			break
		}
	}

	return logs, nil
}

func sendSubscribedLog(ctx context.Context, stream servicepb.BucketService_SubscribeLogsServer, log *commonpb.Log) error {
	// Project only the outgoing copy. A signature envelope carries the original
	// protobuf bytes, so it must not accompany a redacted or unknown-stripped log.
	public := sensitive.Redact(log)
	if !proto.Equal(public, log) {
		public.ResponseSignature = nil
	}
	done := make(chan error, 1)
	go func() { done <- stream.Send(public) }()
	timer := time.NewTimer(logSubscriptionSendTimeout)
	defer timer.Stop()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return status.Error(codes.DeadlineExceeded, "log subscriber is too slow")
	}
}
