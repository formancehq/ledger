package grpc

import (
	"context"
	"io"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/formancehq/ledger/v3/internal/adapter/grpcerr"
	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/query"
)

// GRPCStreamCursor implements cursor.Cursor[To] by reading from a gRPC server stream.
type GRPCStreamCursor[Res, To any] struct {
	ctx    context.Context
	client grpc.ServerStreamingClient[Res]
	mapper func(*Res) (To, error)
}

func (c GRPCStreamCursor[Res, To]) Next() (To, error) {
	next, err := c.client.Recv()
	if err != nil {
		err = normalizeStreamEnd(c.ctx, err)

		var zero To

		return zero, err
	}

	return c.mapper(next)
}

// normalizeStreamEnd maps a raw Canceled Recv error to io.EOF ONLY when the
// cancellation is the consumer's own — the caller-supplied context is done
// because the consumer stopped reading and tore the stream down, so the
// results gathered so far form a complete answer for it. A Canceled status
// while that context is still live is a failed transfer (connection churn,
// remote teardown): surfacing it as EOF would fabricate a clean-looking
// empty or truncated page that the caller then serves with OK status.
//
// That not-ours cancellation is re-coded as Unavailable: the failure is a
// peer-transport transient exactly like ErrNodeNotReachable, and Canceled
// means "the caller gave up" to every classifier downstream — SDK retry
// predicates treat it as the client's own shutdown and give up, and the
// HTTP boundary degrades it to a plain 500. Unavailable is what routes it
// into the retry path (gRPC clients retry it; HTTP serves 503 with
// Retry-After).
//
// A decoded Ledger failure retains its original status, including Canceled
// carried by an unknown reason. Neither caller teardown nor the raw transport
// retry policy may discard that failure's message and details.
//
// The ours/not-ours verdict MUST come from the caller-supplied context,
// never from ClientStream.Context(): gRPC derives the stream context with
// WithCancel and cancels it in finish() on EVERY stream termination, so by
// the time Recv returns a terminal error that context is always done and
// gates nothing.
func normalizeStreamEnd(ctx context.Context, err error) error {
	if status.Code(err) != codes.Canceled {
		return err
	}
	if grpcerr.OriginalStatus(err) != nil {
		return err
	}

	if ctx.Err() != nil {
		return io.EOF
	}

	return status.Errorf(codes.Unavailable, "forwarded stream failed mid-transfer: %s", status.Convert(err).Message())
}

func (c GRPCStreamCursor[Res, To]) Close() error {
	return c.client.CloseSend()
}

var _ cursor.Cursor[any] = (*GRPCStreamCursor[any, any])(nil)

// NewGRPCStreamCursor creates a cursor that reads from a gRPC server stream and maps each element.
func NewGRPCStreamCursor[Res, To any](ctx context.Context, client grpc.ServerStreamingClient[Res], mapper func(*Res) (To, error)) cursor.Cursor[To] {
	return GRPCStreamCursor[Res, To]{ctx: ctx, client: client, mapper: mapper}
}

// NewGRPCIdentityCursor creates a GRPCStreamCursor with an identity mapper.
func NewGRPCIdentityCursor[T any](ctx context.Context, client grpc.ServerStreamingClient[T]) cursor.Cursor[*T] {
	return NewGRPCStreamCursor(ctx, client, func(res *T) (*T, error) {
		return res, nil
	})
}

// forwardedPage relays a page the leader served: its rows as they are
// received, then the adjacent-page tokens from its trailers. The leader
// already resolved the request's cursor, page size and order, so nothing is
// re-paged here.
type forwardedPage[Res any] struct {
	ctx    context.Context
	client grpc.ServerStreamingClient[Res]
}

func (p *forwardedPage[Res]) Next() (*Res, error) {
	item, err := p.client.Recv()
	if err != nil {
		return nil, normalizeStreamEnd(p.ctx, err)
	}

	return item, nil
}

func (p *forwardedPage[Res]) Links() (next, previous string) {
	trailer := p.client.Trailer()

	return firstValue(trailer.Get(NextCursorTrailerKey)), firstValue(trailer.Get(PreviousCursorTrailerKey))
}

func (p *forwardedPage[Res]) Close() error {
	return p.client.CloseSend()
}

func firstValue(values []string) string {
	if len(values) == 0 {
		return ""
	}

	return values[0]
}

// newForwardedPage wraps the stream of a list RPC forwarded verbatim to the
// leader.
func newForwardedPage[T any](ctx context.Context, client grpc.ServerStreamingClient[T]) query.Page[*T] {
	return &forwardedPage[T]{ctx: ctx, client: client}
}

// ListOptionsSupport captures, per resource, which ListOptions sub-fields the
// handler honors. Each bool is true when the option is implemented; non-zero
// values on unsupported fields are rejected with InvalidArgument so clients
// don't get successful responses that silently contradict their request.
type ListOptionsSupport struct {
	Filter       bool
	Reverse      bool
	CheckpointID bool
}

// ValidateListOptions returns an InvalidArgument status when opts carries a
// non-default value on a field the handler does not yet implement. The opaque
// cursor + page_size are always considered supported (they're
// honored by every list handler).
func ValidateListOptions(opts *commonpb.ListOptions, support ListOptionsSupport) error {
	if opts == nil {
		return nil
	}

	if !support.Filter && opts.GetFilter() != nil {
		return status.Error(codes.InvalidArgument, "options.filter is not supported on this endpoint")
	}

	if !support.Reverse && opts.GetReverse() {
		return status.Error(codes.InvalidArgument, "options.reverse is not supported on this endpoint")
	}

	if !support.CheckpointID && opts.GetRead().GetCheckpointId() != 0 {
		return status.Error(codes.InvalidArgument, "options.read.checkpoint_id is not supported on this endpoint")
	}

	return nil
}
