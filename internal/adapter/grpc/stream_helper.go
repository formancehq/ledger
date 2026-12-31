package grpc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	ggrpc "google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"github.com/formancehq/ledger/v3/internal/query"
)

// NextCursorTrailerKey and PreviousCursorTrailerKey are the gRPC trailer
// keys under which paged list handlers publish the page tokens
// (pkg/pagecursor) of the following and preceding pages. Clients pass one
// back as the next request's ListOptions.cursor.
const (
	NextCursorTrailerKey     = "x-next-cursor"
	PreviousCursorTrailerKey = "x-previous-cursor"
)

// sendPageToStream streams page's rows, closes it, and publishes the
// adjacent pages' tokens as trailers.
//
// # Phase attribution (EN-1859)
//
// The loop below is where a streaming read spends everything the QueryProfile
// execution counters cannot see: row serialisation, the transport write, and
// any time blocked on a slow consumer. It therefore splits its own wall time
// between two profile phases with opposite meanings:
//
//   - page.Next() is row PRODUCTION and is charged to the execution phase. It
//     is near-free for an eagerly materialised local cursor, but on a follower
//     that routed the read to the leader each Next() is an upstream stream
//     receive, which is genuine server-side query cost.
//   - stream.Send() is DELIVERY. It contains flow-control back-pressure, so it
//     is deliberately kept out of ServerDuration — a total that grew because the
//     client stopped reading would mislead rather than inform.
//
// The split is performed whenever a profile is present, never gated on whether
// the caller asked to SEE the profile. An earlier revision gated it and charged
// the whole loop to delivery otherwise, which made ServerDuration blind in the
// only configuration that consumes it: nothing sends x-query-profile in normal
// operation, so the slow-query log was reading a total from which the entire
// send loop had been subtracted — a forwarded read taking seconds inside
// Next() reported sub-millisecond. Two time.Now() per row (tens of
// microseconds across a 1000-row page, the server-side maximum) is not worth one
// measurement regime per caller behaviour.
func sendPageToStream[Res any](
	ctx context.Context,
	page query.Page[*Res],
	stream ggrpc.ServerStreamingServer[Res],
	itemName string,
) error {
	defer func() {
		_ = page.Close()
	}()

	span := trace.SpanFromContext(ctx)

	// Most streaming list handlers are unprofiled and share this helper, so the
	// per-row clock reads are skipped entirely when there is no profile to feed.
	profile := query.ProfileFromContext(ctx)
	timed := profile != nil

	var count int64

	defer func() {
		span.SetAttributes(attribute.Int64("stream.items_sent", count))
	}()

	for {
		produceStart := nowIf(timed)
		item, err := page.Next()

		if timed {
			profile.AddProduction(time.Since(produceStart))
		}

		if errors.Is(err, io.EOF) {
			break
		}

		if err != nil {
			return fmt.Errorf("reading %s: %w", itemName, err)
		}

		deliverStart := nowIf(timed)
		sendErr := stream.Send(item)

		if timed {
			profile.AddDelivery(time.Since(deliverStart))
		}

		if sendErr != nil {
			return fmt.Errorf("sending %s: %w", itemName, sendErr)
		}

		profile.MarkFirstRow()
		count++
	}

	next, previous := page.Links()

	var md metadata.MD
	if next != "" {
		md = metadata.Join(md, metadata.Pairs(NextCursorTrailerKey, next))
	}

	if previous != "" {
		md = metadata.Join(md, metadata.Pairs(PreviousCursorTrailerKey, previous))
	}

	if md != nil {
		stream.SetTrailer(md)
	}

	return nil
}

// nowIf returns the current instant only when the caller intends to use it,
// keeping the per-row clock reads out of a stream that has no profile to feed.
func nowIf(enabled bool) time.Time {
	if !enabled {
		return time.Time{}
	}

	return time.Now()
}
