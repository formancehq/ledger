package internal

import (
	"context"
	"errors"
	"fmt"
	"io"

	"google.golang.org/grpc"
)

// ReadPages streams every page of a paginated list RPC. open starts the page
// at cursor ("" for the first). EOF completes a page; only the absence of an
// x-next-cursor trailer completes the collection. Transport errors and
// repeated cursors invalidate the whole sweep.
func ReadPages[T any](ctx context.Context, open func(context.Context, string) (grpc.ServerStreamingClient[T], error), consume func(*T) error) error {
	seen := map[string]bool{"": true}
	cursor := ""
	for {
		pageCtx, cancel := context.WithCancel(ctx)
		stream, err := open(pageCtx, cursor)
		if err != nil {
			cancel()

			return err
		}
		for {
			item, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				cancel()

				return err
			}
			if err := consume(item); err != nil {
				cancel()

				return err
			}
		}
		values := stream.Trailer().Get("x-next-cursor")
		cancel()
		if len(values) == 0 {
			return nil
		}
		if len(values) != 1 || values[0] == "" || seen[values[0]] {
			return fmt.Errorf("invalid or repeated pagination cursor: %q", values)
		}
		cursor = values[0]
		seen[cursor] = true
	}
}
