package cmdutil

import (
	"context"
	"fmt"

	"github.com/pterm/pterm"
	"github.com/spf13/cobra"
	"google.golang.org/grpc"
)

// Pager supplies the resource-specific parts of an interactive stream page walk.
type Pager[T any] struct {
	// Title labels the human-readable page heading; structured output bypasses it.
	Title     string
	Singular  string
	Plural    string
	EmptyHint string
	// Fetch opens one page using the context and pagination supplied by RunPager.
	Fetch func(context.Context, PaginationFlags) (grpc.ServerStreamingClient[T], error)
	// Render displays a human-readable page; structured output bypasses it.
	Render func(items []*T, pageNum int) error
}

// RunPager collects and displays one page at a time. Structured output and
// non-terminal input stop after one page, retaining the server's cursor hints.
func RunPager[T any](cmd *cobra.Command, pgn PaginationFlags, showProfile bool, pager Pager[T]) error {
	page := pgn
	pageNum := 1

	for {
		ctx, cancel := GetContext(cmd)
		if showProfile {
			ctx = ProfileContext(ctx)
		}

		spinner := StartSpinner(fmt.Sprintf("Fetching page %d...", pageNum))
		stream, err := pager.Fetch(ctx, page)
		if err != nil {
			cancel()
			_ = spinner.Stop() // Best-effort terminal cleanup.

			return FormatGRPCError("failed to list "+pager.Plural, err)
		}

		items, err := CollectStream(stream)
		cancel()
		if err != nil {
			_ = spinner.Stop() // Best-effort terminal cleanup.

			return FormatGRPCError("failed to receive "+pager.Singular, err)
		}

		if len(items) == 0 {
			spinner.Info("No more " + pager.Plural + ".")
			if pageNum == 1 {
				pterm.Info.Println("No " + pager.Plural + " found.")
				pterm.Println(pterm.Gray(pager.EmptyHint))
			}
			if showProfile {
				RenderProfile(ExtractProfile(stream.Trailer()))
			}
			EmitCursorHints(cmd, CursorsFromTrailer(stream.Trailer()))

			return nil
		}

		_ = spinner.Stop() // Best-effort terminal cleanup.
		structuredOutput := IsStructuredOutput(cmd)
		if structuredOutput {
			if handled, err := EncodeStructured(cmd, items); handled && err != nil {
				return err
			}
		} else {
			pterm.Println()
			pterm.Printf("%s (Page %d)\n", pager.Title, pageNum)
			pterm.Println(pterm.Gray("─────────────────────────────────"))
			if err := pager.Render(items, pageNum); err != nil {
				return err
			}
		}

		if showProfile {
			RenderProfile(ExtractProfile(stream.Trailer()))
		}
		cursors := CursorsFromTrailer(stream.Trailer())
		if structuredOutput {
			EmitCursorHints(cmd, cursors)

			return nil
		}
		if cursors.Next == "" {
			pterm.Info.Println("End of " + pager.Plural + ".")
			EmitPreviousCursorHint(cmd, cursors.Previous)

			return nil
		}

		page.Cursor = cursors.Next
		EmitCursorHints(cmd, cursors)
		if !CanPrompt() {
			return nil
		}
		result, err := PromptConfirm(pterm.DefaultInteractiveConfirm.
			WithDefaultText("Load next page?").
			WithDefaultValue(true))
		if err != nil {
			return fmt.Errorf("failed to read input: %w", err)
		}
		if !result {
			return nil
		}
		pageNum++
	}
}
