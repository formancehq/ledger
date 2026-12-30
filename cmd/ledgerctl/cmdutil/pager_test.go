package cmdutil

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"testing"

	"github.com/pterm/pterm"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

// Pager tests are sequential because stdout, stdin and pterm writers are global.
// This stateful stream is test-only; the generic gRPC stream has no generated mock.
type pagerTestStream struct {
	grpc.ClientStream

	ctx     context.Context
	rows    []*string
	recvErr error
	trailer metadata.MD
	t       *testing.T
}

func (s *pagerTestStream) Recv() (*string, error) {
	if len(s.rows) > 0 {
		row := s.rows[0]
		s.rows = s.rows[1:]

		return row, nil
	}
	if s.recvErr != nil {
		return nil, s.recvErr
	}

	return nil, io.EOF
}
func (s *pagerTestStream) Trailer() metadata.MD {
	require.ErrorIs(s.t, s.ctx.Err(), context.Canceled, "page context must be canceled before trailer inspection")

	return s.trailer
}
func pagerTestCommand(t *testing.T) (*cobra.Command, *bytes.Buffer, *os.File) {
	t.Helper()
	cmd := &cobra.Command{}
	cmd.SetContext(context.WithValue(t.Context(), contextKeyKeyring{}, emptyKeyring{}))
	AddOutputFlags(cmd)
	stderr := new(bytes.Buffer)
	cmd.SetErr(stderr)
	file, err := os.CreateTemp(t.TempDir(), "stdout")
	require.NoError(t, err)
	input, err := os.Open(os.DevNull)
	require.NoError(t, err)
	oldOut, oldIn := os.Stdout, os.Stdin
	os.Stdout, os.Stdin = file, input
	pagerTestWriters(t, file)
	t.Cleanup(func() {
		os.Stdout, os.Stdin = oldOut, oldIn
		pterm.SetDefaultOutput(oldOut)
		require.NoError(t, file.Close())
		require.NoError(t, input.Close())
	})

	return cmd, stderr, file
}
func pagerTestWriters(t *testing.T, writer io.Writer) {
	t.Helper()
	oldInfo, oldError, oldSpinner := pterm.Info.Writer, pterm.Error.Writer, pterm.DefaultSpinner.Writer
	oldHeader, oldTable, oldWarning := pterm.DefaultHeader.Writer, pterm.DefaultTable.Writer, pterm.Warning.Writer
	pterm.SetDefaultOutput(writer)
	pterm.Info.Writer, pterm.Error.Writer, pterm.DefaultSpinner.Writer = writer, writer, writer
	pterm.DefaultHeader.Writer, pterm.DefaultTable.Writer, pterm.Warning.Writer = writer, writer, writer
	t.Cleanup(func() {
		pterm.Info.Writer, pterm.Error.Writer, pterm.DefaultSpinner.Writer = oldInfo, oldError, oldSpinner
		pterm.DefaultHeader.Writer, pterm.DefaultTable.Writer, pterm.Warning.Writer = oldHeader, oldTable, oldWarning
	})
}
func pagerTestOutput(t *testing.T, file *os.File) string {
	t.Helper()
	_, err := file.Seek(0, io.SeekStart)
	require.NoError(t, err)
	data, err := io.ReadAll(file)
	require.NoError(t, err)

	return string(data)
}
func TestRunPagerHumanPage(t *testing.T) {
	for _, tc := range []struct {
		name   string
		empty  bool
		next   string
		want   []string
		absent []string
	}{
		{name: "first empty", empty: true, want: []string{"No widgets found.", "Create a widget."}, absent: []string{"End of widgets.", "Widgets (Page"}},
		{name: "final page", want: []string{"Widgets (Page 1)", "─────────────────────────────────", "End of widgets.", "back-token"}, absent: []string{"Load next page?"}},
		{name: "nonterminal next page", next: "next-token", want: []string{"Widgets (Page 1)", "back-token", "next-token"}, absent: []string{"Load next page?", "End of widgets."}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd, _, out := pagerTestCommand(t)
			calls, renders := 0, 0
			original := PaginationFlags{PageSize: 7, Cursor: "initial", Reverse: true}
			err := RunPager(cmd, original, false, Pager[string]{Singular: "widget", Plural: "widgets", Title: "Widgets", EmptyHint: "Create a widget.", Fetch: func(ctx context.Context, p PaginationFlags) (grpc.ServerStreamingClient[string], error) {
				calls++
				require.Equal(t, original, p)
				rows := []*string{new("first")}
				if tc.empty {
					rows = nil
				}

				return &pagerTestStream{t: t, ctx: ctx, rows: rows, trailer: metadata.Pairs("x-next-cursor", tc.next, "x-previous-cursor", "back-token")}, nil
			}, Render: func(rows []*string, page int) error {
				renders++
				require.Equal(t, 1, page)
				require.Equal(t, "first", *rows[0])

				return nil
			}})
			require.NoError(t, err)
			require.Equal(t, 1, calls)
			if tc.empty {
				require.Zero(t, renders)
			} else {
				require.Equal(t, 1, renders)
			}
			output := pagerTestOutput(t, out)
			for _, want := range tc.want {
				require.Contains(t, output, want)
			}
			for _, absent := range tc.absent {
				require.NotContains(t, output, absent)
			}
		})
	}
}
func TestRunPagerFailureCancellation(t *testing.T) {
	for _, stage := range []string{"fetch", "receive", "render"} {
		t.Run(stage, func(t *testing.T) {
			cmd, _, _ := pagerTestCommand(t)
			var pageContextError func() error
			sentinel := errors.New("pager sentinel")
			renders := 0
			err := RunPager(cmd, PaginationFlags{}, false, Pager[string]{Singular: "widget", Plural: "widgets", Title: "Widgets", Fetch: func(ctx context.Context, _ PaginationFlags) (grpc.ServerStreamingClient[string], error) {
				pageContextError = ctx.Err
				if stage == "fetch" {
					return nil, sentinel
				}
				stream := &pagerTestStream{t: t, ctx: ctx, rows: []*string{new("one")}}
				if stage == "receive" {
					stream.recvErr = sentinel
				}

				return stream, nil
			}, Render: func(_ []*string, _ int) error {
				renders++
				require.ErrorIs(t, pageContextError(), context.Canceled)

				return sentinel
			}})
			require.Error(t, err)
			require.ErrorIs(t, pageContextError(), context.Canceled)
			switch stage {
			case "fetch":
				require.ErrorContains(t, err, "failed to list widgets")
				require.Zero(t, renders)
			case "receive":
				require.ErrorContains(t, err, "failed to receive widget")
				require.Zero(t, renders)
			case "render":
				require.ErrorIs(t, err, sentinel)
				require.Equal(t, 1, renders)
			}
		})
	}
}
func TestRunPagerStructuredProfile(t *testing.T) {
	for _, format := range []string{"json", "yaml"} {
		t.Run(format, func(t *testing.T) {
			cmd, stderr, out := pagerTestCommand(t)
			require.NoError(t, cmd.Flags().Set(format, "true"))
			RoutePtermForStructuredOutput(cmd)
			// Route pterm to a bounded test buffer rather than the process stderr.
			pagerTestWriters(t, stderr)
			profile, err := proto.Marshal(&servicepb.QueryProfile{ItemsCollected: 17})
			require.NoError(t, err)
			calls := 0
			err = RunPager(cmd, PaginationFlags{}, true, Pager[string]{Singular: "widget", Plural: "widgets", Title: "Widgets", Fetch: func(ctx context.Context, _ PaginationFlags) (grpc.ServerStreamingClient[string], error) {
				calls++
				md, ok := metadata.FromOutgoingContext(ctx)
				require.True(t, ok)
				require.Equal(t, []string{"true"}, md.Get(MetadataKeyQueryProfile))

				return &pagerTestStream{t: t, ctx: ctx, rows: []*string{new("one")}, trailer: metadata.Pairs("x-next-cursor", "next", "x-previous-cursor", "previous", MetadataKeyQueryProfileResult, string(profile))}, nil
			}, Render: func(_ []*string, _ int) error {
				t.Fatal("structured output must not render a table")

				return nil
			}})
			require.NoError(t, err)
			require.Equal(t, 1, calls)
			output := pagerTestOutput(t, out)
			if format == "json" {
				require.JSONEq(t, `["one"]`, output)
			} else {
				require.Equal(t, "- one\n", output)
			}
			require.Contains(t, stderr.String(), "next_cursor=next")
			require.Contains(t, stderr.String(), "previous_cursor=previous")
			require.Contains(t, stderr.String(), "Query Profile")
			require.Contains(t, stderr.String(), "17")
		})
	}
}
