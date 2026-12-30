package accounts

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/pterm/pterm"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"github.com/formancehq/ledger/v3/cmd/ledgerctl/cmdutil"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

type accountPagerClient struct {
	servicepb.BucketServiceClient

	calls int
}

func (c *accountPagerClient) ListAccounts(context.Context, *servicepb.ListAccountsRequest, ...grpc.CallOption) (servicepb.BucketService_ListAccountsClient, error) {
	c.calls++

	return &accountPagerStream{}, nil
}

type accountPagerStream struct {
	grpc.ServerStreamingClient[commonpb.Account]

	read bool
}

func (s *accountPagerStream) Recv() (*commonpb.Account, error) {
	if s.read {
		return nil, io.EOF
	}
	s.read = true

	return &commonpb.Account{Address: "users:alice"}, nil
}

func (*accountPagerStream) Trailer() metadata.MD {
	return metadata.Pairs(cmdutil.NextCursorTrailerKey, "next-page")
}

func TestPagerStopsAfterFirstPageAtEOF(t *testing.T) {
	stdin, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	_ = writer.Close()
	t.Cleanup(func() { _ = stdin.Close() })
	oldStdin := os.Stdin
	os.Stdin = stdin
	t.Cleanup(func() { os.Stdin = oldStdin })

	var output bytes.Buffer
	pterm.SetDefaultOutput(&output)
	t.Cleanup(func() { pterm.SetDefaultOutput(os.Stdout) })
	infoWriter := pterm.Info.Writer
	pterm.Info.Writer = &output
	t.Cleanup(func() { pterm.Info.Writer = infoWriter })

	client := &accountPagerClient{}
	cmd := NewListCommand()
	cmd.SetContext(context.Background())
	cmd.Flags().String("auth-token", "test", "")
	err = fetchAccountsWithPager(cmd, client, "ledger", cmdutil.PaginationFlags{}, nil, cmdutil.ConsistencyFlags{}, false, nil)
	if err != nil {
		t.Fatalf("pager should stop successfully: %v", err)
	}
	if client.calls != 1 {
		t.Fatalf("expected one page request, got %d", client.calls)
	}
	for _, want := range []string{"Accounts (Page 1)", "users:alice", "next-page"} {
		if !strings.Contains(output.String(), want) {
			t.Errorf("missing %q in output: %q", want, output.String())
		}
	}
}

// Sequential because structured output writes directly to os.Stdout.
func TestPagerStructuredOutput(t *testing.T) {
	output, err := os.CreateTemp(t.TempDir(), "stdout")
	require.NoError(t, err)
	original := os.Stdout
	os.Stdout = output
	t.Cleanup(func() { os.Stdout = original; require.NoError(t, output.Close()) })
	var stderr bytes.Buffer
	cmd := NewListCommand()
	cmd.SetContext(context.Background())
	cmd.SetErr(&stderr)
	cmd.Flags().String("auth-token", "test", "")
	require.NoError(t, cmd.Flags().Set("json", "true"))
	client := &accountPagerClient{}
	require.NoError(t, fetchAccountsWithPager(cmd, client, "ledger", cmdutil.PaginationFlags{}, nil, cmdutil.ConsistencyFlags{}, false, new(uint8)))
	require.Equal(t, 1, client.calls)
	payload, err := os.ReadFile(output.Name())
	require.NoError(t, err)
	var rows []struct {
		Address string `json:"address"`
	}
	require.NoError(t, json.Unmarshal(payload, &rows))
	require.Len(t, rows, 1)
	require.Equal(t, "users:alice", rows[0].Address)
	require.Equal(t, "next_cursor=next-page\n", stderr.String())
}
