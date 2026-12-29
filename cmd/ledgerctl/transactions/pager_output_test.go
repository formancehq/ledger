package transactions

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"

	"github.com/formancehq/ledger/v3/cmd/ledgerctl/cmdutil"
)

// Sequential because structured output writes directly to os.Stdout.
// Exercise each resource's pager configuration and structured output.
func TestTransactionPagerStructuredPayloadKeepsCursorHintsOnStderr(t *testing.T) {
	for _, format := range []string{"json", "yaml"} {
		t.Run(format, func(t *testing.T) {
			output, err := os.Create(filepath.Join(t.TempDir(), "stdout"))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, output.Close()) })
			original := os.Stdout
			os.Stdout = output
			defer func() { os.Stdout = original }()

			var stderr bytes.Buffer
			cmd := NewListCommand()
			cmd.SetContext(context.Background())
			cmd.SetErr(&stderr)
			cmd.Flags().String("auth-token", "test", "")
			require.NoError(t, cmd.Flags().Set(format, "true"))
			client := &transactionPagerClient{}
			require.NoError(t, fetchTransactionsWithPager(cmd, client, "ledger", cmdutil.PaginationFlags{}, nil, cmdutil.ConsistencyFlags{}, false))
			require.Equal(t, 1, client.calls, "structured output must stop even when another page exists")

			payload, err := os.ReadFile(output.Name())
			require.NoError(t, err)
			if format == "json" {
				require.True(t, json.Valid(payload), "stdout must contain only the structured payload: %s", payload)
			}
			var rows []map[string]any
			require.NoError(t, yaml.Unmarshal(payload, &rows))
			require.Len(t, rows, 1)
			require.Equal(t, "42", fmt.Sprint(rows[0]["id"]))
			require.NotContains(t, string(payload), "next-page")
			require.NotContains(t, string(payload), "cursor=")
			require.Equal(t, "next_cursor=next-page\n", stderr.String(), "first-page output must not manufacture a previous cursor")
		})
	}
}
