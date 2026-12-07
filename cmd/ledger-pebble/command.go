package main

import (
	"github.com/cockroachdb/pebble/v2/tool"
	"github.com/spf13/cobra"

	"github.com/formancehq/ledger/v3/internal/storage/readstore"
	"github.com/formancehq/ledger/v3/internal/storage/usagestore"
)

// newRootCommand exposes Pebble's offline inspection commands with Ledger's comparers.
func newRootCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "ledger-pebble",
		Short: "Inspect Pebble files and databases offline",
	}
	cmd.AddCommand(tool.New(tool.Comparers(
		readstore.ReadStoreComparer,
		usagestore.UsageStoreComparer,
	)).Commands...)

	return cmd
}
