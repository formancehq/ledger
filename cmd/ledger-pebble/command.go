package main

import (
	"github.com/spf13/cobra"

	"github.com/formancehq/ledger/v3/cmd/ledgerctl/pebble"
)

// newRootCommand exposes Pebble's offline inspection commands.
func newRootCommand() *cobra.Command {
	cmd := pebble.NewCommand()
	cmd.Use = "ledger-pebble"

	return cmd
}
