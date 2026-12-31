package store

import (
	"github.com/spf13/cobra"
)

// NewCommand creates the store parent command.
func NewCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "store",
		Aliases: []string{"s"},
		Short:   "Store operations",
		Long:    "Commands for online and offline store operations",
	}

	cmd.AddCommand(NewPrimaryCommand())
	cmd.AddCommand(NewSecondaryCommand())
	cmd.AddCommand(NewCheckCommand())
	cmd.AddCommand(NewBootstrapCommand())
	cmd.AddCommand(NewRebuildReadIndexCommand())
	cmd.AddCommand(NewRebuildAuditIndexCommand())
	cmd.AddCommand(NewDumpCommand())
	cmd.AddCommand(NewBackupCommand())
	cmd.AddCommand(NewCacheStatsCommand())

	return cmd
}
