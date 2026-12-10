package backup

import "github.com/spf13/cobra"

// NewCommand creates the backup history command group.
func NewCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "backup",
		Short: "Inspect backup history",
	}
	cmd.AddCommand(newListCommand())
	cmd.AddCommand(newStatusCommand())

	return cmd
}
