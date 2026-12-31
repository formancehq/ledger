package store

import (
	"errors"

	"github.com/spf13/cobra"

	"github.com/formancehq/ledger/v3/internal/application/restoreseed"
)

// NewRebuildReadIndexCommand creates the offline restore recovery command.
func NewRebuildReadIndexCommand() *cobra.Command {
	var dataDir, walDir string
	cmd := &cobra.Command{
		Use:   "rebuild-read-index",
		Short: "Replace a finalized restore's read index with an empty generation (offline)",
		Long: `Stop the server before running this command. Use it only after restore
finalization and before Raft bootstrap if installation of the read index failed.
It retains the restored primary and discards the staged read index. Restart
with a fresh writable read-index directory to rebuild from primary history.
This command does not remove any files on the separate index volume.`,
		Args:              cobra.NoArgs,
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if dataDir == "" || walDir == "" {
				return errors.New("--data-dir and --wal-dir must be non-empty")
			}

			return restoreseed.Rebuild(cmd.Context(), dataDir, walDir)
		},
	}
	cmd.Flags().StringVar(&dataDir, "data-dir", "", "Data directory containing the finalized RESTORED marker")
	cmd.Flags().StringVar(&walDir, "wal-dir", "", "Existing WAL directory used by the stopped server")
	_ = cmd.MarkFlagRequired("data-dir")
	_ = cmd.MarkFlagRequired("wal-dir")

	return cmd
}
