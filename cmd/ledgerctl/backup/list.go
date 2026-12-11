package backup

import (
	"fmt"
	"strconv"

	"github.com/pterm/pterm"
	"github.com/spf13/cobra"

	"github.com/formancehq/ledger/v3/cmd/ledgerctl/cmdutil"
	"github.com/formancehq/ledger/v3/internal/proto/clusterpb"
)

func newListCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:               "list",
		Aliases:           cmdutil.ListAliases,
		Short:             "List retained backup jobs",
		Args:              cobra.ExactArgs(0),
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE:              runList,
	}
	cmdutil.AddOutputFlags(cmd)
	cmd.Flags().Duration("timeout", cmdutil.DefaultTimeout, "Request timeout")
	cmd.Flags().Uint32("limit", 0, "Maximum entries to return (0 = all retained)")

	return cmd
}

func runList(cmd *cobra.Command, _ []string) error {
	client, conn, err := cmdutil.GetClusterClient(cmd)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()

	ctx, cancel := cmdutil.GetContext(cmd)
	defer cancel()
	limit, err := cmd.Flags().GetUint32("limit")
	if err != nil {
		return err
	}
	resp, err := client.ListBackupHistory(ctx, &clusterpb.ListBackupHistoryRequest{Limit: limit})
	if err != nil {
		return cmdutil.FormatGRPCError("listing backups failed", err)
	}
	entries := resp.GetEntries()
	if entries == nil {
		entries = []*clusterpb.BackupHistoryEntry{}
	}
	if handled, err := cmdutil.EncodeStructured(cmd, entries); handled || err != nil {
		return err
	}
	if len(entries) == 0 {
		pterm.Info.Println("No backup history found.")

		return nil
	}

	table := pterm.TableData{{"JOB ID", "KIND", "STATUS", "BUCKET", "EXECUTOR", "SST REUSED/TOTAL", "UPLOADED BYTES"}}
	for _, entry := range entries {
		reused := "-"
		if entry.GetKind() == "full" {
			if entry.GetSstFilesUploaded() <= entry.GetSstFiles() {
				reused = fmt.Sprintf("%d/%d", entry.GetSstFiles()-entry.GetSstFilesUploaded(), entry.GetSstFiles())
			}
		}
		status := entry.GetStatus()
		if entry.GetFailureMessage() != "" {
			status += ": " + entry.GetFailureMessage()
		}
		table = append(table, []string{
			strconv.FormatUint(entry.GetJobId(), 10), entry.GetKind(), status,
			entry.GetBucketId(), strconv.FormatUint(entry.GetExecutorNodeId(), 10),
			reused, strconv.FormatInt(entry.GetBytesUploaded(), 10),
		})
	}
	if err := pterm.DefaultTable.WithHasHeader().WithData(table).Render(); err != nil {
		return fmt.Errorf("rendering backup history: %w", err)
	}

	return nil
}
