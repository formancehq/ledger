package backup

import (
	"fmt"
	"strconv"

	"github.com/spf13/cobra"

	"github.com/formancehq/ledger/v3/cmd/ledgerctl/cmdutil"
	"github.com/formancehq/ledger/v3/internal/proto/clusterpb"
)

func newStatusCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "status <backup-id>",
		Short: "Show the current state of a backup",
		Args:  cobra.ExactArgs(1),
		RunE:  runStatus,
	}
	cmdutil.AddOutputFlags(cmd)
	cmd.Flags().Duration("timeout", cmdutil.DefaultTimeout, "Request timeout")

	return cmd
}

func runStatus(cmd *cobra.Command, args []string) error {
	id, err := strconv.ParseUint(args[0], 10, 64)
	if err != nil || id == 0 {
		return fmt.Errorf("invalid backup ID %q: expected a positive Raft start index", args[0])
	}
	client, conn, err := cmdutil.GetClusterClient(cmd)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	ctx, cancel := cmdutil.GetContext(cmd)
	defer cancel()
	resp, err := client.GetBackupStatus(ctx, &clusterpb.GetBackupStatusRequest{StartedAtAppliedIndex: id})
	if err != nil {
		return cmdutil.FormatGRPCError("reading backup status failed", err)
	}
	entry := resp.GetEntry()
	if handled, err := cmdutil.EncodeStructured(cmd, entry); handled || err != nil {
		return err
	}
	if _, err := fmt.Fprintf(cmd.OutOrStdout(), "Backup %d: %s (executor %d, bucket %s)\n", id, entry.GetStatus(), entry.GetExecutorNodeId(), entry.GetBucketId()); err != nil {
		return err
	}
	if entry.GetFailureMessage() != "" {
		if _, err := fmt.Fprintf(cmd.OutOrStdout(), "Error: %s\n", entry.GetFailureMessage()); err != nil {
			return err
		}
	}
	if entry.GetStatus() == "complete" {
		if entry.GetSstFilesUploaded() > entry.GetSstFiles() {
			return fmt.Errorf("backup %d has invalid SST counters: uploaded exceeds total", id)
		}
		if _, err := fmt.Fprintf(cmd.OutOrStdout(), "SST reused: %d/%d; uploaded: %d bytes; duration: %dms\n", entry.GetSstFiles()-entry.GetSstFilesUploaded(), entry.GetSstFiles(), entry.GetBytesUploaded(), entry.GetDurationMs()); err != nil {
			return err
		}
	}

	return nil
}
