package store

import (
	"fmt"
	"time"

	"github.com/spf13/cobra"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/formancehq/ledger/v3/cmd/ledgerctl/cmdutil"
	"github.com/formancehq/ledger/v3/internal/proto/clusterpb"
)

// NewBackupCommand creates the store backup command.
func NewBackupCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:               "backup",
		Aliases:           []string{"bk"},
		Short:             "Perform a backup",
		Long:              "Perform a backup of the Pebble store to a filesystem path, S3 bucket, or Azure Blob Storage container",
		RunE:              runBackup,
		Args:              cobra.ExactArgs(0),
		ValidArgsFunction: cobra.NoFileCompletions,
	}

	cmd.Flags().String("path", "", "Reserved for future use")
	cmd.Flags().String("bucket-id", "", "Namespace prefix for backup files (default: cluster-id)")
	cmdutil.AddBackupStorageFlags(cmd)
	cmd.Flags().Duration("timeout", 10*cmdutil.DefaultTimeout, "Request timeout")
	cmd.Flags().Bool("sync", false, "Wait for the backup by polling its status")
	cmdutil.AddOutputFlags(cmd)

	return cmd
}

func runBackup(cmd *cobra.Command, _ []string) error {
	basePath, _ := cmd.Flags().GetString("path")
	bucketID, _ := cmd.Flags().GetString("bucket-id")

	storage, err := cmdutil.BackupStorageFromFlags(cmd)
	if err != nil {
		return err
	}

	client, conn, err := cmdutil.GetClusterClient(cmd)
	if err != nil {
		return err
	}

	defer func() { _ = conn.Close() }()

	ctx, cancel := cmdutil.GetContext(cmd)
	defer cancel()

	structuredOutput := cmdutil.IsStructuredOutput(cmd)
	wait, _ := cmd.Flags().GetBool("sync")

	var spinner *cmdutil.Spinner
	if !structuredOutput {
		spinner = cmdutil.StartSpinner("Starting backup...")
	}

	started, err := client.StartBackup(ctx, &clusterpb.BackupRequest{
		Storage:  storage,
		BasePath: basePath,
		BucketId: bucketID,
	})
	if err != nil {
		if spinner != nil {
			_ = spinner.Stop()
		}

		return cmdutil.FormatGRPCError("backup failed", err)
	}
	backupID := started.GetStartedAtAppliedIndex()
	if !wait {
		if spinner != nil {
			spinner.Success(fmt.Sprintf("Backup %d started; inspect with ledgerctl backup status %d", backupID, backupID))
		}
		if handled, err := cmdutil.EncodeStructured(cmd, struct {
			JobID    uint64 `json:"jobId"`
			BackupID uint64 `json:"backupId"`
		}{JobID: started.GetJobId(), BackupID: backupID}); handled || err != nil {
			return err
		}

		return nil
	}
	if spinner != nil {
		spinner.Success(fmt.Sprintf("Backup %d started; waiting for completion", backupID))
	}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var result *clusterpb.BackupHistoryEntry
	for {
		observed, err := client.GetBackupStatus(ctx, &clusterpb.GetBackupStatusRequest{StartedAtAppliedIndex: backupID})
		if err != nil {
			if status.Code(err) != codes.Unavailable {
				return cmdutil.FormatGRPCError("reading backup status failed", err)
			}
			// A leader transfer can briefly make the status endpoint unavailable.
			// The committed backup remains discoverable under the same ID.
			select {
			case <-ctx.Done():
				return fmt.Errorf("backup %d is still running: %w (inspect with ledgerctl backup status %d)", backupID, ctx.Err(), backupID)
			case <-ticker.C:
			}

			continue
		}
		result = observed.GetEntry()
		switch result.GetStatus() {
		case "complete":
			goto complete
		case "failed":
			return fmt.Errorf("backup %d failed: %s", backupID, result.GetFailureMessage())
		case "running", "publishing":
		case "":
			return fmt.Errorf("backup %d returned an empty status", backupID)
		default:
			return fmt.Errorf("backup %d returned unknown status %q", backupID, result.GetStatus())
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("backup %d is still running: %w (inspect with ledgerctl backup status %d)", backupID, ctx.Err(), backupID)
		case <-ticker.C:
		}
	}

complete:

	if spinner != nil {
		spinner.Success(fmt.Sprintf("Backup %d completed: %d uploaded, %d total (log_seq=%d, audit_seq=%d, applied_idx=%d) (%dms)",
			backupID, result.GetFilesUploaded(), result.GetTotalFiles(),
			result.GetLastLogSequence(), result.GetLastAuditSequence(), result.GetLastAppliedIndex(),
			result.GetDurationMs()))
	}

	if handled, err := cmdutil.EncodeStructured(cmd, struct {
		FilesUploaded     uint32 `json:"filesUploaded"`
		FilesDeleted      uint32 `json:"filesDeleted"`
		OrphansDeleted    uint32 `json:"orphansDeleted"`
		TotalFiles        uint32 `json:"totalFiles"`
		DurationMs        int64  `json:"durationMs"`
		LastLogSequence   uint64 `json:"lastLogSequence"`
		LastAuditSequence uint64 `json:"lastAuditSequence"`
		LastAppliedIndex  uint64 `json:"lastAppliedIndex"`
	}{
		FilesUploaded:     uint32(result.GetFilesUploaded()), // #nosec G115 -- The legacy CLI result field is uint32.
		FilesDeleted:      0,
		OrphansDeleted:    0,
		TotalFiles:        uint32(result.GetTotalFiles()), // #nosec G115 -- The legacy CLI result field is uint32.
		DurationMs:        result.GetDurationMs(),
		LastLogSequence:   result.GetLastLogSequence(),
		LastAuditSequence: result.GetLastAuditSequence(),
		LastAppliedIndex:  result.GetLastAppliedIndex(),
	}); handled || err != nil {
		return err
	}

	return nil
}
