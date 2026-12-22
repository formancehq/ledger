package indexes

import (
	"errors"
	"fmt"
	"io"
	"sort"

	"github.com/pterm/pterm"
	"github.com/spf13/cobra"

	"github.com/formancehq/ledger/v3/cmd/ledgerctl/cmdutil"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

// NewListCommand creates the indexes list command.
func NewListCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "list [flags]",
		Aliases: cmdutil.ListAliases,
		Short:   "List ledger or bucket indexes",
		Long: `List configured indexes and their build status.

Read the index registry and local build status. Text output shows index names.
JSON and YAML output contain the typed registry entries.

Examples:
  ledgerctl indexes list --ledger my-ledger
  ledgerctl indexes list --bucket`,
		Args:              cobra.NoArgs,
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE:              runListIndexes,
	}

	cmd.Flags().String(cmdutil.LedgerFlagName, "", "Name of the ledger")
	cmd.Flags().Bool("bucket", false, "List bucket-scoped indexes")
	cmd.MarkFlagsOneRequired(cmdutil.LedgerFlagName, "bucket")
	cmd.MarkFlagsMutuallyExclusive(cmdutil.LedgerFlagName, "bucket")
	cmd.Flags().String("controller-id", "", "Filter indexes by their stored controller identity")
	cmdutil.AddOutputFlags(cmd)
	cmd.Flags().Duration("timeout", cmdutil.DefaultTimeout, "Request timeout")

	return cmd
}

func runListIndexes(cmd *cobra.Command, _ []string) error {
	client, conn, err := cmdutil.GetClient(cmd)
	if err != nil {
		return err
	}

	defer func() { _ = conn.Close() }()

	ledgerName, _ := cmd.Flags().GetString(cmdutil.LedgerFlagName)
	bucket, _ := cmd.Flags().GetBool("bucket")
	scope := servicepb.ListIndexesRequest_SCOPE_LEDGER
	label := ledgerName
	if bucket {
		if cmd.Flags().Changed("controller-id") {
			return errors.New("controller-id is only available with --ledger")
		}
		scope = servicepb.ListIndexesRequest_SCOPE_BUCKET
		label = "bucket"
	}

	ctx, cancel := cmdutil.GetContext(cmd)
	defer cancel()

	spinner := cmdutil.StartSpinner(fmt.Sprintf("Fetching indexes for %s...", label))

	stream, err := client.ListIndexes(ctx, &servicepb.ListIndexesRequest{
		Scope:  scope,
		Ledger: ledgerName,
	})
	if err != nil {
		_ = spinner.Stop()

		return cmdutil.FormatGRPCError("failed to list indexes", err)
	}

	var entries []*commonpb.Index

	for {
		idx, recvErr := stream.Recv()
		if errors.Is(recvErr, io.EOF) {
			break
		}

		if recvErr != nil {
			_ = spinner.Stop()

			return cmdutil.FormatGRPCError("streaming ListIndexes", recvErr)
		}

		entries = append(entries, idx)
	}

	controllerID, _ := cmd.Flags().GetString("controller-id")
	if cmd.Flags().Changed("controller-id") && controllerID == "" {
		_ = spinner.Stop()

		return errors.New("controller-id must not be empty")
	}
	if controllerID != "" {
		entries = filterIndexesByOwner(entries, controllerID)
	}

	// Fetch build status from the serving replica. Structured output keeps
	// the registry entries consumed by the Operator.
	statusByID := make(map[string]*servicepb.IndexEntry)
	idxStatus, statusErr := client.GetIndexStatus(ctx, &servicepb.GetIndexStatusRequest{Ledger: ledgerName})
	if statusErr != nil {
		spinner.Fail(fmt.Sprintf("Failed to fetch index status: %v", statusErr))
	}
	for _, entry := range idxStatus.GetIndexes() {
		if entry.GetLedger() == ledgerName {
			statusByID[indexes.Canonical(entry.GetIndex().GetId())] = entry
		}
	}

	_ = spinner.Stop()

	if handled, err := cmdutil.EncodeStructured(cmd, entries); handled || err != nil {
		return err
	}

	pterm.Println()
	pterm.Printf("Indexes for %s\n", pterm.Cyan(label))
	pterm.Println(pterm.Gray("─────────────────────────────────"))

	table := pterm.TableData{
		{"INDEX", "STATUS"},
	}

	// Sort by the same names that appear in the table.
	sorted := append([]*commonpb.Index(nil), entries...)
	sort.Slice(sorted, func(i, j int) bool {
		return indexes.Name(sorted[i].GetId()) < indexes.Name(sorted[j].GetId())
	})

	for _, idx := range sorted {
		entry := statusByID[indexes.Canonical(idx.GetId())]
		var status string
		if idx.GetId().GetAudit() != commonpb.AuditField_AUDIT_FIELD_UNSPECIFIED {
			status = auditIndexStatus(idx, entry.GetAuditStatus())
		} else {
			status = indexStatusWithProgress(statusErr == nil, entry, idxStatus.GetLastLogSequence())
		}
		table = append(table, []string{indexes.Name(idx.GetId()), status})
	}

	if len(table) == 1 {
		pterm.Println("No indexes configured.")
		pterm.Println(pterm.Gray("Hint: Create an index using:"))
		if bucket {
			pterm.FgCyan.Println("  ledgerctl indexes create --type audit:timestamp")
		} else {
			pterm.FgCyan.Println("  ledgerctl indexes create --ledger " + ledgerName + " --type transaction:address")
		}

		return nil
	}

	_ = pterm.DefaultTable.WithHasHeader().WithData(table).Render()

	return nil
}

// filterIndexesByOwner selects only the current registry rows stamped with
// this controller identity. Kubernetes status is not ownership evidence.
func filterIndexesByOwner(entries []*commonpb.Index, controllerID string) []*commonpb.Index {
	owned := make([]*commonpb.Index, 0, len(entries))
	for _, entry := range entries {
		if entry.GetControllerId() == controllerID {
			owned = append(owned, entry)
		}
	}

	return owned
}

func auditIndexStatus(index *commonpb.Index, status *servicepb.AuditIndexStatus) string {
	switch {
	case status == nil:
		return pterm.Gray("UNKNOWN")
	case status.GetCreatedAt() == nil || status.GetCreatedAt().GetData() != index.GetCreatedAt().GetData():
		return pterm.Yellow("BUILDING")
	case status.GetAppliedIndex() != 0:
		return pterm.Green("READY")
	case status.GetSequence() != 0:
		return pterm.Yellow(fmt.Sprintf("BUILDING (audit sequence %d)", status.GetSequence()))
	default:
		return pterm.Yellow("BUILDING")
	}
}

// indexStatusWithProgress renders the local keyspace state of a business index.
func indexStatusWithProgress(statusOK bool, entry *servicepb.IndexEntry, lastLogSeq uint64) string {
	if !statusOK {
		return pterm.Gray("UNKNOWN")
	}

	currentVersion, pendingVersion := entry.GetCurrentVersion(), entry.GetPendingVersion()
	switch {
	case currentVersion == 0 && pendingVersion == 0:
		return pterm.Yellow("BUILDING")
	case currentVersion == 0:
		if lastLogSeq == 0 {
			return pterm.Yellow("BUILDING")
		}

		pct := entry.GetCursor() * 100 / lastLogSeq

		return pterm.Yellow(fmt.Sprintf("BUILDING (%d%%)", pct))
	case pendingVersion != 0:
		return pterm.Cyan(fmt.Sprintf("READY (v%d, rewriting → v%d)", currentVersion, pendingVersion))
	default:
		return pterm.Green(fmt.Sprintf("READY (v%d)", currentVersion))
	}
}
