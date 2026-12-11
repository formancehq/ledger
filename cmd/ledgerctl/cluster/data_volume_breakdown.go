package cluster

import (
	"fmt"

	"github.com/pterm/pterm"
	"github.com/spf13/cobra"

	"github.com/formancehq/ledger/v3/cmd/ledgerctl/cmdutil"
	"github.com/formancehq/ledger/v3/internal/proto/clusterpb"
)

// NewDataVolumeBreakdownCommand creates the node-local data-volume report.
func NewDataVolumeBreakdownCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use: "data-volume-breakdown", Short: "Show allocated data-volume bytes by component",
		Long: "Scan the connected member's data directory and attribute allocated blocks by component",
		Args: cobra.ExactArgs(0), ValidArgsFunction: cobra.NoFileCompletions,
		RunE: runDataVolumeBreakdown,
	}
	cmdutil.AddOutputFlags(cmd)
	cmd.Flags().Duration("timeout", cmdutil.DefaultTimeout, "Request timeout")

	return cmd
}

func runDataVolumeBreakdown(cmd *cobra.Command, _ []string) error {
	client, conn, err := cmdutil.GetClusterClient(cmd)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }() // Best-effort connection cleanup.
	ctx, cancel := cmdutil.GetContext(cmd)
	defer cancel()
	result, err := client.GetDataVolumeBreakdown(ctx, &clusterpb.GetDataVolumeBreakdownRequest{})
	if err != nil {
		return cmdutil.FormatGRPCError("failed to get data-volume breakdown", err)
	}
	if handled, err := cmdutil.EncodeStructured(cmd, result); handled || err != nil {
		return err
	}
	displayDataVolumeBreakdown(result)

	return nil
}

func displayDataVolumeBreakdown(result *clusterpb.DataVolumeBreakdown) {
	pterm.DefaultSection.Println(fmt.Sprintf("Data volume on member %d (%s)", result.GetNodeId(), result.GetDataDir()))
	rows := [][]string{{"COMPONENT", "ALLOCATED"}}
	for _, category := range result.GetCategories() {
		rows = append(rows, []string{category.GetName(), cmdutil.FormatBytes(category.GetAllocatedBytes())})
	}
	_ = pterm.DefaultTable.WithHasHeader(true).WithData(rows).Render() // Display-only rendering.
	pterm.Println("Scanned allocated:", cmdutil.FormatBytes(result.GetScannedAllocatedBytes()))
	pterm.Println("Filesystem used:", cmdutil.FormatBytes(result.GetDataVolume().GetUsedBytes()))
	pterm.Println("Shared hard-link entries:", result.GetSharedInodes())
	if result.GetReadIndexOutsideDataDir() {
		pterm.Println("Read index is configured outside this data directory.")
	}
	if !result.GetComplete() || !result.GetDataVolume().GetValid() {
		pterm.Warning.Println("Incomplete measurement; totals must not be treated as exact")
		for _, diagnostic := range result.GetErrors() {
			pterm.Println(diagnostic)
		}
	}
	pterm.Println("Directory scan and filesystem usage can differ due to metadata, open deleted files, snapshots, and shared extents.")
}
