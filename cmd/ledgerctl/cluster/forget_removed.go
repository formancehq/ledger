package cluster

import (
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"

	"github.com/pterm/pterm"
	"github.com/spf13/cobra"

	"github.com/formancehq/ledger/v3/cmd/ledgerctl/cmdutil"
	"github.com/formancehq/ledger/v3/internal/proto/clusterpb"
)

// NewForgetRemovedCommand creates the exceptional member recovery command.
func NewForgetRemovedCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:               "forget-removed <node-id> <instance-id-hex>",
		Short:             "Allow a previously removed member identity to rejoin",
		Long:              "Clear one removed-member identity after verifying that the member is stopped and its return is intentional. Requires cluster-wide capability activation.",
		Args:              cobra.ExactArgs(2),
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE:              runForgetRemoved,
	}
	cmd.Flags().Duration("timeout", cmdutil.DefaultTimeout, "Request timeout")

	return cmd
}

func runForgetRemoved(cmd *cobra.Command, args []string) error {
	nodeID, err := strconv.ParseUint(args[0], 10, 64)
	if err != nil || nodeID == 0 {
		return fmt.Errorf("invalid node ID %q: must be a non-zero decimal integer", args[0])
	}
	instanceID, err := hex.DecodeString(args[1])
	if err != nil || len(instanceID) != 16 {
		return errors.New("instance ID must be exactly 32 hexadecimal characters")
	}
	client, conn, err := cmdutil.GetClusterClient(cmd)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	ctx, cancel := cmdutil.GetContext(cmd)
	defer cancel()
	if _, err := client.ForgetRemoved(ctx, &clusterpb.ForgetRemovedRequest{NodeId: nodeID, InstanceId: instanceID}); err != nil {
		return cmdutil.FormatGRPCError("failed to forget removed member", err)
	}
	pterm.Success.Printfln("Removed identity %d/%x cleared", nodeID, instanceID)

	return nil
}
