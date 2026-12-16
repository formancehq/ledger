package indexes

import (
	"errors"
	"fmt"

	"github.com/pterm/pterm"
	"github.com/spf13/cobra"

	"github.com/formancehq/ledger/v3/cmd/ledgerctl/cmdutil"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

// NewDropCommand creates the indexes drop command.
func NewDropCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "drop [flags]",
		Aliases: []string{"d"},
		Short:   "Drop a ledger or bucket index",
		Long: `Drop an opt-in index from a ledger or from the bucket. This stops the index
from being updated and frees the associated storage.

Index types:
  address              Account→transaction mapping (any role)
  source-address       Source account→transaction mapping
  destination-address  Destination account→transaction mapping
  metadata             Metadata field index (requires --target and --key)
  account-asset        Account asset-presence index (the 'has asset' account filter)
  audit:<field>        Bucket-wide audit filter index (omit --ledger)

Examples:
  ledgerctl indexes drop --ledger my-ledger --type address
  ledgerctl indexes drop --ledger my-ledger --type metadata --target account --key category
  ledgerctl indexes drop --ledger my-ledger --type account-asset
  ledgerctl indexes drop --type audit:timestamp`,
		Args:              cobra.NoArgs,
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE:              runDropIndex,
	}

	cmd.Flags().String(cmdutil.LedgerFlagName, "", "Ledger name (omit for bucket audit indexes)")
	cmd.Flags().String("type", "", "Index type (see examples for ledger and bucket indexes)")
	cmdutil.RegisterEnumCompletion(cmd, "type", mutationIndexTypeOptions()...)
	cmd.Flags().String("target", "", "Target type for metadata index: account, transaction, or ledger")
	cmdutil.RegisterEnumCompletion(cmd, "target", cmdutil.TargetTypeOptions()...)
	cmd.Flags().String("key", "", "Metadata key name (for metadata index)")
	cmd.Flags().Duration("timeout", cmdutil.DefaultTimeout, "Request timeout")

	return cmd
}

func runDropIndex(cmd *cobra.Command, _ []string) error {
	client, conn, err := cmdutil.GetClient(cmd)
	if err != nil {
		return err
	}

	defer func() { _ = conn.Close() }()

	ledgerName, _ := cmd.Flags().GetString(cmdutil.LedgerFlagName)

	indexType, _ := cmd.Flags().GetString("type")
	if indexType == "" {
		result, err := cmdutil.PromptSelect(pterm.DefaultInteractiveSelect.
			WithOptions(mutationIndexTypeOptions()).
			WithDefaultText("Select index type to drop"))
		if err != nil {
			return fmt.Errorf("failed to read input: %w", err)
		}

		indexType = result
	}

	if err := rejectMetadataOnlyFlags(cmd, indexType); err != nil {
		return err
	}

	req := &servicepb.DropIndexRequest{
		Ledger: ledgerName,
	}

	var indexDesc string

	if indexType == "metadata" {
		if ledgerName == "" {
			return errors.New("--ledger is required for metadata indexes")
		}
		target, key, err := resolveMetadataIndexFlags(cmd)
		if err != nil {
			return err
		}
		req.Id = metadataIndexID(target, key)
		indexDesc = fmt.Sprintf("metadata %s.%s", cmdutil.TargetTypeString(target), key)
	} else {
		req.Id, indexDesc, err = mutationBuiltinIndex(indexType, ledgerName)
		if err != nil {
			return err
		}
	}

	ctx, cancel := cmdutil.GetContext(cmd)
	defer cancel()

	scope := "bucket"
	if ledgerName != "" {
		scope = "ledger " + ledgerName
	}
	spinner := cmdutil.StartSpinner(fmt.Sprintf("Dropping index %s on %s...", indexDesc, scope))

	requests := []*servicepb.Request{
		{
			Type: &servicepb.Request_DropIndex{
				DropIndex: req,
			},
		},
	}

	applyReq, err := cmdutil.BuildApplyRequest(cmd, requests...)
	if err != nil {
		spinner.Fail("Failed to sign request")

		return cmdutil.Displayed(err)
	}

	resp, err := client.Apply(ctx, applyReq)
	if err != nil {
		_ = spinner.Stop()

		return cmdutil.FormatGRPCError("failed to drop index", err)
	}

	if err := cmdutil.VerifyResponseSignatures(cmd, resp.GetLogs()); err != nil {
		spinner.Fail("Response signature verification failed")

		return cmdutil.Displayed(fmt.Errorf("response signature verification failed: %w", err))
	}

	spinner.Success(fmt.Sprintf("Dropped index %s from %s", indexDesc, scope))

	return nil
}
