package indexes

import (
	"fmt"

	"github.com/pterm/pterm"
	"github.com/spf13/cobra"

	"github.com/formancehq/ledger/v3/cmd/ledgerctl/cmdutil"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

// NewCreateCommand creates the indexes create command.
func NewCreateCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "create [flags]",
		Aliases: []string{"c"},
		Short:   "Create a ledger or bucket index",
		Long: `Create an opt-in index on a ledger or on the bucket.

Use transaction:<field>, account:<field>, log:<field>, or audit:<field>.
A metadata index also needs a key. Audit indexes are bucket-scoped.

Examples:
  ledgerctl indexes create --ledger my-ledger --type transaction:timestamp
  ledgerctl indexes create --ledger my-ledger --type account:asset
  ledgerctl indexes create --ledger my-ledger --type transaction:metadata --key external:id
  ledgerctl indexes create --ledger my-ledger --type transaction:metadata:external:id
  ledgerctl indexes create --ledger my-ledger --type log:date
  ledgerctl indexes create --type audit:timestamp`,
		Args:              cobra.NoArgs,
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE:              runCreateIndex,
	}

	cmd.Flags().String(cmdutil.LedgerFlagName, "", "Ledger name (omit for bucket audit indexes)")
	cmd.Flags().String("type", "", "Index type (see examples for ledger and bucket indexes)")
	cmdutil.RegisterEnumCompletion(cmd, "type", mutationIndexTypeOptions()...)
	cmd.Flags().String("target", "", "Legacy target flag for --type metadata: account or transaction")
	cmdutil.RegisterEnumCompletion(cmd, "target", "account", "transaction")
	cmd.Flags().String("key", "", "Metadata key name (for metadata index)")
	cmd.Flags().String("idempotency-key", "", "Batch idempotency key, recorded in the audit and included in the signature")
	cmd.Flags().String("controller-id", "", "Controller identity stored on the created ledger index")
	cmd.Flags().Duration("timeout", cmdutil.DefaultTimeout, "Request timeout")

	return cmd
}

func runCreateIndex(cmd *cobra.Command, _ []string) error {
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
			WithDefaultText("Select index type"))
		if err != nil {
			return fmt.Errorf("failed to read input: %w", err)
		}

		indexType = result
	}

	id, indexDesc, err := resolveMutationIndex(cmd, indexType, ledgerName)
	if err != nil {
		return err
	}
	controllerID, _ := cmd.Flags().GetString("controller-id")
	req := &servicepb.CreateIndexRequest{Ledger: ledgerName, Id: id, ControllerId: controllerID}

	ctx, cancel := cmdutil.GetContext(cmd)
	defer cancel()

	scope := "bucket"
	if ledgerName != "" {
		scope = "ledger " + ledgerName
	}
	spinner := cmdutil.StartSpinner(fmt.Sprintf("Creating index %s on %s...", indexDesc, scope))

	requests := []*servicepb.Request{
		{
			Type: &servicepb.Request_CreateIndex{
				CreateIndex: req,
			},
		},
	}

	idempotencyKey, _ := cmd.Flags().GetString("idempotency-key")
	applyReq, err := cmdutil.BuildApplyRequestWithIdempotencyKey(cmd, idempotencyKey, requests...)
	if err != nil {
		spinner.Fail("Failed to sign request")

		return cmdutil.Displayed(err)
	}

	resp, err := client.Apply(ctx, applyReq)
	if err != nil {
		_ = spinner.Stop()

		return cmdutil.FormatGRPCError("failed to create index", err)
	}

	if err := cmdutil.VerifyResponseSignatures(cmd, resp.GetLogs()); err != nil {
		spinner.Fail("Response signature verification failed")

		return cmdutil.Displayed(fmt.Errorf("response signature verification failed: %w", err))
	}

	spinner.Success(fmt.Sprintf("Created index %s on %s", indexDesc, scope))

	return nil
}
