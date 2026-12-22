package ledgers

import (
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/pterm/pterm"
	"github.com/spf13/cobra"
	"golang.org/x/term"

	"github.com/formancehq/ledger/v3/cmd/ledgerctl/cmdutil"
	"github.com/formancehq/ledger/v3/cmd/ledgerctl/indexes"
	domainindexes "github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

// NewCreateCommand creates the ledgers create command.
func NewCreateCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "create [name]",
		Aliases: []string{"new", "add"},
		Short:   "Create a new ledger",
		Long: `Create a new ledger via gRPC.

To create a mirror ledger, use --mode=mirror with source configuration flags.

Examples:
  ledgerctl ledgers create my-ledger
  ledgerctl ledgers create my-ledger --schema account:age:int64 --index transaction:reference
  ledgerctl ledgers create  # Interactive mode`,
		Args:              cobra.MaximumNArgs(1),
		RunE:              runCreate,
		ValidArgsFunction: cobra.NoFileCompletions,
	}

	cmd.Flags().StringArray("schema", nil, "Metadata schema entries in target:key:type format (can be repeated, e.g. account:age:int64)")
	cmd.Flags().StringArray("index", nil, "Initial index name (e.g. transaction:reference or account:metadata:category) (repeatable; atomic with ledger creation)")
	cmd.Flags().String("idempotency-key", "", "Idempotency key for the entire ledger creation batch")
	cmd.Flags().String("index-controller-id", "", "Controller identity stored on initial indexes")
	cmdutil.AddOutputFlags(cmd)
	cmd.Flags().Duration("timeout", cmdutil.DefaultTimeout, "Request timeout")

	// Account type enforcement
	cmd.Flags().String("default-enforcement-mode", "", "Default enforcement mode for unmatched accounts: STRICT or AUDIT (default: STRICT)")
	cmdutil.RegisterEnumCompletion(cmd, "default-enforcement-mode", "STRICT", "AUDIT")

	// Mirror mode flags
	cmd.Flags().String("mode", "normal", "Ledger mode: normal or mirror")
	cmdutil.RegisterEnumCompletion(cmd, "mode", "normal", "mirror")
	cmd.Flags().String("mirror-source-type", "http", "Mirror source type: http or postgres")
	cmdutil.RegisterEnumCompletion(cmd, "mirror-source-type", "http", "postgres")
	cmd.Flags().String("mirror-ledger-name", "", "Source ledger name in the v2 system (defaults to ledger name)")
	cmd.Flags().String("mirror-base-url", "", "Base URL of the v2 API (for http source)")
	cmd.Flags().String("mirror-oauth2-client-id", "", "OAuth2 client ID for the v2 API (for http source)")
	cmd.Flags().String("mirror-oauth2-client-secret", "", "OAuth2 client secret for the v2 API (for http source)")
	cmd.Flags().String("mirror-oauth2-token-endpoint", "", "OAuth2 token endpoint URL (for http source)")
	cmd.Flags().StringArray("mirror-oauth2-scopes", nil, "OAuth2 scopes (for http source, can be repeated)")
	cmd.Flags().String("mirror-dsn", "", "PostgreSQL DSN (for postgres source)")
	cmd.Flags().String("mirror-aws-iam-region", "", "Enable AWS RDS IAM authentication using the given region (for postgres source); credentials are taken from the ambient AWS chain (IRSA, instance profile, env)")
	cmd.Flags().String("mirror-aws-iam-assume-role-arn", "", "Optional STS role ARN to assume before minting the RDS IAM token (cross-account / multi-tenant mirrors); requires --mirror-aws-iam-region")
	cmd.Flags().Uint32("mirror-batch-size", 0, "Max logs per batch (0 = default 100)")
	cmd.Flags().String("mirror-rewrite-file", "", "Path to a YAML/JSON list of MirrorRewriteRule objects applied to every mirror log entry during translation. Each rule sets exactly one scope (createdTransaction | revertedTransaction | savedMetadata | deletedMetadata | anyVariant), an optional CEL `match` predicate, and typed `actions` (rewriteAddress, setMetadata, drop, ...). See docs/technical/architecture/subsystems/events-mirror/cel-rewrite.md")
	cmd.Flags().StringArray("mirror-rewrite-rule", nil, "A single MirrorRewriteRule as a YAML/JSON object, e.g. {\"anyVariant\":{\"actions\":[{\"rewriteAddress\":{\"pattern\":\":worker:\\\\d+\",\"replacement\":\"\"}}]}} (repeatable; appended after any --mirror-rewrite-file rules)")
	cmd.Flags().String("mirror-asset-mapping-file", "", "Path to a YAML/JSON list of {sourceAsset, asset, color} objects translating v2 posting assets that v3 cannot represent (e.g. USDT_ETHEREUM/6) into a v3 asset and color. Applied after rewrite rules")
	cmd.Flags().StringArray("mirror-asset-mapping", nil, "A single asset mapping as SOURCE=ASSET[:COLOR], e.g. USDT_ETHEREUM/6=USDT/6:ETHEREUM (repeatable; appended after any --mirror-asset-mapping-file entries)")

	return cmd
}

func runCreate(cmd *cobra.Command, args []string) error {
	var name string
	if len(args) > 0 {
		name = args[0]
	}

	if name == "" {
		if !term.IsTerminal(int(os.Stdin.Fd())) {
			return errors.New("ledger name is required (pass it as the first argument)")
		}

		result, err := cmdutil.PromptText(pterm.DefaultInteractiveTextInput.
			WithDefaultText("Enter ledger name"))
		if err != nil {
			return fmt.Errorf("failed to read input: %w", err)
		}

		name = result
		if name == "" {
			pterm.Error.Println("Ledger name is required")

			return cmdutil.Displayed(errors.New("ledger name is required"))
		}
	}

	schemaEntries, _ := cmd.Flags().GetStringArray("schema")

	initialSchema, err := parseSchemaEntries(cmd, schemaEntries)
	if err != nil {
		return err
	}

	indexEntries, _ := cmd.Flags().GetStringArray("index")
	initialIndexes, err := parseInitialIndexes(indexEntries)
	if err != nil {
		return err
	}

	// Parse mirror mode
	mode, mirrorSource, err := parseMirrorFlags(cmd, name)
	if err != nil {
		return err
	}

	// Parse default enforcement mode
	var defaultEnforcementMode commonpb.ChartEnforcementMode
	if enforcementStr, _ := cmd.Flags().GetString("default-enforcement-mode"); enforcementStr != "" {
		defaultEnforcementMode, err = parseEnforcementModeProtoStrict(enforcementStr)
		if err != nil {
			return err
		}
	}

	client, conn, err := cmdutil.GetClient(cmd)
	if err != nil {
		return err
	}

	defer func() { _ = conn.Close() }()

	ctx, cancel := cmdutil.GetContext(cmd)
	defer cancel()

	modeStr := "normal"
	if mode == commonpb.LedgerMode_LEDGER_MODE_MIRROR {
		modeStr = "mirror"
	}

	spinner := cmdutil.StartSpinner(fmt.Sprintf("Creating %s ledger %s...", modeStr, name))

	requests := []*servicepb.Request{
		{
			Type: &servicepb.Request_CreateLedger{
				CreateLedger: &servicepb.CreateLedgerRequest{
					Name:                   name,
					InitialSchema:          initialSchema,
					Mode:                   mode,
					MirrorSource:           mirrorSource,
					DefaultEnforcementMode: defaultEnforcementMode,
				},
			},
		},
	}

	// Keep index declarations in the creation proposal so the mirror worker
	// cannot commit history before its initial query indexes exist (EN-2070).
	controllerID, _ := cmd.Flags().GetString("index-controller-id")
	for _, id := range initialIndexes {
		requests = append(requests, &servicepb.Request{Type: &servicepb.Request_CreateIndex{
			CreateIndex: &servicepb.CreateIndexRequest{Ledger: name, Id: id, ControllerId: controllerID},
		}})
	}

	applyReq, err := cmdutil.BuildApplyRequest(cmd, requests...)
	if err != nil {
		spinner.Fail("Failed to sign request")

		return cmdutil.Displayed(err)
	}

	resp, err := client.Apply(ctx, applyReq)
	if err != nil {
		_ = spinner.Stop()

		return cmdutil.FormatGRPCError("failed to create ledger", err)
	}

	if err := cmdutil.VerifyResponseSignatures(cmd, resp.GetLogs()); err != nil {
		spinner.Fail("Response signature verification failed")

		return cmdutil.Displayed(fmt.Errorf("response signature verification failed: %w", err))
	}

	if len(resp.GetLogs()) == 0 {
		spinner.Fail("No response received")

		return cmdutil.Displayed(errors.New("no response received"))
	}

	log := resp.GetLogs()[0]

	createLedgerLog := log.GetPayload().GetCreateLedger()
	if createLedgerLog == nil {
		spinner.Fail("Unexpected response type")

		return cmdutil.Displayed(errors.New("unexpected response type"))
	}

	ledger := createLedgerLog.ToLedgerInfo()

	spinner.Success("Created")

	if handled, err := cmdutil.EncodeStructured(cmd, ledger); handled || err != nil {
		return err
	}

	pterm.Println()

	pterm.Printf("Ledger: %s\n", pterm.Cyan(ledger.GetName()))
	pterm.Println(pterm.Gray("─────────────────────────────────"))

	pterm.Printf("Name:       %s\n", ledger.GetName())

	createdAt := "-"
	if ledger.GetCreatedAt() != nil {
		createdAt = ledger.GetCreatedAt().AsTime().Format(time.RFC3339)
	}

	pterm.Printf("Created At: %s\n", createdAt)
	pterm.Printf("Mode:       %s\n", ledgerModeString(ledger.GetMode()))

	if ledger.GetMirrorSource() != nil {
		renderMirrorSource(ledger.GetMirrorSource())
	}

	if ledger.GetMetadataSchema() != nil {
		renderLedgerSchema(ledger.GetMetadataSchema())
	}

	// Render any CreateIndex logs that followed the CreateLedger log in the
	// atomic batch (see EN-2070). Each outer Log wraps an ApplyLedgerLog; the
	// inner LedgerLog carries the CreateIndex payload.
	var indexLines []string
	for _, lg := range resp.GetLogs()[1:] {
		applyLog := lg.GetPayload().GetApply()
		if applyLog == nil {
			continue
		}
		createdIdx := applyLog.GetLog().GetData().GetCreateIndex()
		if createdIdx == nil {
			continue
		}
		typeName, target, key := describeIndex(createdIdx.GetId())
		if target != "-" && key != "-" {
			indexLines = append(indexLines, fmt.Sprintf("  %s (%s.%s)", typeName, target, key))
		} else {
			indexLines = append(indexLines, "  "+typeName)
		}
	}
	if len(indexLines) > 0 {
		pterm.Printf("Indexes:\n")
		for _, line := range indexLines {
			pterm.Println(line)
		}
	}

	return nil
}

func parseSchemaEntries(cmd *cobra.Command, entries []string) ([]*commonpb.SetMetadataFieldTypeCommand, error) {
	var schema []*commonpb.SetMetadataFieldTypeCommand

	for _, entry := range entries {
		target, key, mdType, err := cmdutil.ParseSchemaEntry(entry)
		if err != nil {
			return nil, err
		}

		schema = append(schema, &commonpb.SetMetadataFieldTypeCommand{
			TargetType: target,
			Key:        key,
			Type:       mdType,
		})
	}

	// If no schema entries from flags, offer wizard mode (only in interactive terminals)
	if len(schema) == 0 && !cmd.Flags().Changed("schema") && term.IsTerminal(int(os.Stdin.Fd())) {
		wizardSchema, err := schemaWizard()
		if err != nil {
			return nil, err
		}

		schema = wizardSchema
	}

	return schema, nil
}

func schemaWizard() ([]*commonpb.SetMetadataFieldTypeCommand, error) {
	addSchema, err := cmdutil.PromptConfirm(pterm.DefaultInteractiveConfirm.
		WithDefaultText("Add metadata schema?").
		WithDefaultValue(false))
	if err != nil {
		return nil, fmt.Errorf("failed to read input: %w", err)
	}

	if !addSchema {
		return nil, nil
	}

	var schema []*commonpb.SetMetadataFieldTypeCommand

	for {
		targetStr, err := cmdutil.PromptSelect(pterm.DefaultInteractiveSelect.
			WithOptions(cmdutil.TargetTypeOptions()).
			WithDefaultText("Select target type"))
		if err != nil {
			return nil, fmt.Errorf("failed to read input: %w", err)
		}

		target, err := cmdutil.ParseTargetType(targetStr)
		if err != nil {
			return nil, err
		}

		key, err := cmdutil.PromptText(pterm.DefaultInteractiveTextInput.
			WithDefaultText("Enter metadata key name"))
		if err != nil {
			return nil, fmt.Errorf("failed to read input: %w", err)
		}

		if key == "" {
			pterm.Warning.Println("Key cannot be empty, skipping.")

			continue
		}

		typeStr, err := cmdutil.PromptSelect(pterm.DefaultInteractiveSelect.
			WithOptions(cmdutil.MetadataTypeOptions()).
			WithDefaultText("Select metadata type"))
		if err != nil {
			return nil, fmt.Errorf("failed to read input: %w", err)
		}

		mdType, err := cmdutil.ParseMetadataType(typeStr)
		if err != nil {
			return nil, err
		}

		schema = append(schema, &commonpb.SetMetadataFieldTypeCommand{
			TargetType: target,
			Key:        key,
			Type:       mdType,
		})

		another, err := cmdutil.PromptConfirm(pterm.DefaultInteractiveConfirm.
			WithDefaultText("Add another field?").
			WithDefaultValue(false))
		if err != nil {
			return nil, fmt.Errorf("failed to read input: %w", err)
		}

		if !another {
			break
		}
	}

	return schema, nil
}

func parseInitialIndexes(entries []string) ([]*commonpb.IndexID, error) {
	var ids []*commonpb.IndexID
	seen := make(map[string]struct{}, len(entries))
	for _, entry := range entries {
		id, err := indexes.ParseDefinition(entry)
		if err != nil {
			return nil, err
		}
		canonical := domainindexes.Canonical(id)
		if _, duplicate := seen[canonical]; duplicate {
			return nil, fmt.Errorf("duplicate initial index %q", entry)
		}
		seen[canonical] = struct{}{}
		ids = append(ids, id)
	}

	return ids, nil
}
