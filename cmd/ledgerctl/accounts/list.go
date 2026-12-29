package accounts

import (
	"context"
	"fmt"
	"strconv"

	"github.com/pterm/pterm"
	"github.com/spf13/cobra"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"github.com/formancehq/invariants"

	"github.com/formancehq/ledger/v3/cmd/ledgerctl/cmdutil"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

// NewListCommand creates the accounts list command.
func NewListCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "list",
		Aliases: cmdutil.ListAliases,
		Short:   "List accounts in a ledger",
		Long: `List accounts in a ledger via gRPC with pagination.

Accounts are displayed in alphabetical order by default. Use --reverse for Z→A.
Press Enter to load the next page, or 'q' to quit.

Filter fields (--filter, textual grammar or JSON DSL): metadata[key]
(comparisons and "exists"), address (== or ^=), and "has asset BASE[/PRECISION]"
(requires the account-asset index). Values containing ':' or '-' must be quoted.

Examples:
  ledgerctl accounts list --ledger my-ledger
  ledgerctl accounts list --ledger my-ledger --page-size 20
  ledgerctl accounts list --ledger my-ledger --prefix users:
  ledgerctl accounts list --ledger my-ledger --filter "metadata[category] == premium"
  ledgerctl accounts list --ledger my-ledger --filter 'metadata[active] == true or address ^= "users:"'
  ledgerctl accounts list --ledger my-ledger --filter "metadata[kyc] exists"
  ledgerctl accounts list --ledger my-ledger --filter "has asset USD/2"
  ledgerctl accounts list --reverse --ledger my-ledger   # Reverse alphabetical (Z→A)
  ledgerctl accounts list --all --ledger my-ledger   # Fetch all accounts without pagination
  ledgerctl accounts list --cursor eyJrZXkiOiJ1c2Vyczpib2IifQ --ledger my-ledger   # Resume after users:bob (page token for {"key":"users:bob"})`,
		Args:              cobra.ExactArgs(0),
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE:              runList,
	}

	cmdutil.AddLedgerFlag(cmd)
	cmdutil.AddPaginationFlags(cmd, cmdutil.PaginationOptions{
		SupportsReverse: true,
		SupportsAll:     true,
	})
	cmdutil.AddFilterFlags(cmd, cmdutil.FilterOptions{SupportsPrefix: true})
	cmdutil.AddConsistencyFlags(cmd)
	cmdutil.AddOutputFlags(cmd)
	cmd.Flags().Duration("timeout", cmdutil.DefaultTimeout, "Request timeout")
	cmdutil.AddAnalyzeFlag(cmd)

	return cmd
}

func runList(cmd *cobra.Command, _ []string) error {
	client, conn, err := cmdutil.GetClient(cmd)
	if err != nil {
		return err
	}

	defer func() { _ = conn.Close() }()

	ledgerName, _ := cmd.Flags().GetString(cmdutil.LedgerFlagName)

	pgn := cmdutil.GetPaginationFlags(cmd)
	flt := cmdutil.GetFilterFlags(cmd)
	cns := cmdutil.GetConsistencyFlags(cmd)
	showProfile, _ := cmd.Flags().GetBool("analyze")
	rescale := cmdutil.RescaleTarget(cmd)

	filter, err := cmdutil.BuildQueryFilter(flt.Expr, flt.Prefix, commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS)
	if err != nil {
		return err
	}

	if pgn.All {
		return fetchAllAccounts(cmd, client, ledgerName, filter, pgn.Cursor, pgn.Reverse, cns, showProfile, rescale)
	}

	return fetchAccountsWithPager(cmd, client, ledgerName, pgn, filter, cns, showProfile, rescale)
}

func fetchAllAccounts(cmd *cobra.Command, client servicepb.BucketServiceClient, ledgerName string, filter *commonpb.QueryFilter, initialCursor string, reverse bool, cns cmdutil.ConsistencyFlags, showProfile bool, rescale *uint8) error {
	ctx, cancel := cmdutil.GetContext(cmd)
	defer cancel()

	if showProfile {
		ctx = cmdutil.ProfileContext(ctx)
	}

	spinner := cmdutil.StartSpinner("Fetching all accounts...")

	var lastTrailer metadata.MD

	accounts, err := cmdutil.DrainAllPages(initialCursor, func(cur string) ([]*commonpb.Account, metadata.MD, error) {
		stream, err := client.ListAccounts(ctx, &servicepb.ListAccountsRequest{
			Ledger:  ledgerName,
			Options: cmdutil.BuildListOptions(cmdutil.PaginationFlags{Cursor: cur, Reverse: reverse}, cns, filter),
		})
		if err != nil {
			return nil, nil, cmdutil.FormatGRPCError("failed to list accounts", err)
		}

		items, recvErr := cmdutil.CollectStream(stream)
		if recvErr != nil {
			return nil, nil, cmdutil.FormatGRPCError("failed to receive account", recvErr)
		}

		lastTrailer = stream.Trailer()

		return items, lastTrailer, nil
	})

	_ = spinner.Stop()

	if err != nil {
		return err
	}

	handled, err := cmdutil.EncodeStructured(cmd, accounts)
	if err != nil {
		return err
	}

	switch {
	case handled:
		// Structured output already written.
	case len(accounts) == 0:
		pterm.Info.Println("No accounts found.")
		pterm.Println(pterm.Gray("Create transactions to populate accounts."))
	default:
		if err := renderAccountsTable(accounts, rescale); err != nil {
			return err
		}
	}

	if showProfile && lastTrailer != nil {
		cmdutil.RenderProfile(cmdutil.ExtractProfile(lastTrailer))
	}

	return nil
}

func fetchAccountsWithPager(cmd *cobra.Command, client servicepb.BucketServiceClient, ledgerName string, pgn cmdutil.PaginationFlags, filter *commonpb.QueryFilter, cns cmdutil.ConsistencyFlags, showProfile bool, rescale *uint8) error {
	return cmdutil.RunPager(cmd, pgn, showProfile, cmdutil.Pager[commonpb.Account]{
		Singular:  "account",
		Plural:    "accounts",
		EmptyHint: "Create transactions to populate accounts.",
		Fetch: func(ctx context.Context, page cmdutil.PaginationFlags) (grpc.ServerStreamingClient[commonpb.Account], error) {
			return client.ListAccounts(ctx, &servicepb.ListAccountsRequest{
				Ledger:  ledgerName,
				Options: cmdutil.BuildListOptions(page, cns, filter),
			})
		},
		Render: func(items []*commonpb.Account, pageNum int) error {
			pterm.Println()
			pterm.Printf("Accounts (Page %d)\n", pageNum)
			pterm.Println(pterm.Gray("─────────────────────────────────"))

			return renderAccountsTable(items, rescale)
		},
	})
}

func renderAccountsTable(accounts []*commonpb.Account, rescale *uint8) error {
	termWidth := pterm.GetTerminalWidth()

	const (
		metadataColWidth   = 8
		balanceColWidth    = 28
		separatorWidth     = 3
		continuationIndent = "  "
	)

	// Two extra separators now (ADDRESS | BALANCES | METADATA).
	maxAddressWidth := max(termWidth-balanceColWidth-metadataColWidth-2*separatorWidth-len(continuationIndent), 20)

	tableData := pterm.TableData{
		{"ADDRESS", "BALANCES", "METADATA"},
	}

	for _, account := range accounts {
		metadataCount := strconv.Itoa(len(account.GetMetadata()))

		addressLines := cmdutil.WrapText(account.GetAddress(), maxAddressWidth, ":")
		balanceLines, err := formatAccountBalances(account.GetVolumes(), rescale)
		if err != nil {
			return err
		}

		// An account row spans as many lines as its longest column so wrapped
		// addresses and multi-asset balances stay vertically aligned.
		rowCount := max(len(addressLines), len(balanceLines))
		for i := range rowCount {
			var address, balance, metadata string

			if i < len(addressLines) {
				if i == 0 {
					address = addressLines[0]
				} else {
					address = continuationIndent + addressLines[i]
				}
			}

			if i < len(balanceLines) {
				balance = balanceLines[i]
			}

			if i == 0 {
				metadata = metadataCount
			}

			tableData = append(tableData, []string{address, balance, metadata})
		}
	}

	_ = pterm.DefaultTable.WithHasHeader().WithData(tableData).Render()

	return nil
}

// formatAccountBalances renders one "ASSET balance" line per (asset, color)
// bucket, coloring negative balances red and the rest green (matching the
// accounts get view). Colored buckets carry a "[COLOR]" marker; the uncolored
// bucket is labelled by its asset alone. Returns a single muted placeholder when
// there are no volumes, and an error when --rescale meets a volume that is not a
// canonical integer (see cmdutil.AggregateVolumes).
func formatAccountBalances(volumes []*commonpb.AccountVolume, rescale *uint8) ([]string, error) {
	if len(volumes) == 0 {
		return []string{pterm.Gray("—")}, nil
	}

	// With --rescale, currencies that differ only in precision (USD/4, USD/8)
	// collapse to a single base currency per color, their balances are summed,
	// and the sum is re-expressed at the requested scale.
	if rescale != nil {
		raw := make([]cmdutil.RawVolume, 0, len(volumes))
		for _, entry := range volumes {
			vol := entry.GetVolumes()
			if vol == nil {
				return nil, fmt.Errorf("formatAccountBalances: account %s asset %q color %q has no Volumes container",
					"(unknown)", entry.GetAsset(), entry.GetColor())
			}
			if err := vol.Validate(); err != nil {
				return nil, fmt.Errorf("formatAccountBalances: account %s asset %q color %q is malformed: %w",
					"(unknown)", entry.GetAsset(), entry.GetColor(), err)
			}
			inputStr, err := vol.GetInput().Dec()
			if err != nil {
				return nil, fmt.Errorf("formatAccountBalances: account %s asset %q color %q input is malformed: %w",
					"(unknown)", entry.GetAsset(), entry.GetColor(), err)
			}
			outputStr, err := vol.GetOutput().Dec()
			if err != nil {
				return nil, fmt.Errorf("formatAccountBalances: account %s asset %q color %q output is malformed: %w",
					"(unknown)", entry.GetAsset(), entry.GetColor(), err)
			}
			raw = append(raw, cmdutil.RawVolume{
				Asset:  entry.GetAsset(),
				Color:  entry.GetColor(),
				Input:  inputStr,
				Output: outputStr,
			})
		}

		aggregated, err := cmdutil.AggregateVolumes(raw)
		if err != nil {
			return nil, err
		}

		lines := make([]string, 0, len(aggregated))
		for _, av := range aggregated {
			balanceColor := pterm.Green
			if av.Balance.Sign() < 0 {
				balanceColor = pterm.Red
			}

			balance := cmdutil.RescaleAmount(av.Balance, av.Precision, *rescale)
			label := balanceLabel(invariants.FormatAsset(av.Asset, *rescale), av.Color)
			lines = append(lines, fmt.Sprintf("%s %s", label, balanceColor(balance)))
		}

		return lines, nil
	}

	// volumes is already sorted by (asset, color) ascending server-side, so we
	// just render in-order.
	lines := make([]string, 0, len(volumes))

	for _, entry := range volumes {
		vol := entry.GetVolumes()
		if vol == nil {
			return nil, fmt.Errorf("formatAccountBalances: account %s asset %q color %q has no Volumes container",
				"(unknown)", entry.GetAsset(), entry.GetColor())
		}
		if err := vol.Validate(); err != nil {
			return nil, fmt.Errorf("formatAccountBalances: account %s asset %q color %q is malformed: %w",
				"(unknown)", entry.GetAsset(), entry.GetColor(), err)
		}
		balance, err := vol.GetBalance().Dec()
		if err != nil {
			return nil, fmt.Errorf("formatAccountBalances: account %s asset %q color %q balance is malformed: %w",
				"(unknown)", entry.GetAsset(), entry.GetColor(), err)
		}

		balanceColor := pterm.Green
		if len(balance) > 0 && balance[0] == '-' {
			balanceColor = pterm.Red
		}

		label := balanceLabel(entry.GetAsset(), entry.GetColor())
		lines = append(lines, fmt.Sprintf("%s %s", label, balanceColor(balance)))
	}

	return lines, nil
}

// balanceLabel names a balance bucket: the asset alone for the uncolored bucket,
// or the asset followed by a "[COLOR]" marker for a colored one. The BALANCES
// column is a single column, so the color cannot get a header of its own.
func balanceLabel(asset, color string) string {
	if color == "" {
		return asset
	}

	return fmt.Sprintf("%s[%s]", asset, color)
}
