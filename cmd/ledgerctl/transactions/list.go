package transactions

import (
	"context"
	"strconv"
	"time"

	"github.com/pterm/pterm"
	"github.com/spf13/cobra"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"github.com/formancehq/ledger/v3/cmd/ledgerctl/cmdutil"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

// NewListCommand creates the transactions list command.
func NewListCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "list",
		Aliases: cmdutil.ListAliases,
		Short:   "List transactions in a ledger",
		Long: `List transactions in a ledger via gRPC with pagination.

Transactions are displayed newest first by default. Use --reverse for oldest first.
Press Enter to load the next page, or 'q' to quit.

Filter fields (--filter), the same in the textual grammar and the JSON DSL:
  metadata[key], address, source, destination (== or ^=), reference (== or in),
  reverted (== true|false), id (==, ranges, between), and the dates timestamp,
  insertedAt, revertedAt (RFC3339 or unix microseconds).

Examples:
  ledgerctl transactions list --ledger my-ledger
  ledgerctl transactions list --ledger my-ledger --page-size 20
  ledgerctl transactions list --ledger my-ledger --filter "metadata[category] == premium"
  ledgerctl transactions list --ledger my-ledger --filter "metadata[status] == pending or metadata[priority] == high"
  ledgerctl transactions list --ledger my-ledger --filter "metadata[block_height] between 800000 and 800099"
  ledgerctl transactions list --ledger my-ledger --filter 'source ^= "merchants:"'
  ledgerctl transactions list --ledger my-ledger --filter 'destination == "users:alice"'
  ledgerctl transactions list --ledger my-ledger --filter 'source ^= "merchants:" and destination ^= "users:"'
  ledgerctl transactions list --ledger my-ledger --filter 'address == "users:alice"'
  ledgerctl transactions list --ledger my-ledger --filter 'timestamp >= "2026-01-01T00:00:00Z"'
  ledgerctl transactions list --ledger my-ledger --filter 'reference == "order-42"'
  ledgerctl transactions list --ledger my-ledger --filter 'reverted == false and id > 1000'
  ledgerctl transactions list --ledger my-ledger --filter '{"$match":{"reference":"order-42"}}'
  ledgerctl transactions list --ledger my-ledger --filter '{"$match":{"reverted":true}}'
  ledgerctl transactions list --ledger my-ledger --filter '{"$gte":{"insertedAt":"2026-01-01T00:00:00Z"}}'
  ledgerctl transactions list --reverse --ledger my-ledger   # Oldest first
  ledgerctl transactions list --all --ledger my-ledger   # Fetch all transactions without pagination
  ledgerctl transactions list --cursor eyJrZXkiOiI0MiJ9 --ledger my-ledger   # Resume after tx id 42 (page token for {"key":"42"})`,
		Args:              cobra.ExactArgs(0),
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE:              runList,
	}

	cmdutil.AddLedgerFlag(cmd)
	cmdutil.AddPaginationFlags(cmd, cmdutil.PaginationOptions{
		SupportsReverse: true,
		SupportsAll:     true,
	})
	cmdutil.AddFilterFlags(cmd, cmdutil.FilterOptions{})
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

	filter, err := cmdutil.BuildQueryFilter(flt.Expr, flt.Prefix, commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS)
	if err != nil {
		return err
	}

	if pgn.All {
		return fetchAllTransactions(cmd, client, ledgerName, filter, pgn.Cursor, pgn.Reverse, cns, showProfile)
	}

	return fetchTransactionsWithPager(cmd, client, ledgerName, pgn, filter, cns, showProfile)
}

func fetchAllTransactions(cmd *cobra.Command, client servicepb.BucketServiceClient, ledgerName string, filter *commonpb.QueryFilter, initialCursor string, reverse bool, cns cmdutil.ConsistencyFlags, showProfile bool) error {
	ctx, cancel := cmdutil.GetContext(cmd)
	defer cancel()

	if showProfile {
		ctx = cmdutil.ProfileContext(ctx)
	}

	spinner := cmdutil.StartSpinner("Fetching all transactions...")

	var lastTrailer metadata.MD

	transactions, err := cmdutil.DrainAllPages(initialCursor, func(cur string) ([]*commonpb.Transaction, metadata.MD, error) {
		stream, err := client.ListTransactions(ctx, &servicepb.ListTransactionsRequest{
			Ledger:  ledgerName,
			Options: cmdutil.BuildListOptions(cmdutil.PaginationFlags{Cursor: cur, Reverse: reverse}, cns, filter),
		})
		if err != nil {
			return nil, nil, cmdutil.FormatGRPCError("failed to list transactions", err)
		}

		items, recvErr := cmdutil.CollectStream(stream)
		if recvErr != nil {
			return nil, nil, cmdutil.FormatGRPCError("failed to receive transaction", recvErr)
		}

		lastTrailer = stream.Trailer()

		return items, lastTrailer, nil
	})

	_ = spinner.Stop()

	if err != nil {
		return err
	}

	handled, err := cmdutil.EncodeStructured(cmd, transactions)
	if err != nil {
		return err
	}

	switch {
	case handled:
		// Structured output already written.
	case len(transactions) == 0:
		pterm.Info.Println("No transactions found.")
		pterm.Println(pterm.Gray("Create one with: ledgerctl transactions create --ledger " + ledgerName))
	default:
		renderTransactionsTable(transactions)
	}

	if showProfile && lastTrailer != nil {
		cmdutil.RenderProfile(cmdutil.ExtractProfile(lastTrailer))
	}

	return nil
}

func fetchTransactionsWithPager(cmd *cobra.Command, client servicepb.BucketServiceClient, ledgerName string, pgn cmdutil.PaginationFlags, filter *commonpb.QueryFilter, cns cmdutil.ConsistencyFlags, showProfile bool) error {
	return cmdutil.RunPager(cmd, pgn, showProfile, cmdutil.Pager[commonpb.Transaction]{
		Singular:  "transaction",
		Plural:    "transactions",
		EmptyHint: "Create one with: ledgerctl transactions create --ledger " + ledgerName,
		Fetch: func(ctx context.Context, page cmdutil.PaginationFlags) (grpc.ServerStreamingClient[commonpb.Transaction], error) {
			return client.ListTransactions(ctx, &servicepb.ListTransactionsRequest{
				Ledger:  ledgerName,
				Options: cmdutil.BuildListOptions(page, cns, filter),
			})
		},
		Render: func(items []*commonpb.Transaction, pageNum int) error {
			pterm.Println()
			pterm.Printf("Transactions (Page %d)\n", pageNum)
			pterm.Println(pterm.Gray("─────────────────────────────────"))
			renderTransactionsTable(items)

			return nil
		},
	})
}

func renderTransactionsTable(transactions []*commonpb.Transaction) {
	tableData := pterm.TableData{
		{"ID", "TIMESTAMP", "REFERENCE", "POSTINGS", "STATUS"},
	}

	for _, tx := range transactions {
		timestamp := "-"
		if tx.GetTimestamp() != nil {
			timestamp = tx.GetTimestamp().AsTime().Format(time.RFC3339)
		}

		reference := "-"
		if tx.GetReference() != "" {
			reference = tx.GetReference()
		}

		status := pterm.Green("OK")
		if tx.GetReverted() {
			status = pterm.Yellow("Reverted")
		}

		tableData = append(tableData, []string{
			strconv.FormatUint(tx.GetId(), 10),
			timestamp,
			reference,
			strconv.Itoa(len(tx.GetPostings())),
			status,
		})
	}

	_ = pterm.DefaultTable.WithHasHeader().WithData(tableData).Render()
}
