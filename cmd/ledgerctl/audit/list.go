package audit

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/pterm/pterm"
	"github.com/spf13/cobra"

	"github.com/formancehq/ledger/v3/cmd/ledgerctl/cmdutil"
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

// NewListCommand creates the audit list command.
func NewListCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "list",
		Aliases: cmdutil.ListAliases,
		Short:   "List audit entries",
		Long: `List audit log entries (successes and failures) via gRPC streaming.

Entries are shown oldest first by default (chronological); use --reverse for newest first.

Filtering is done entirely through the generic --filter flag (same DSL as the
other list commands); there are no audit-specific flags. On the audit endpoint
the audit fields are bare (no audit[...] prefix), combined with and/or:
  outcome == failure
  ledger == main
  ledger == main and order_type == create_transaction
  order_type in (create_transaction, revert_transaction)
  caller_subject == "svc:payments"
  seq between 1000 and 2000
  proposal_id == 42
  timestamp >= "2023-11-14T22:13:20Z"    # RFC3339 or raw unix microseconds
  log_seq == 500
  idempotency_key == "payment-42"
  idempotency_key ^= "import-2026-"    # index-backed prefix match

Supported fields: seq, proposal_id, log_seq (numeric); timestamp
(RFC3339 or unix microseconds); outcome (success|failure), ledger,
caller_subject, order_type, idempotency_key (string). Only idempotency_key
supports the ^= prefix operator; a reused key returns every audit entry
recorded under it. A bucket audit index is required for each filter field
except seq. Without a filter, the command reads primary audit history.
Unsupported conditions (not, non-indexed fields) are rejected. The JSON DSL
takes the same bare fields, e.g. '{"$match":{"outcome":"failure"}}', without
the ^= prefix operator.

Examples:
  ledgerctl audit list
  ledgerctl audit list --reverse
  ledgerctl audit list --filter 'outcome == failure'
  ledgerctl audit list --filter 'ledger == "my-ledger"'
  ledgerctl audit list --filter 'idempotency_key == "payment-42"'
  ledgerctl audit list --filter '{"$match":{"outcome":"failure"}}'
  ledgerctl audit list --checkpoint-id 7`,
		Args:              cobra.NoArgs,
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE:              runList,
	}

	cmdutil.AddPaginationFlags(cmd, cmdutil.PaginationOptions{SupportsReverse: true})
	cmdutil.AddFilterFlags(cmd, cmdutil.FilterOptions{
		FilterHelp: `Filter expression: textual grammar ("outcome == failure") or JSON DSL ('{"$match":{"outcome":"failure"}}')`,
	})
	cmdutil.AddConsistencyFlags(cmd)
	cmdutil.AddOutputFlags(cmd)
	cmd.Flags().Duration("timeout", cmdutil.DefaultTimeout, "Request timeout")
	cmd.Flags().Bool("expand", false, "Expand orders within each audit entry")

	return cmd
}

func runList(cmd *cobra.Command, _ []string) error {
	client, conn, err := cmdutil.GetClient(cmd)
	if err != nil {
		return err
	}

	defer func() { _ = conn.Close() }()

	ctx, cancel := cmdutil.GetContext(cmd)
	defer cancel()

	expand, _ := cmd.Flags().GetBool("expand")
	pgn := cmdutil.GetPaginationFlags(cmd)
	flt := cmdutil.GetFilterFlags(cmd)
	cns := cmdutil.GetConsistencyFlags(cmd)

	filter, err := cmdutil.BuildQueryFilter(flt.Expr, flt.Prefix, commonpb.QueryTarget_QUERY_TARGET_AUDIT)
	if err != nil {
		return err
	}

	stream, err := client.ListAuditEntries(ctx, &servicepb.ListAuditEntriesRequest{
		Options: cmdutil.BuildListOptions(pgn, cns, filter),
	})
	if err != nil {
		return cmdutil.FormatGRPCError("failed to list audit entries", err)
	}

	// Drain the stream to EOF so the gRPC trailer (x-next-cursor) is
	// available — the server already caps the stream at pageSize, so reading
	// to EOF is the canonical way to consume one page.
	entries, err := cmdutil.CollectStream(stream)
	if err != nil {
		return cmdutil.FormatGRPCError("receiving audit entry", err)
	}

	cursors := cmdutil.CursorsFromTrailer(stream.Trailer())

	if expand {
		for i, entry := range entries {
			full, err := client.GetAuditEntry(ctx, &servicepb.GetAuditEntryRequest{
				Sequence: entry.GetSequence(),
			})
			if err != nil {
				return cmdutil.FormatGRPCError("expanding audit entry", err)
			}

			entries[i] = full
		}
	}

	if handled, err := cmdutil.EncodeStructured(cmd, entries); handled || err != nil {
		// Surface the resume cursor to stderr so --json/--yaml output stays a
		// pure payload on stdout while scripts can still grep stderr for it.
		cmdutil.EmitCursorHints(cmd, cursors)

		return err
	}

	if len(entries) == 0 {
		pterm.Info.Println("No audit entries found.")
		cmdutil.EmitCursorHints(cmd, cursors)

		return nil
	}

	for _, entry := range entries {
		printAuditEntry(entry, expand)
	}

	pterm.Println()
	pterm.Info.Printfln("%d audit entry(ies) displayed", len(entries))

	cmdutil.EmitCursorHints(cmd, cursors)

	return nil
}

// printAuditEntry prints a single audit entry in a human-readable format.
func printAuditEntry(entry *auditpb.AuditEntryView, verbose bool) {
	ts := "-"
	if entry.GetTimestamp() != nil {
		ts = entry.GetTimestamp().AsTime().Format(time.RFC3339)
	}

	// Status indicator
	var statusIcon, statusText string
	if entry.GetSuccess() != nil {
		statusIcon = pterm.Green("OK")
		statusText = formatLogRange(entry.GetSuccess().GetMinLogSequence(), entry.GetSuccess().GetMaxLogSequence())
	} else if entry.GetFailure() != nil {
		f := entry.GetFailure()
		message, _ := domain.RenderFailureFacts(domain.FailureFacts{
			Reason: f.GetReason(), Code: f.GetCode(), Facts: f.GetFacts(),
		})
		statusIcon = pterm.Red("FAIL")
		statusText = fmt.Sprintf("[%s] %s", domain.ReasonString(f.GetReason()), message)
	}

	// Caller info (compact or verbose)
	callerText := ""
	if label := callerLabel(entry.GetCallerSnapshot()); label != "" {
		callerText = "  caller=" + pterm.Yellow(label)
	}

	signatureText := ""
	if !verbose {
		signatureText = "  " + signatureLabel(entry)
	}

	pterm.Printf("  #%-6d %s  proposal=%-4d %s  %s%s%s\n",
		entry.GetSequence(),
		pterm.Gray(ts),
		entry.GetProposalId(),
		statusIcon,
		pterm.Gray(statusText),
		callerText,
		signatureText,
	)

	// Verbose caller details
	if verbose {
		if snap := entry.GetCallerSnapshot(); snap != nil {
			switch principal := snap.GetPrincipal().(type) {
			case *commonpb.CallerSnapshot_Authenticated:
				caller := principal.Authenticated
				id := caller.GetIdentity()
				subject := id.GetSubject()
				if subject == "" {
					subject = "(none)"
				}
				if caller.GetSuperuser() {
					pterm.Printf("    %s authenticated subject=%s %s %s\n",
						pterm.Gray("caller:"),
						pterm.Yellow(subject),
						pterm.Gray(callerSourceString(id)),
						pterm.Red("superuser=true"),
					)
				} else {
					pterm.Printf("    %s authenticated subject=%s %s scopes=[%s]\n",
						pterm.Gray("caller:"),
						pterm.Yellow(subject),
						pterm.Gray(callerSourceString(id)),
						pterm.Gray(strings.Join(caller.GetScopes(), ",")),
					)
				}
			case *commonpb.CallerSnapshot_Anonymous:
				pterm.Printf("    %s anonymous scopes=[%s]\n",
					pterm.Gray("caller:"),
					pterm.Gray(strings.Join(principal.Anonymous.GetScopes(), ",")),
				)
			case *commonpb.CallerSnapshot_System:
				pterm.Printf("    %s subject=%s %s %s\n",
					pterm.Gray("caller:"),
					pterm.Yellow("(none)"),
					pterm.Gray("system="+principal.System.GetComponent()),
					pterm.Gray("scopes=[]"),
				)
			case *commonpb.CallerSnapshot_AuthDisabled:
				pterm.Printf("    %s authentication-disabled\n", pterm.Gray("caller:"))
			}
		}
	}

	if verbose {
		printBatchIdentity(entry)
	}

	// Display items if populated (GetAuditEntry), otherwise show order count summary.
	if items := entry.GetItems(); len(items) > 0 {
		for i, item := range items {
			branch := "├─"
			if i == len(items)-1 {
				branch = "└─"
			}
			ledger := sanitizeDisplayText(item.GetLedger())
			pterm.Printf("    %s [%d] %s", branch, item.GetOrderIndex(), pterm.Cyan(item.GetOrderType()))
			if ledger != "" {
				pterm.Printf(" ledger=%s", ledger)
			}
			if item.GetLogSequence() != 0 {
				pterm.Printf(" log=%d", item.GetLogSequence())
			}
			pterm.Println()
		}
	} else if entry.GetOrderCount() > 0 {
		pterm.Printf("    └─ %s orders\n", pterm.Cyan(strconv.FormatUint(uint64(entry.GetOrderCount()), 10)))
	}
}

// signatureLabel renders the batch signing key, or "unsigned".
func signatureLabel(entry *auditpb.AuditEntryView) string {
	if key := entry.GetSigningKeyId(); key != "" {
		return "signing-key=" + pterm.Green(sanitizeDisplayText(key))
	}

	return pterm.Gray("unsigned")
}

// printBatchIdentity prints the batch-level signature and idempotency key.
func printBatchIdentity(entry *auditpb.AuditEntryView) {
	line := signatureLabel(entry)

	if key := entry.GetIdempotency().GetKey(); key != "" {
		line += "  idempotency=" + pterm.Yellow(sanitizeDisplayText(key))
	}

	pterm.Printf("    %s\n", line)
}

// sanitizeDisplayText replaces control characters in client-supplied text so
// it cannot inject escape sequences or forged lines into the terminal.
func sanitizeDisplayText(s string) string {
	return strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f || (r >= 0x80 && r <= 0x9f) {
			return '.'
		}

		return r
	}, s)
}

// callerSourceString renders an authenticated identity source for display.
func callerSourceString(id *commonpb.CallerIdentity) string {
	switch s := id.GetSource().(type) {
	case *commonpb.CallerIdentity_Issuer:
		return "issuer=" + s.Issuer
	case *commonpb.CallerIdentity_KeyId:
		return "key_id=" + s.KeyId
	default:
		return ""
	}
}

// callerLabel renders a compact one-token caller label, falling back to the
// credential source when an authenticated subject is empty.
func callerLabel(snap *commonpb.CallerSnapshot) string {
	if snap == nil {
		return ""
	}

	switch principal := snap.GetPrincipal().(type) {
	case *commonpb.CallerSnapshot_Authenticated:
		id := principal.Authenticated.GetIdentity()
		if id.GetSubject() != "" {
			return id.GetSubject()
		}
		switch source := id.GetSource().(type) {
		case *commonpb.CallerIdentity_KeyId:
			return "key:" + source.KeyId
		case *commonpb.CallerIdentity_Issuer:
			return "issuer:" + source.Issuer
		default:
			return "authenticated"
		}
	case *commonpb.CallerSnapshot_Anonymous:
		return "anonymous"
	case *commonpb.CallerSnapshot_System:
		return "system:" + principal.System.GetComponent()
	case *commonpb.CallerSnapshot_AuthDisabled:
		return "auth-disabled"
	default:
		return ""
	}
}

// formatLogRange formats a log sequence range compactly.
func formatLogRange(minSeq, maxSeq uint64) string {
	if minSeq == 0 && maxSeq == 0 {
		return "logs=[]"
	}

	if minSeq == maxSeq {
		return fmt.Sprintf("logs=[%d]", minSeq)
	}

	return fmt.Sprintf("logs=%d..%d", minSeq, maxSeq)
}
