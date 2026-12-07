package grpc

import (
	"context"
	"errors"
	"io"
	"strconv"

	ggrpc "google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"github.com/formancehq/ledger/v3/internal/adapter/auth"
	"github.com/formancehq/ledger/v3/internal/application/ctrl"
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/pkg/pagecursor"
)

// BucketGrpcClient implements Controller by forwarding requests via gRPC to the leader.
type BucketGrpcClient struct {
	client servicepb.BucketServiceClient
}

// NewLedgerGrpcClient creates a new gRPC-based ledger implementation.
func NewLedgerGrpcClient(client servicepb.BucketServiceClient) *BucketGrpcClient {
	return &BucketGrpcClient{client: client}
}

// Barrier forwards a barrier request via gRPC to the leader.
// Returns the Raft commit index at which the barrier was applied.
func (g *BucketGrpcClient) Barrier(ctx context.Context) (uint64, error) {
	resp, err := g.client.Barrier(ctx, &servicepb.BarrierRequest{})
	if err != nil {
		return 0, err
	}

	return resp.GetCommitIndex(), nil
}

// Apply forwards the batch via gRPC to the leader. When authentication is
// enabled, the caller is captured from the local context and stamped onto the
// wrapper, so the leader can populate the audit entry with the original
// subject even though the inter-node connection authenticates via
// cluster-secret. Auth-disabled attribution is derived locally by every node.
// The signed/unsigned variant rides through unchanged for leader-side
// verification.
func (g *BucketGrpcClient) Apply(ctx context.Context, req *servicepb.ApplyRequest) (*domain.ApplyResult, error) {
	caller := auth.ResolveCallerSnapshot(ctx)
	// Auth-disabled attribution is derived from the leader's immutable local
	// auth state as well. Do not put it on the wire: clusters may intentionally
	// run without a cluster secret when TLS is disabled, and in that topology
	// the service endpoint cannot distinguish a peer from a public client.
	// Authenticated and anonymous callers still require the cluster-secret trust
	// boundary because their original identity/effective scopes must be frozen.
	if caller.GetAuthDisabled() == nil {
		req.ForwardedCallerSnapshot = caller
	} else {
		req.ForwardedCallerSnapshot = nil
	}

	var trailers metadata.MD
	resp, err := g.client.Apply(ctx, req, ggrpc.Trailer(&trailers))
	if err != nil {
		return nil, err
	}

	// This is response metadata from the leader, never an incoming client hint.
	values := trailers.Get(metadataKeyApplyReplayed)
	if len(values) != 1 || (values[0] != "true" && values[0] != "false") {
		return nil, errors.New("leader Apply response missing valid execution provenance")
	}

	return &domain.ApplyResult{Logs: resp.GetLogs(), Replayed: values[0] == "true"}, nil
}

func (g *BucketGrpcClient) GetTransaction(ctx context.Context, ledgerName string, transactionID uint64) (*commonpb.Transaction, error) {
	resp, err := g.client.GetTransaction(ctx, &servicepb.GetTransactionRequest{
		Ledger:        ledgerName,
		TransactionId: transactionID,
	})
	if err != nil {
		return nil, err
	}

	return resp.GetTransaction(), nil
}

func (g *BucketGrpcClient) ListTransactions(ctx context.Context, ledgerName string, pageSize uint32, afterTxID *uint64, filter *commonpb.QueryFilter, reverse bool) (cursor.Cursor[*commonpb.Transaction], error) {
	stream, err := g.client.ListTransactions(ctx, &servicepb.ListTransactionsRequest{
		Ledger: ledgerName,
		Options: &commonpb.ListOptions{
			PageSize: pageSize,
			Cursor:   transactionResumeToken(afterTxID),
			Reverse:  reverse,
			Filter:   filter,
		},
	})
	if err != nil {
		return nil, err
	}

	return NewUpstreamPeekCursor(ctx, stream), nil
}

func (g *BucketGrpcClient) GetAccount(ctx context.Context, ledgerName string, address string, opts ctrl.GetAccountOptions) (*commonpb.Account, error) {
	return g.client.GetAccount(ctx, &servicepb.GetAccountRequest{
		Ledger:         ledgerName,
		Address:        address,
		CollapseColors: opts.CollapseColors,
	})
}

func (g *BucketGrpcClient) ListAccounts(ctx context.Context, ledgerName string, pageSize uint32, afterAddress string, filter *commonpb.QueryFilter, reverse bool) (cursor.Cursor[*commonpb.Account], error) {
	stream, err := g.client.ListAccounts(ctx, &servicepb.ListAccountsRequest{
		Ledger: ledgerName,
		Options: &commonpb.ListOptions{
			PageSize: pageSize,
			Cursor:   resumeToken(afterAddress),
			Reverse:  reverse,
			Filter:   filter,
		},
	})
	if err != nil {
		return nil, err
	}

	return NewUpstreamPeekCursor(ctx, stream), nil
}

func (g *BucketGrpcClient) ListLogs(ctx context.Context, ledgerName string, afterSequence uint64, pageSize uint32, filter *commonpb.QueryFilter, reverse bool) (cursor.Cursor[*commonpb.Log], error) {
	stream, err := g.client.ListLogs(ctx, &servicepb.ListLogsRequest{
		Ledger: ledgerName,
		Options: &commonpb.ListOptions{
			PageSize: pageSize,
			Cursor:   uint64ResumeToken(afterSequence),
			Reverse:  reverse,
			Filter:   filter,
		},
	})
	if err != nil {
		return nil, err
	}

	return NewUpstreamPeekCursor(ctx, stream), nil
}

func (g *BucketGrpcClient) ListLogsBySequence(ctx context.Context, ledgerAlias string, afterSequence uint64, pageSize uint32, filter *commonpb.QueryFilter, reverse bool) (cursor.Cursor[*commonpb.Log], error) {
	stream, err := g.client.ListLogs(ctx, &servicepb.ListLogsRequest{Ledger: ledgerAlias, Options: &commonpb.ListOptions{
		PageSize: pageSize, Cursor: uint64ResumeToken(afterSequence), Reverse: reverse, Filter: filter,
	}})
	if err != nil {
		return nil, err
	}

	return NewUpstreamPeekCursor(ctx, stream), nil
}

func (g *BucketGrpcClient) ListLedgers(ctx context.Context) (cursor.Cursor[*commonpb.LedgerInfo], error) {
	// Drain every leader page via x-next-cursor. The Controller.ListLedgers
	// interface does not propagate the caller's cursor to the leader, so a
	// trailer-peek shim would only ever see the first leader page and the
	// follower-side skip predicate would never reach later ledgers. See
	// ListSigningKeys / ListNumscripts for the same pattern.
	var (
		ledgers []*commonpb.LedgerInfo
		nextCur string
	)

	for {
		stream, err := g.client.ListLedgers(ctx, &servicepb.ListLedgersRequest{
			Options: &commonpb.ListOptions{Cursor: nextCur},
		})
		if err != nil {
			return nil, err
		}

		for {
			ledger, recvErr := stream.Recv()
			if errors.Is(recvErr, io.EOF) {
				break
			}

			if recvErr != nil {
				return nil, recvErr
			}

			ledgers = append(ledgers, ledger)
		}

		if next := nextCursorFromTrailer(stream.Trailer()); next != "" {
			nextCur = next

			continue
		}

		return cursor.NewSliceCursor(ledgers), nil
	}
}

func (g *BucketGrpcClient) GetLedgerByName(ctx context.Context, name string) (*commonpb.LedgerInfo, error) {
	return g.client.GetLedger(ctx, &servicepb.GetLedgerRequest{
		Ledger: name,
	})
}

func (g *BucketGrpcClient) ListAuditEntries(ctx context.Context, pageSize uint32, afterSequence uint64, filter *commonpb.QueryFilter, reverse bool) (cursor.Cursor[*auditpb.AuditEntry], error) {
	stream, err := g.client.ListAuditEntries(ctx, &servicepb.ListAuditEntriesRequest{
		Options: &commonpb.ListOptions{
			PageSize: pageSize,
			Cursor:   uint64ResumeToken(afterSequence),
			Reverse:  reverse,
			Filter:   filter,
		},
	})
	if err != nil {
		return nil, err
	}

	return NewUpstreamPeekCursor(ctx, stream), nil
}

func (g *BucketGrpcClient) GetLog(ctx context.Context, sequence uint64) (*commonpb.Log, error) {
	return g.client.GetLog(ctx, &servicepb.GetLogRequest{
		Sequence: sequence,
	})
}

func (g *BucketGrpcClient) GetAuditEntry(ctx context.Context, sequence uint64) (*auditpb.AuditEntry, error) {
	return g.client.GetAuditEntry(ctx, &servicepb.GetAuditEntryRequest{
		Sequence: sequence,
	})
}

func (g *BucketGrpcClient) ListSigningKeys(ctx context.Context) (cursor.Cursor[*commonpb.SigningKey], error) {
	// Follow x-next-cursor across pages — when this client wraps a routed
	// (leader) controller the upstream caps each call at the server's
	// default page, so a single stream would only ever return one page.
	var (
		keys    []*commonpb.SigningKey
		nextCur string
	)

	for {
		stream, err := g.client.ListSigningKeys(ctx, &servicepb.ListSigningKeysRequest{
			Options: &commonpb.ListOptions{Cursor: nextCur},
		})
		if err != nil {
			return nil, err
		}

		for {
			key, recvErr := stream.Recv()
			if errors.Is(recvErr, io.EOF) {
				break
			}

			if recvErr != nil {
				return nil, recvErr
			}

			keys = append(keys, key)
		}

		if next := nextCursorFromTrailer(stream.Trailer()); next != "" {
			nextCur = next

			continue
		}

		return cursor.NewSliceCursor(keys), nil
	}
}

// resumeToken forwards a controller-level exclusive position as a forward
// page token in the order the caller already resolved. The empty key is no
// position.
func resumeToken(after string) string {
	if after == "" {
		return ""
	}

	return pagecursor.Cursor{Key: after}.Encode()
}

// uint64ResumeToken is resumeToken for endpoints keyed by a decimal id; zero
// is no position.
func uint64ResumeToken(after uint64) string {
	if after == 0 {
		return ""
	}

	return resumeToken(strconv.FormatUint(after, 10))
}

// nextCursorFromTrailer mirrors cmdutil.NextCursorFromTrailer without
// pulling the CLI package into the gRPC adapter.
func nextCursorFromTrailer(trailer metadata.MD) string {
	if vals := trailer.Get(NextCursorTrailerKey); len(vals) > 0 {
		return vals[0]
	}

	return ""
}

func (g *BucketGrpcClient) GetMetadataSchemaStatus(ctx context.Context, ledgerName string) (*servicepb.GetMetadataSchemaStatusResponse, error) {
	return g.client.GetMetadataSchemaStatus(ctx, &servicepb.GetMetadataSchemaStatusRequest{
		Ledger: ledgerName,
	})
}

func (g *BucketGrpcClient) AnalyzeAccounts(ctx context.Context, ledgerName string, variableThreshold uint32, onProgress func(processed, total uint64)) (*servicepb.AnalyzeAccountsResponse, error) {
	stream, err := g.client.AnalyzeAccounts(ctx, &servicepb.AnalyzeAccountsRequest{
		Ledger:            ledgerName,
		VariableThreshold: variableThreshold,
	})
	if err != nil {
		return nil, err
	}

	for {
		event, err := stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil, errors.New("AnalyzeAccounts stream ended without result")
			}

			return nil, err
		}

		switch t := event.GetType().(type) {
		case *servicepb.AnalyzeAccountsEvent_Progress:
			if onProgress != nil {
				onProgress(t.Progress.GetProcessed(), t.Progress.GetTotal())
			}
		case *servicepb.AnalyzeAccountsEvent_Result:
			return t.Result, nil
		}
	}
}

func (g *BucketGrpcClient) AnalyzeTransactions(ctx context.Context, ledgerName string, variableThreshold uint32, onProgress func(processed, total uint64)) (*servicepb.AnalyzeTransactionsResponse, error) {
	stream, err := g.client.AnalyzeTransactions(ctx, &servicepb.AnalyzeTransactionsRequest{
		Ledger:            ledgerName,
		VariableThreshold: variableThreshold,
	})
	if err != nil {
		return nil, err
	}

	for {
		event, err := stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil, errors.New("AnalyzeTransactions stream ended without result")
			}

			return nil, err
		}

		switch t := event.GetType().(type) {
		case *servicepb.AnalyzeTransactionsEvent_Progress:
			if onProgress != nil {
				onProgress(t.Progress.GetProcessed(), t.Progress.GetTotal())
			}
		case *servicepb.AnalyzeTransactionsEvent_Result:
			return t.Result, nil
		}
	}
}

func (g *BucketGrpcClient) AggregateVolumes(ctx context.Context, ledgerName string, filter *commonpb.QueryFilter, opts query.AggregateOptions) (*commonpb.AggregateResult, error) {
	return g.client.AggregateVolumes(ctx, &servicepb.AggregateVolumesRequest{
		Ledger:          ledgerName,
		Filter:          filter,
		UseMaxPrecision: opts.UseMaxPrecision,
		CollapseColors:  opts.CollapseColors,
		GroupByPrefixes: opts.GroupByPrefixes,
	})
}

func (g *BucketGrpcClient) ListPreparedQueries(ctx context.Context, ledger string) ([]*commonpb.PreparedQuery, error) {
	resp, err := g.client.ListPreparedQueries(ctx, &servicepb.ListPreparedQueriesRequest{
		Ledger: ledger,
	})
	if err != nil {
		return nil, err
	}

	return resp.GetQueries(), nil
}

func (g *BucketGrpcClient) ExecutePreparedQuery(ctx context.Context, req *servicepb.ExecutePreparedQueryRequest) (*servicepb.ExecutePreparedQueryResponse, error) {
	return g.client.ExecutePreparedQuery(ctx, req)
}

func (g *BucketGrpcClient) GetLedgerStats(ctx context.Context, ledgerName string) (*commonpb.LedgerStats, error) {
	return g.client.GetLedgerStats(ctx, &servicepb.GetLedgerStatsRequest{
		Ledger: ledgerName,
	})
}

func (g *BucketGrpcClient) GetNumscript(ctx context.Context, ledger, name string, version string) (*commonpb.NumscriptInfo, error) {
	return g.client.GetNumscript(ctx, &servicepb.GetNumscriptRequest{
		Ledger:  ledger,
		Name:    name,
		Version: version,
	})
}

func (g *BucketGrpcClient) GetTemplateUsage(ctx context.Context, ledger, name string) (*commonpb.TemplateUsage, error) {
	return g.client.GetTemplateUsage(ctx, &servicepb.GetTemplateUsageRequest{
		Ledger: ledger,
		Name:   name,
	})
}

func (g *BucketGrpcClient) ListNumscripts(ctx context.Context, ledger string) ([]*commonpb.NumscriptInfo, error) {
	// Follow x-next-cursor across pages — see ListSigningKeys for the
	// rationale (this client may wrap a routed leader controller whose
	// per-call response is capped at the server default page).
	var (
		scripts []*commonpb.NumscriptInfo
		nextCur string
	)

	for {
		stream, err := g.client.ListNumscripts(ctx, &servicepb.ListNumscriptsRequest{
			Ledger:  ledger,
			Options: &commonpb.ListOptions{Cursor: nextCur},
		})
		if err != nil {
			return nil, err
		}

		for {
			info, recvErr := stream.Recv()
			if errors.Is(recvErr, io.EOF) {
				break
			}

			if recvErr != nil {
				return nil, recvErr
			}

			scripts = append(scripts, info)
		}

		if next := nextCursorFromTrailer(stream.Trailer()); next != "" {
			nextCur = next

			continue
		}

		return scripts, nil
	}
}

func (g *BucketGrpcClient) ListNumscriptVersions(ctx context.Context, ledger, name string) (string, []*commonpb.NumscriptVersionEntry, error) {
	resp, err := g.client.ListNumscriptVersions(ctx, &servicepb.ListNumscriptVersionsRequest{
		Ledger: ledger,
		Name:   name,
	})
	if err != nil {
		return "", nil, err
	}

	return resp.GetLatestVersion(), resp.GetVersions(), nil
}

func (g *BucketGrpcClient) GetSigningConfig(ctx context.Context) (bool, error) {
	resp, err := g.client.GetSigningConfig(ctx, &servicepb.GetSigningConfigRequest{})
	if err != nil {
		return false, err
	}

	return resp.GetRequireSignatures(), nil
}

func (g *BucketGrpcClient) GetEventsSinks(ctx context.Context) ([]*commonpb.SinkConfig, []*commonpb.SinkStatus, error) {
	resp, err := g.client.GetEventsSinks(ctx, &servicepb.GetEventsSinksRequest{})
	if err != nil {
		return nil, nil, err
	}

	return resp.GetSinks(), resp.GetSinkStatuses(), nil
}

func (g *BucketGrpcClient) InspectIndex(ctx context.Context, req *servicepb.InspectIndexRequest) (*servicepb.InspectIndexResponse, error) {
	return g.client.InspectIndex(ctx, req)
}

func (g *BucketGrpcClient) GetIndexStatus(ctx context.Context, req *servicepb.GetIndexStatusRequest) (*servicepb.GetIndexStatusResponse, error) {
	return g.client.GetIndexStatus(ctx, req)
}

func (g *BucketGrpcClient) GetIndex(ctx context.Context, req *servicepb.GetIndexRequest) (*commonpb.Index, error) {
	return g.client.GetIndex(ctx, req)
}

func (g *BucketGrpcClient) GetIndexEntryStatus(ctx context.Context, req *servicepb.GetIndexEntryStatusRequest) (*servicepb.IndexEntry, error) {
	return g.client.GetIndexEntryStatus(ctx, req)
}

func (g *BucketGrpcClient) ListIndexes(ctx context.Context, req *servicepb.ListIndexesRequest) (cursor.Cursor[*commonpb.Index], error) {
	stream, err := g.client.ListIndexes(ctx, req)
	if err != nil {
		return nil, err
	}

	// Stream lazily rather than draining the whole registry into a slice on
	// the follower: NewUpstreamPeekCursor yields each Index as Recv delivers
	// it, so the first item is available before the leader sends EOF and peak
	// memory is O(1) instead of O(total). Matches ListTransactions /
	// ListAccounts / ListLogs.
	return NewUpstreamPeekCursor(ctx, stream), nil
}

var _ ctrl.Controller = (*BucketGrpcClient)(nil)

// transactionResumeToken preserves an explicit transaction ID zero.
func transactionResumeToken(after *uint64) string {
	if after == nil {
		return ""
	}

	return pagecursor.Cursor{Key: strconv.FormatUint(*after, 10)}.Encode()
}
