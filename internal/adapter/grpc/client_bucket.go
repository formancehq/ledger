package grpc

import (
	"context"
	"errors"
	"io"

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

func (g *BucketGrpcClient) ListTransactions(ctx context.Context, req *servicepb.ListTransactionsRequest) (query.Page[*commonpb.Transaction], error) {
	stream, err := g.client.ListTransactions(ctx, req)
	if err != nil {
		return nil, err
	}

	return newForwardedPage(ctx, stream), nil
}

func (g *BucketGrpcClient) GetAccount(ctx context.Context, ledgerName string, address string, opts ctrl.GetAccountOptions) (*commonpb.Account, error) {
	return g.client.GetAccount(ctx, &servicepb.GetAccountRequest{
		Ledger:         ledgerName,
		Address:        address,
		CollapseColors: opts.CollapseColors,
	})
}

func (g *BucketGrpcClient) ListAccounts(ctx context.Context, req *servicepb.ListAccountsRequest) (query.Page[*commonpb.Account], error) {
	stream, err := g.client.ListAccounts(ctx, req)
	if err != nil {
		return nil, err
	}

	return newForwardedPage(ctx, stream), nil
}

func (g *BucketGrpcClient) ListLogs(ctx context.Context, req *servicepb.ListLogsRequest) (query.Page[*commonpb.Log], error) {
	stream, err := g.client.ListLogs(ctx, req)
	if err != nil {
		return nil, err
	}

	return newForwardedPage(ctx, stream), nil
}

func (g *BucketGrpcClient) ListLedgers(ctx context.Context, req *servicepb.ListLedgersRequest) (query.Page[*commonpb.LedgerInfo], error) {
	stream, err := g.client.ListLedgers(ctx, req)
	if err != nil {
		return nil, err
	}

	return newForwardedPage(ctx, stream), nil
}

func (g *BucketGrpcClient) GetLedgerByName(ctx context.Context, name string) (*commonpb.LedgerInfo, error) {
	return g.client.GetLedger(ctx, &servicepb.GetLedgerRequest{
		Ledger: name,
	})
}

func (g *BucketGrpcClient) ListAuditEntries(ctx context.Context, req *servicepb.ListAuditEntriesRequest) (query.Page[*auditpb.AuditEntryView], error) {
	stream, err := g.client.ListAuditEntries(ctx, req)
	if err != nil {
		return nil, err
	}

	return newForwardedPage(ctx, stream), nil
}

func (g *BucketGrpcClient) GetLog(ctx context.Context, sequence uint64) (*commonpb.Log, error) {
	return g.client.GetLog(ctx, &servicepb.GetLogRequest{
		Sequence: sequence,
	})
}

func (g *BucketGrpcClient) GetAuditEntry(ctx context.Context, sequence uint64) (*auditpb.AuditEntryView, error) {
	return g.client.GetAuditEntry(ctx, &servicepb.GetAuditEntryRequest{
		Sequence: sequence,
	})
}

func (g *BucketGrpcClient) ListSigningKeys(ctx context.Context, req *servicepb.ListSigningKeysRequest) (query.Page[*commonpb.SigningKey], error) {
	stream, err := g.client.ListSigningKeys(ctx, req)
	if err != nil {
		return nil, err
	}

	return newForwardedPage(ctx, stream), nil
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

func (g *BucketGrpcClient) ListNumscripts(ctx context.Context, req *servicepb.ListNumscriptsRequest) (query.Page[*commonpb.NumscriptInfo], error) {
	stream, err := g.client.ListNumscripts(ctx, req)
	if err != nil {
		return nil, err
	}

	return newForwardedPage(ctx, stream), nil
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
	// the follower: each Index is yielded as Recv delivers it, so the first
	// item is available before the leader sends EOF and peak memory is O(1)
	// instead of O(total).
	return NewGRPCIdentityCursor(ctx, stream), nil
}

var _ ctrl.Controller = (*BucketGrpcClient)(nil)
