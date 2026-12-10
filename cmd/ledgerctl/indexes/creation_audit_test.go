package indexes

import (
	"context"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/cmd/ledgerctl/cmdutil"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

func creationAuditFixture(t *testing.T) (*auditpb.AuditEntry, *commonpb.Index) {
	t.Helper()
	id := indexes.TxBuiltinID(commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_REFERENCE)
	order := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{Ledger: "main", Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_CreateIndex{CreateIndex: &raftcmdpb.CreateIndexOrder{Id: id}}}}}}}
	data, err := order.MarshalVT()
	require.NoError(t, err)
	stamp := &commonpb.Timestamp{Data: 1234}

	return &auditpb.AuditEntry{Sequence: 2, Timestamp: stamp, Idempotency: &commonpb.Idempotency{Key: "operator/uid/attempt"}, OrderCount: 1, Ledgers: []string{"main"}, Outcome: &auditpb.AuditEntry_Success{Success: &auditpb.AuditSuccess{MinLogSequence: 9, MaxLogSequence: 9}}, Items: []*auditpb.AuditItem{{SerializedOrder: data, LogSequence: 9}}}, &commonpb.Index{Id: id, CreatedAt: stamp}
}

func TestAttributedIndex(t *testing.T) {
	t.Parallel()
	cases := map[string]func(*auditpb.AuditEntry){
		"other UID": func(e *auditpb.AuditEntry) { e.Idempotency.Key = "operator/other/attempt" },
		"failed":    func(e *auditpb.AuditEntry) { e.Outcome = &auditpb.AuditEntry_Failure{Failure: &auditpb.AuditFailure{}} },
		"replay": func(e *auditpb.AuditEntry) {
			e.Items[0].LogSequence = 0
			e.GetSuccess().MinLogSequence = 0
			e.GetSuccess().MaxLogSequence = 0
		},
		"not fresh":       func(e *auditpb.AuditEntry) { e.GetSuccess().MinLogSequence = 10 },
		"range mismatch":  func(e *auditpb.AuditEntry) { e.GetSuccess().MaxLogSequence = 10 },
		"multiple orders": func(e *auditpb.AuditEntry) { e.OrderCount = 2 },
		"multiple items":  func(e *auditpb.AuditEntry) { e.Items = append(e.Items, e.GetItems()[0]) },
		"missing item":    func(e *auditpb.AuditEntry) { e.Items = nil },
		"wrong position":  func(e *auditpb.AuditEntry) { e.Items[0].OrderIndex = 1 },
		"replacement":     func(e *auditpb.AuditEntry) { e.Timestamp = &commonpb.Timestamp{Data: 1235} },
		"missing date":    func(e *auditpb.AuditEntry) { e.Timestamp = nil },
		"other ledger": func(e *auditpb.AuditEntry) {
			e.Ledgers = []string{"other"}
			o := &raftcmdpb.Order{}
			require.NoError(t, o.UnmarshalVT(e.GetItems()[0].GetSerializedOrder()))
			o.GetLedgerScoped().Ledger = "other"
			var err error
			e.Items[0].SerializedOrder, err = o.MarshalVT()
			require.NoError(t, err)
		},
		"other index": func(e *auditpb.AuditEntry) {
			o := &raftcmdpb.Order{}
			require.NoError(t, o.UnmarshalVT(e.GetItems()[0].GetSerializedOrder()))
			o.GetLedgerScoped().GetApply().GetCreateIndex().Id = indexes.TxBuiltinID(commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_TIMESTAMP)
			var err error
			e.Items[0].SerializedOrder, err = o.MarshalVT()
			require.NoError(t, err)
		},
		"wrong order": func(e *auditpb.AuditEntry) { e.Items[0].SerializedOrder = nil },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e, idx := creationAuditFixture(t)
			mutate(e)
			got, err := attributedIndex(e, "main", "operator/uid/", map[string]*commonpb.Index{indexes.Canonical(idx.GetId()): idx})
			switch name {
			case "wrong order", "missing item", "multiple items", "multiple orders":
				require.ErrorContains(t, err, "incomplete order evidence")
				require.Empty(t, got)

				return
			}
			switch name {
			case "not fresh", "range mismatch":
				require.ErrorContains(t, err, "incomplete log range")
			case "wrong position":
				require.ErrorContains(t, err, "unexpected order position")
			case "missing date":
				require.ErrorContains(t, err, "has no timestamp")
			default:
				require.NoError(t, err)
			}
			require.Empty(t, got)
		})
	}
	e, idx := creationAuditFixture(t)
	got, err := attributedIndex(e, "main", "operator/uid/", map[string]*commonpb.Index{indexes.Canonical(idx.GetId()): idx})
	require.NoError(t, err)
	require.Equal(t, indexes.Canonical(idx.GetId()), got)
	e.Items[0].SerializedOrder = []byte{0xff}
	_, err = attributedIndex(e, "main", "operator/uid/", nil)
	require.ErrorContains(t, err, "decoding creation audit 2")
}

type creationAuditServer struct {
	servicepb.UnimplementedBucketServiceServer

	entry   *auditpb.AuditEntry
	mode    string
	calls   atomic.Uint32
	headers atomic.Uint32
}

// ListAuditEntries expects the idempotency-key prefix filter that
// filterIndexesByCreationKey now passes to avoid a full audit scan.
func (s *creationAuditServer) ListAuditEntries(req *servicepb.ListAuditEntriesRequest, stream grpc.ServerStreamingServer[auditpb.AuditEntry]) error {
	filters := []*commonpb.QueryFilter{req.GetOptions().GetFilter()}
	if union := req.GetOptions().GetFilter().GetOr(); union != nil {
		filters = union.GetFilters()
	}
	matched := false
	for _, query := range filters {
		filter := query.GetAudit()
		if filter == nil || filter.GetField() != commonpb.AuditField_AUDIT_FIELD_IDEMPOTENCY_KEY || filter.GetStringPrefix() == "" {
			return status.Error(codes.InvalidArgument, "expected idempotency-key prefix filter")
		}
		matched = matched || strings.HasPrefix(s.entry.GetIdempotency().GetKey(), filter.GetStringPrefix())
	}
	if s.mode == "disabled" {
		return status.Error(codes.FailedPrecondition, "AUDIT_DISABLED: idempotency_key")
	}
	if s.mode == "rebuilding" {
		return status.Error(codes.Unavailable, "INDEX_BUILDING: audit")
	}
	if !matched {
		return nil
	}
	if req.GetOptions().GetCursor() == "" {
		stream.SetTrailer(metadata.Pairs(cmdutil.NextCursorTrailerKey, "page2"))

		// The first page carries an explicit failed attempt under the prefix.
		return stream.Send(&auditpb.AuditEntry{
			Sequence: 1, Idempotency: s.entry.GetIdempotency(),
			Outcome: &auditpb.AuditEntry_Failure{Failure: &auditpb.AuditFailure{}},
		})
	}
	if s.mode == "stream error" {
		return status.Error(codes.Unavailable, "audit unavailable")
	}
	header := proto.Clone(s.entry).(*auditpb.AuditEntry)
	header.Items = nil
	if s.headers.Add(1) == 1 {
		if s.mode == "empty range with item logs" {
			header.GetSuccess().MinLogSequence = 0
			header.GetSuccess().MaxLogSequence = 0
		}
		switch s.mode {
		case "matching counts with missing or extra item":
			setUnexpectedCreationCount(header)
		case "header key":
			header.Idempotency = nil
		case "header outcome":
			header.Outcome = nil
		case "header sequence":
			header.Sequence = 0
		case "header empty count":
			header.OrderCount = 0
		case "header wrong count":
			header.OrderCount++
		case "header wrong ledger":
			header.Ledgers = []string{"other"}
		case "header timestamp":
			header.Timestamp = nil
		case "header zero timestamp":
			header.Timestamp = &commonpb.Timestamp{}
		case "header wrong prefix":
			header.Idempotency.Key = "different/uid/attempt"
		}
	}
	if s.mode == "repeated cursor" {
		stream.SetTrailer(metadata.Pairs(cmdutil.NextCursorTrailerKey, "page2"))
	}

	return stream.Send(header)
}
func (s *creationAuditServer) GetAuditEntry(_ context.Context, req *servicepb.GetAuditEntryRequest) (*auditpb.AuditEntry, error) {
	call := s.calls.Add(1)
	if s.mode == "get error" {
		return nil, status.Error(codes.Unavailable, "entry unavailable")
	}
	if req.GetSequence() != s.entry.GetSequence() {
		return nil, status.Error(codes.NotFound, "wrong sequence")
	}
	if s.mode == "header zero timestamp" && s.headers.Load() == 1 {
		entry := proto.CloneOf(s.entry)
		entry.Timestamp = &commonpb.Timestamp{}

		return entry, nil
	}

	if s.mode == "matching counts with missing or extra item" && call == 1 {
		entry := proto.CloneOf(s.entry)
		setUnexpectedCreationCount(entry)

		return entry, nil
	}
	if s.mode == "empty range with item logs" && call == 1 {
		entry := proto.CloneOf(s.entry)
		entry.GetSuccess().MinLogSequence = 0
		entry.GetSuccess().MaxLogSequence = 0

		return entry, nil
	}
	if strings.HasPrefix(s.mode, "incomplete ") && call == 1 {
		entry := proto.Clone(s.entry).(*auditpb.AuditEntry)
		item := entry.GetItems()[len(entry.GetItems())-1]
		switch s.mode {
		case "incomplete timestamp":
			entry.Timestamp = nil
		case "incomplete success range":
			entry.GetSuccess().MinLogSequence = 0
		case "incomplete item log reference":
			item.LogSequence = 0
		case "incomplete bytes":
			item.SerializedOrder = nil
		default:
			var order raftcmdpb.Order
			if err := order.UnmarshalVT(item.GetSerializedOrder()); err != nil {
				return nil, err
			}
			ledger := order.GetLedgerScoped()
			switch s.mode {
			case "incomplete ledger target":
				ledger.Ledger = ""
			case "incomplete ledger agreement":
				ledger.Ledger = "other"
			case "incomplete system operation":
				order.Type = &raftcmdpb.Order_SystemScoped{SystemScoped: &raftcmdpb.SystemScopedOrder{}}
			case "incomplete ledger operation":
				ledger.Payload = nil
			case "incomplete apply operation":
				ledger.GetApply().Data = nil
			case "incomplete index identity":
				ledger.GetApply().GetCreateIndex().Id = nil
			case "incomplete metadata index key":
				ledger.GetApply().GetCreateIndex().GetId().GetMetadata().Key = ""
			}
			var err error
			item.SerializedOrder, err = order.MarshalVT()
			if err != nil {
				return nil, err
			}
		}

		return entry, nil
	}

	return s.entry, nil
}
func setUnexpectedCreationCount(entry *auditpb.AuditEntry) {
	if entry.GetOrderCount() == 1 {
		entry.OrderCount = 2
	} else {
		entry.OrderCount = 1
	}
}

func TestCreationAuditPagination(t *testing.T) {
	t.Parallel()
	headerFailureModes := map[string]string{
		"header key":            "header is missing its idempotency key",
		"header outcome":        "header is missing its outcome",
		"header sequence":       "header is missing its sequence",
		"header empty count":    "header is missing order count or timestamp",
		"header wrong count":    "detail disagrees with its listed header",
		"header wrong ledger":   "detail disagrees with its listed header",
		"header timestamp":      "header is missing order count or timestamp",
		"header zero timestamp": "header is missing order count or timestamp",
		"header wrong prefix":   "header does not match the requested key prefixes",
	}
	modes := []string{"success", "stream error", "get error", "repeated cursor", "disabled", "rebuilding", "initial success", "initial disabled", "initial rebuilding", "empty range with item logs", "initial empty range with item logs", "matching counts with missing or extra item", "initial matching counts with missing or extra item", "registry zero creation date", "initial registry zero creation date"}
	for _, detail := range []string{"bytes", "ledger operation", "apply operation", "index identity", "metadata index key", "ledger target", "ledger agreement", "system operation", "timestamp", "success range", "item log reference"} {
		modes = append(modes, "incomplete "+detail, "initial incomplete "+detail)
	}
	for mode := range headerFailureModes {
		modes = append(modes, mode, "initial "+mode)
	}
	for _, mode := range modes {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			entry, idx := creationAuditFixture(t)
			initialPrefix := ""
			if strings.HasPrefix(mode, "initial ") {
				entry, idx = initialCreationAuditFixture(t)
				initialPrefix = "operator-ledger-create:uid:"
				mode = strings.TrimPrefix(mode, "initial ")
			}
			if mode == "incomplete metadata index key" {
				idx.Id = indexes.MetadataID(commonpb.TargetType_TARGET_TYPE_ACCOUNT, "color")
				items := entry.GetItems()
				item := items[len(items)-1]
				var order raftcmdpb.Order
				require.NoError(t, order.UnmarshalVT(item.GetSerializedOrder()))
				order.GetLedgerScoped().GetApply().GetCreateIndex().Id = idx.GetId()
				data, err := order.MarshalVT()
				require.NoError(t, err)
				item.SerializedOrder = data
			}
			listener, err := net.Listen("tcp4", "127.0.0.1:0")
			require.NoError(t, err)
			server := grpc.NewServer()
			fixture := &creationAuditServer{entry: entry, mode: mode}
			servicepb.RegisterBucketServiceServer(server, fixture)
			go func() { _ = server.Serve(listener) }() // Stop closes the listener.
			t.Cleanup(server.Stop)
			conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, conn.Close()) })
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			registryRow := idx
			if mode == "registry zero creation date" {
				registryRow = proto.CloneOf(idx)
				registryRow.CreatedAt = &commonpb.Timestamp{}
			}
			result, err := filterIndexesByCreationKey(ctx, servicepb.NewBucketServiceClient(conn), "main", "operator/uid/", initialPrefix, []*commonpb.Index{registryRow})
			if mode == "registry zero creation date" {
				require.ErrorContains(t, err, "current index has no creation date")
				require.Nil(t, result)
				require.Equal(t, uint32(1), fixture.calls.Load())
				result, err = filterIndexesByCreationKey(ctx, servicepb.NewBucketServiceClient(conn), "main", "operator/uid/", initialPrefix, []*commonpb.Index{idx})
				require.Equal(t, uint32(2), fixture.calls.Load())
				mode = "success"
			}
			if mode == "matching counts with missing or extra item" {
				require.ErrorContains(t, err, "incomplete order evidence")
				require.Nil(t, result)
				require.Equal(t, uint32(1), fixture.calls.Load())
				result, err = filterIndexesByCreationKey(ctx, servicepb.NewBucketServiceClient(conn), "main", "operator/uid/", initialPrefix, []*commonpb.Index{idx})
				require.Equal(t, uint32(2), fixture.calls.Load())
				mode = "success"
			}
			if mode == "empty range with item logs" {
				require.ErrorContains(t, err, "inconsistent no-log evidence")
				require.Nil(t, result)
				require.Equal(t, uint32(1), fixture.calls.Load())
				result, err = filterIndexesByCreationKey(ctx, servicepb.NewBucketServiceClient(conn), "main", "operator/uid/", initialPrefix, []*commonpb.Index{idx})
				require.Equal(t, uint32(2), fixture.calls.Load())
				mode = "success"
			}
			if expected, headerCase := headerFailureModes[mode]; headerCase {
				require.ErrorContains(t, err, expected)
				require.Nil(t, result)
				var detailCalls uint32
				if mode == "header wrong count" || mode == "header wrong ledger" {
					detailCalls = 1
				}
				require.Equal(t, detailCalls, fixture.calls.Load())
				result, err = filterIndexesByCreationKey(ctx, servicepb.NewBucketServiceClient(conn), "main", "operator/uid/", initialPrefix, []*commonpb.Index{idx})
				require.Equal(t, detailCalls+1, fixture.calls.Load())
				mode = "success"
			}
			if detail, incomplete := strings.CutPrefix(mode, "incomplete "); incomplete {
				switch detail {
				case "timestamp", "success range":
					require.ErrorContains(t, err, "detail disagrees with its listed header")
				case "item log reference":
					require.ErrorContains(t, err, "incomplete log evidence")
				case "bytes":
					require.ErrorContains(t, err, "incomplete order evidence")
				case "ledger agreement":
					require.ErrorContains(t, err, "ledger targets disagree with its orders")
				default:
					require.ErrorContains(t, err, "missing "+detail)
				}
				require.Nil(t, result)
				result, err = filterIndexesByCreationKey(ctx, servicepb.NewBucketServiceClient(conn), "main", "operator/uid/", initialPrefix, []*commonpb.Index{idx})
				require.Equal(t, uint32(2), fixture.calls.Load())
				mode = "success"
			}
			if mode != "success" {
				require.Error(t, err)
				require.Nil(t, result)

				return
			}
			require.NoError(t, err)
			require.Equal(t, []*commonpb.Index{idx}, result)
		})
	}
}
