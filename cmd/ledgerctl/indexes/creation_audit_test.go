package indexes

import (
	"context"
	"net"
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

	return &auditpb.AuditEntry{Sequence: 2, Timestamp: stamp, Idempotency: &commonpb.Idempotency{Key: "operator/uid/attempt"}, OrderCount: 1, Outcome: &auditpb.AuditEntry_Success{Success: &auditpb.AuditSuccess{MinLogSequence: 9, MaxLogSequence: 9}}, Items: []*auditpb.AuditItem{{SerializedOrder: data, LogSequence: 9}}}, &commonpb.Index{Id: id, CreatedAt: stamp}
}

func TestAttributedIndex(t *testing.T) {
	t.Parallel()
	cases := map[string]func(*auditpb.AuditEntry){
		"other UID":       func(e *auditpb.AuditEntry) { e.Idempotency.Key = "operator/other/attempt" },
		"failed":          func(e *auditpb.AuditEntry) { e.Outcome = &auditpb.AuditEntry_Failure{Failure: &auditpb.AuditFailure{}} },
		"replay":          func(e *auditpb.AuditEntry) { e.Items[0].LogSequence = 0 },
		"not fresh":       func(e *auditpb.AuditEntry) { e.GetSuccess().MinLogSequence = 10 },
		"range mismatch":  func(e *auditpb.AuditEntry) { e.GetSuccess().MaxLogSequence = 10 },
		"multiple orders": func(e *auditpb.AuditEntry) { e.OrderCount = 2 },
		"multiple items":  func(e *auditpb.AuditEntry) { e.Items = append(e.Items, e.GetItems()[0]) },
		"missing item":    func(e *auditpb.AuditEntry) { e.Items = nil },
		"wrong position":  func(e *auditpb.AuditEntry) { e.Items[0].OrderIndex = 1 },
		"replacement":     func(e *auditpb.AuditEntry) { e.Timestamp = &commonpb.Timestamp{Data: 1235} },
		"missing date":    func(e *auditpb.AuditEntry) { e.Timestamp = nil },
		"other ledger": func(e *auditpb.AuditEntry) {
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
			require.NoError(t, err)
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

	entry *auditpb.AuditEntry
	mode  string
}

// ListAuditEntries models a narrow lookup for the current index's creation
// timestamp, regardless of how many other attempts share its key prefix.
func (s *creationAuditServer) ListAuditEntries(req *servicepb.ListAuditEntriesRequest, stream grpc.ServerStreamingServer[auditpb.AuditEntry]) error {
	filter := req.GetOptions().GetFilter().GetAudit()
	if filter == nil || filter.GetField() != commonpb.AuditField_AUDIT_FIELD_TIMESTAMP || filter.GetUintCond().GetMin() != 1234 || filter.GetUintCond().GetMax() != 1234 || req.GetOptions().GetCursor() != "" {
		return status.Error(codes.InvalidArgument, "expected exact creation timestamp filter")
	}
	if s.mode == "stream error" {
		return status.Error(codes.Unavailable, "audit unavailable")
	}
	header := proto.Clone(s.entry).(*auditpb.AuditEntry)
	header.Items = nil
	if s.mode == "multiple matches" {
		stream.SetTrailer(metadata.Pairs(cmdutil.NextCursorTrailerKey, "page2"))
	}
	if s.mode == "multiple terminal matches" {
		if err := stream.Send(header); err != nil {
			return err
		}
	}

	return stream.Send(header)
}
func (s *creationAuditServer) GetAuditEntry(_ context.Context, req *servicepb.GetAuditEntryRequest) (*auditpb.AuditEntry, error) {
	if s.mode == "get error" {
		return nil, status.Error(codes.Unavailable, "entry unavailable")
	}
	if req.GetSequence() != s.entry.GetSequence() {
		return nil, status.Error(codes.NotFound, "wrong sequence")
	}

	return s.entry, nil
}
func TestCreationAuditTimestampLookup(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"success", "stream error", "get error", "multiple matches", "multiple terminal matches"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			entry, idx := creationAuditFixture(t)
			listener, err := net.Listen("tcp4", "127.0.0.1:0")
			require.NoError(t, err)
			server := grpc.NewServer()
			servicepb.RegisterBucketServiceServer(server, &creationAuditServer{entry: entry, mode: mode})
			go func() { _ = server.Serve(listener) }() // Stop closes the listener.
			t.Cleanup(server.Stop)
			conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, conn.Close()) })
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			result, err := filterIndexesByCreationKey(ctx, servicepb.NewBucketServiceClient(conn), "main", "operator/uid/", "", []*commonpb.Index{idx})
			if mode != "success" {
				require.Error(t, err)
				require.Nil(t, result)
				if mode == "multiple terminal matches" {
					require.ErrorContains(t, err, "creation timestamp matched multiple audit entries")
				}

				return
			}
			require.NoError(t, err)
			require.Equal(t, []*commonpb.Index{idx}, result)
		})
	}
}

func initialCreationAuditFixture(t *testing.T) (*auditpb.AuditEntry, []*commonpb.Index) {
	t.Helper()
	ids := []*commonpb.Index{
		{Id: indexes.TxBuiltinID(commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_REFERENCE), CreatedAt: &commonpb.Timestamp{Data: 1234}},
		{Id: indexes.TxBuiltinID(commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_TIMESTAMP), CreatedAt: &commonpb.Timestamp{Data: 1234}},
	}
	orders := []*raftcmdpb.Order{
		{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{Ledger: "main", Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{CreateLedger: &raftcmdpb.CreateLedgerOrder{}}}}},
	}
	for _, idx := range ids {
		orders = append(orders, &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{Ledger: "main", Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_CreateIndex{CreateIndex: &raftcmdpb.CreateIndexOrder{Id: idx.GetId()}}}}}}})
	}
	entry := &auditpb.AuditEntry{Sequence: 4, Timestamp: &commonpb.Timestamp{Data: 1234}, Idempotency: &commonpb.Idempotency{Key: "operator-ledger-create:uid:1"}, OrderCount: 3, Outcome: &auditpb.AuditEntry_Success{Success: &auditpb.AuditSuccess{MinLogSequence: 8, MaxLogSequence: 10}}}
	for i, order := range orders {
		data, err := order.MarshalVT()
		require.NoError(t, err)
		entry.Items = append(entry.Items, &auditpb.AuditItem{OrderIndex: uint32(i), LogSequence: uint64(8 + i), SerializedOrder: data})
	}

	return entry, ids
}

func TestAttributedInitialIndexes(t *testing.T) {
	t.Parallel()
	entry, ids := initialCreationAuditFixture(t)
	current := map[string]*commonpb.Index{}
	for _, idx := range ids {
		current[indexes.Canonical(idx.GetId())] = idx
	}
	got, err := attributedInitialIndexes(entry, "main", "operator-ledger-create:uid:", current)
	require.NoError(t, err)
	require.Equal(t, map[string]bool{indexes.Canonical(ids[0].GetId()): true, indexes.Canonical(ids[1].GetId()): true}, got)
	cases := map[string]func(*auditpb.AuditEntry){
		"other UID":      func(e *auditpb.AuditEntry) { e.Idempotency.Key = "operator-ledger-create:other:1" },
		"failure":        func(e *auditpb.AuditEntry) { e.Outcome = &auditpb.AuditEntry_Failure{Failure: &auditpb.AuditFailure{}} },
		"replay":         func(e *auditpb.AuditEntry) { e.Items[1].LogSequence = 0 },
		"missing create": func(e *auditpb.AuditEntry) { e.Items[0].SerializedOrder = nil },
		"wrong ledger": func(e *auditpb.AuditEntry) {
			order := &raftcmdpb.Order{}
			require.NoError(t, order.UnmarshalVT(e.GetItems()[1].GetSerializedOrder()))
			order.GetLedgerScoped().Ledger = "other"
			var err error
			e.Items[1].SerializedOrder, err = order.MarshalVT()
			require.NoError(t, err)
		},
		"other order": func(e *auditpb.AuditEntry) { e.Items[1].SerializedOrder = e.GetItems()[0].GetSerializedOrder() },
		"duplicate":   func(e *auditpb.AuditEntry) { e.Items[2].SerializedOrder = e.GetItems()[1].GetSerializedOrder() },
		"replacement": func(e *auditpb.AuditEntry) { e.Timestamp.Data = 1235 },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e, _ := initialCreationAuditFixture(t)
			mutate(e)
			got, err := attributedInitialIndexes(e, "main", "operator-ledger-create:uid:", current)

			require.NoError(t, err)
			require.Empty(t, got)
		})
	}
	short, _ := initialCreationAuditFixture(t)
	short.Items = short.GetItems()[:2]
	_, err = attributedInitialIndexes(short, "main", "operator-ledger-create:uid:", current)
	require.ErrorContains(t, err, "incomplete initial creation audit")
}

func TestInitialCreationAuditTimestampLookup(t *testing.T) {
	t.Parallel()
	entry, current := initialCreationAuditFixture(t)
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	servicepb.RegisterBucketServiceServer(server, &creationAuditServer{entry: entry})
	go func() { _ = server.Serve(listener) }() // Stop closes the listener.
	t.Cleanup(server.Stop)
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	result, err := filterIndexesByCreationKey(t.Context(), servicepb.NewBucketServiceClient(conn), "main", "operator/index/uid/", "operator-ledger-create:uid:", current)
	require.NoError(t, err)
	require.Equal(t, current, result)
}
