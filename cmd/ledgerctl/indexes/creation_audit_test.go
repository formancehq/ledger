package indexes

import (
	"context"
	"net"
	"strings"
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

	entry    *auditpb.AuditEntry
	mode     string
	prefixes chan string
}

// ListAuditEntries expects the idempotency-key prefix filter that
// filterIndexesByCreationKeys passes this filter to avoid a full audit scan.
func (s *creationAuditServer) ListAuditEntries(req *servicepb.ListAuditEntriesRequest, stream grpc.ServerStreamingServer[auditpb.AuditEntry]) error {
	filter := req.GetOptions().GetFilter().GetAudit()
	if filter == nil || filter.GetField() != commonpb.AuditField_AUDIT_FIELD_IDEMPOTENCY_KEY || filter.GetStringPrefix() == "" {
		return status.Error(codes.InvalidArgument, "expected idempotency-key prefix filter")
	}
	if s.prefixes != nil {
		s.prefixes <- filter.GetStringPrefix()
	}
	if req.GetOptions().GetCursor() == "" {
		stream.SetTrailer(metadata.Pairs(cmdutil.NextCursorTrailerKey, "page2"))

		return stream.Send(&auditpb.AuditEntry{Sequence: 1})
	}
	if s.mode == "stream error" {
		return status.Error(codes.Unavailable, "audit unavailable")
	}
	if !strings.HasPrefix(s.entry.GetIdempotency().GetKey(), filter.GetStringPrefix()) {
		return nil
	}
	header := proto.Clone(s.entry).(*auditpb.AuditEntry)
	header.Items = nil
	if s.mode == "repeated cursor" {
		stream.SetTrailer(metadata.Pairs(cmdutil.NextCursorTrailerKey, "page2"))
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
func TestCreationAuditPagination(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"success", "stream error", "get error", "repeated cursor"} {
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
			result, err := filterIndexesByCreationKeys(ctx, servicepb.NewBucketServiceClient(conn), "main", "operator/uid/", "", []*commonpb.Index{idx})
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

func initialCreationAuditFixture(t *testing.T) (*auditpb.AuditEntry, []*commonpb.Index) {
	t.Helper()
	stamp := &commonpb.Timestamp{Data: 1234}
	ids := []*commonpb.IndexID{
		indexes.TxBuiltinID(commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_REFERENCE),
		indexes.TxBuiltinID(commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_TIMESTAMP),
	}
	orders := []*raftcmdpb.Order{
		{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{Ledger: "main", Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{CreateLedger: &raftcmdpb.CreateLedgerOrder{}}}}},
	}
	for _, id := range ids {
		orders = append(orders, &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{Ledger: "main", Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_CreateIndex{CreateIndex: &raftcmdpb.CreateIndexOrder{Id: id}}}}}}})
	}
	items := make([]*auditpb.AuditItem, 0, len(orders))
	for i, order := range orders {
		data, err := order.MarshalVT()
		require.NoError(t, err)
		items = append(items, &auditpb.AuditItem{OrderIndex: uint32(i), LogSequence: 8 + uint64(i), SerializedOrder: data})
	}

	return &auditpb.AuditEntry{Sequence: 4, Timestamp: stamp, Idempotency: &commonpb.Idempotency{Key: "operator-ledger-create:uid:1"}, OrderCount: uint32(len(orders)), Outcome: &auditpb.AuditEntry_Success{Success: &auditpb.AuditSuccess{MinLogSequence: 8, MaxLogSequence: 10}}, Items: items}, []*commonpb.Index{{Id: ids[0], CreatedAt: stamp}, {Id: ids[1], CreatedAt: stamp}}
}

func TestAttributedInitialIndexes(t *testing.T) {
	t.Parallel()
	prefix := "operator-ledger-create:uid:"
	currentMap := func(entries []*commonpb.Index) map[string]*commonpb.Index {
		current := make(map[string]*commonpb.Index)
		for _, entry := range entries {
			current[indexes.Canonical(entry.GetId())] = entry
		}

		return current
	}
	entry, entries := initialCreationAuditFixture(t)
	got, err := attributedInitialIndexes(entry, "main", prefix, currentMap(entries))
	require.NoError(t, err)
	require.ElementsMatch(t, []string{indexes.Canonical(entries[0].GetId()), indexes.Canonical(entries[1].GetId())}, got)

	cases := map[string]func(*auditpb.AuditEntry){
		"other UID":      func(e *auditpb.AuditEntry) { e.Idempotency.Key = "operator-ledger-create:other:1" },
		"failed":         func(e *auditpb.AuditEntry) { e.Outcome = &auditpb.AuditEntry_Failure{Failure: &auditpb.AuditFailure{}} },
		"replayed item":  func(e *auditpb.AuditEntry) { e.Items[1].LogSequence = 0 },
		"missing item":   func(e *auditpb.AuditEntry) { e.Items = e.GetItems()[:2] },
		"wrong position": func(e *auditpb.AuditEntry) { e.Items[1].OrderIndex = 0 },
		"wrong range":    func(e *auditpb.AuditEntry) { e.GetSuccess().MaxLogSequence = 11 },
		"wrong ledger": func(e *auditpb.AuditEntry) {
			changeCreationOrder(t, e.GetItems()[1], func(o *raftcmdpb.Order) { o.GetLedgerScoped().Ledger = "other" })
		},
		"missing create": func(e *auditpb.AuditEntry) { e.Items[0].SerializedOrder = nil },
		"other order":    func(e *auditpb.AuditEntry) { e.Items[1].SerializedOrder = e.GetItems()[0].GetSerializedOrder() },
		"duplicate":      func(e *auditpb.AuditEntry) { e.Items[2].SerializedOrder = e.GetItems()[1].GetSerializedOrder() },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e, rows := initialCreationAuditFixture(t)
			mutate(e)
			got, err := attributedInitialIndexes(e, "main", prefix, currentMap(rows))
			require.NoError(t, err)
			require.Empty(t, got)
		})
	}
	entry, entries = initialCreationAuditFixture(t)
	entries[0].CreatedAt = &commonpb.Timestamp{Data: 1235}
	got, err = attributedInitialIndexes(entry, "main", prefix, currentMap(entries))
	require.NoError(t, err)
	require.Equal(t, []string{indexes.Canonical(entries[1].GetId())}, got)
	entry.Items[1].SerializedOrder = []byte{0xff}
	_, err = attributedInitialIndexes(entry, "main", prefix, currentMap(entries))
	require.ErrorContains(t, err, "decoding initial creation audit")
}

func changeCreationOrder(t *testing.T, item *auditpb.AuditItem, change func(*raftcmdpb.Order)) {
	t.Helper()
	order := &raftcmdpb.Order{}
	require.NoError(t, order.UnmarshalVT(item.GetSerializedOrder()))
	change(order)
	data, err := order.MarshalVT()
	require.NoError(t, err)
	item.SerializedOrder = data
}

func TestInitialCreationAuditPagination(t *testing.T) {
	t.Parallel()
	entry, indexes := initialCreationAuditFixture(t)
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	servicepb.RegisterBucketServiceServer(server, &creationAuditServer{entry: entry})
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	got, err := filterIndexesByCreationKeys(ctx, servicepb.NewBucketServiceClient(conn), "main", "", "operator-ledger-create:uid:", indexes)
	require.NoError(t, err)
	require.Equal(t, indexes, got)
}

type combinedCreationAuditServer struct {
	servicepb.UnimplementedBucketServiceServer

	entries  []*auditpb.AuditEntry
	prefixes chan string
}

func (s *combinedCreationAuditServer) ListAuditEntries(req *servicepb.ListAuditEntriesRequest, stream grpc.ServerStreamingServer[auditpb.AuditEntry]) error {
	filter := req.GetOptions().GetFilter().GetAudit()
	if filter == nil || filter.GetField() != commonpb.AuditField_AUDIT_FIELD_IDEMPOTENCY_KEY || filter.GetStringPrefix() == "" {
		return status.Error(codes.InvalidArgument, "expected idempotency-key prefix filter")
	}
	s.prefixes <- filter.GetStringPrefix()
	for _, entry := range s.entries {
		if strings.HasPrefix(entry.GetIdempotency().GetKey(), filter.GetStringPrefix()) {
			header := proto.Clone(entry).(*auditpb.AuditEntry)
			header.Items = nil
			if err := stream.Send(header); err != nil {
				return err
			}
		}
	}

	return nil
}

func (s *combinedCreationAuditServer) GetAuditEntry(_ context.Context, req *servicepb.GetAuditEntryRequest) (*auditpb.AuditEntry, error) {
	for _, entry := range s.entries {
		if entry.GetSequence() == req.GetSequence() {
			return entry, nil
		}
	}

	return nil, status.Error(codes.NotFound, "entry not found")
}

func TestCombinedCreationAttribution(t *testing.T) {
	t.Parallel()
	initial, initialRows := initialCreationAuditFixture(t)
	singleton, singletonRow := creationAuditFixture(t)
	singleton.Sequence = 3
	singleton.Idempotency.Key = "ledger-operator/index/uid/attempt"
	singletonRow.CreatedAt = &commonpb.Timestamp{Data: 1235}
	singleton.Timestamp = singletonRow.GetCreatedAt()
	// The initial batch still owns the second index. The singleton batch
	// owns the first index after its later recreation.
	rows := []*commonpb.Index{singletonRow, initialRows[1]}
	prefixes := make(chan string, 2)
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	servicepb.RegisterBucketServiceServer(server, &combinedCreationAuditServer{entries: []*auditpb.AuditEntry{initial, singleton}, prefixes: prefixes})
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	got, err := filterIndexesByCreationKeys(ctx, servicepb.NewBucketServiceClient(conn), "main", "ledger-operator/index/uid/", "operator-ledger-create:uid:", rows)
	require.NoError(t, err)
	require.Equal(t, rows, got)
	require.Equal(t, "ledger-operator/index/uid/", <-prefixes)
	require.Equal(t, "operator-ledger-create:uid:", <-prefixes)
}
