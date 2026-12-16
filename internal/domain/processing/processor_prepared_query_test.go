package processing

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// TestProcessCreatePreparedQuery_TreatsNotFoundAsMiss pins the contract the
// pre-refactor WriteSet.GetPreparedQuery enforced inline ("Treat a cache miss
// as 'doesn't exist'"): a fresh prepared-query creation against a populated
// ledger must succeed even though Scope.PreparedQueries().Get returns
// (nil, domain.ErrNotFound) — that's the documented Accessor contract.
//
// The legacy helper silently normalised ErrNotFound → (nil, nil) so the
// processor's `if err != nil` branch never fired. With the generic accessor
// surfacing ErrNotFound unchanged, the lookup helper inside
// processor_prepared_query.go is responsible for the same normalisation;
// this test catches a regression if that helper goes away.
func TestProcessCreatePreparedQuery_TreatsNotFoundAsMiss(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockStore := NewMockScope(ctrl)
	expectGetLedger(mockStore, domain.LedgerKey{Name: "test-ledger"}, (&commonpb.LedgerInfo{Name: "test-ledger"}).AsReader(), nil)

	pq := setupPreparedQueriesStub(mockStore)
	pq.onGet(func(_ domain.PreparedQueryKey) (commonpb.PreparedQueryReader, error) {
		return nil, domain.ErrNotFound
	})

	order := &raftcmdpb.CreatePreparedQueryOrder{
		Query: &commonpb.PreparedQuery{Name: "q1", Target: commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS},
	}

	payload, derr := processCreatePreparedQuery("test-ledger", order, &Context{Scope: mockStore})
	require.Nil(t, derr, "create on an empty cache slot must succeed — ErrNotFound is the documented miss signal, not a storage failure")
	require.NotNil(t, payload)
	require.Equal(t, "q1", payload.GetCreatedPreparedQuery().GetQuery().GetName())
}

// TestProcessUpdatePreparedQuery_NotFoundReturnsTypedError pins the opposite
// direction: a target-absent update must surface ErrPreparedQueryNotFound
// (not the raw ErrNotFound or an ErrStorageOperation wrap), matching the
// pre-refactor behaviour callers rely on.
func TestProcessUpdatePreparedQuery_NotFoundReturnsTypedError(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockStore := NewMockScope(ctrl)
	expectGetLedger(mockStore, domain.LedgerKey{Name: "test-ledger"}, (&commonpb.LedgerInfo{Name: "test-ledger"}).AsReader(), nil)

	pq := setupPreparedQueriesStub(mockStore)
	pq.onGet(func(_ domain.PreparedQueryKey) (commonpb.PreparedQueryReader, error) {
		return nil, domain.ErrNotFound
	})

	order := &raftcmdpb.UpdatePreparedQueryOrder{Name: "missing"}
	_, derr := processUpdatePreparedQuery("test-ledger", order, &Context{Scope: mockStore})
	require.NotNil(t, derr)

	var notFound *domain.ErrPreparedQueryNotFound
	require.ErrorAs(t, derr, &notFound, "update on a missing PQ must surface ErrPreparedQueryNotFound, not ErrStorageOperation")
}

// TestProcessUpdatePreparedQuery_RejectsFilterInvalidForRequestedTarget pins the
// EN-1504 guarantee that an update validates its new filter against the
// requested target. Here the query targets ACCOUNTS, and the
// update tries to submit a transaction-only `reference` condition.
func TestProcessUpdatePreparedQuery_RejectsFilterInvalidForRequestedTarget(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockStore := NewMockScope(ctrl)
	expectGetLedger(mockStore, domain.LedgerKey{Name: "test-ledger"}, (&commonpb.LedgerInfo{Name: "test-ledger"}).AsReader(), nil)

	pq := setupPreparedQueriesStub(mockStore)
	pq.onGet(func(_ domain.PreparedQueryKey) (commonpb.PreparedQueryReader, error) {
		return (&commonpb.PreparedQuery{
			Name:   "q1",
			Target: commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS,
		}).AsReader(), nil
	})
	pq.onPut(func(domain.PreparedQueryKey, *commonpb.PreparedQuery) {
		t.Fatal("Put must not be called when the new filter is invalid for the requested target")
	})

	newFilter := &commonpb.QueryFilter{}
	require.NoError(t, json.Unmarshal([]byte(`{"$match":{"reference":"r"}}`), newFilter))

	order := &raftcmdpb.UpdatePreparedQueryOrder{Name: "q1", Filter: newFilter, Target: commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS}
	_, derr := processUpdatePreparedQuery("test-ledger", order, &Context{Scope: mockStore})
	require.NotNil(t, derr, "a transaction-only condition must be rejected on an ACCOUNTS prepared query")

	var compilation *domain.ErrFilterCompilation
	require.ErrorAs(t, derr, &compilation)
	require.Contains(t, derr.Error(), "accounts")
}

// TestProcessUpdatePreparedQuery_NilFilterClears pins the Apply/gRPC contract:
// nil explicitly replaces the stored filter with the match-all definition.
func TestProcessUpdatePreparedQuery_NilFilterClears(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockStore := NewMockScope(ctrl)
	expectGetLedger(mockStore, domain.LedgerKey{Name: "test-ledger"}, (&commonpb.LedgerInfo{Name: "test-ledger"}).AsReader(), nil)

	previousFilter := &commonpb.QueryFilter{}
	require.NoError(t, json.Unmarshal([]byte(`{"$exists":{"metadata":"x"}}`), previousFilter))

	pq := setupPreparedQueriesStub(mockStore)
	pq.onGet(func(_ domain.PreparedQueryKey) (commonpb.PreparedQueryReader, error) {
		return (&commonpb.PreparedQuery{
			Name:   "q1",
			Target: commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS,
			Filter: previousFilter,
		}).AsReader(), nil
	})
	pq.onPut(func(key domain.PreparedQueryKey, query *commonpb.PreparedQuery) {
		require.Equal(t, domain.PreparedQueryKey{LedgerName: "test-ledger", Name: "q1"}, key)
		require.Nil(t, query.GetFilter())
	})

	order := &raftcmdpb.UpdatePreparedQueryOrder{Name: "q1", Target: commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS} // Filter left nil
	payload, derr := processUpdatePreparedQuery("test-ledger", order, &Context{Scope: mockStore})
	require.Nil(t, derr)
	require.Equal(t, previousFilter, payload.GetUpdatedPreparedQuery().GetPreviousFilter())
	require.Nil(t, payload.GetUpdatedPreparedQuery().GetNewFilter())
}

func TestProcessUpdatePreparedQuery_ChangesTargetAtomically(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	mockStore := NewMockScope(ctrl)
	expectGetLedger(mockStore, domain.LedgerKey{Name: "test-ledger"}, (&commonpb.LedgerInfo{Name: "test-ledger"}).AsReader(), nil)
	previous := &commonpb.PreparedQuery{Name: "q1", Target: commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS}
	pq := setupPreparedQueriesStub(mockStore)
	pq.onGet(func(_ domain.PreparedQueryKey) (commonpb.PreparedQueryReader, error) {
		return previous.AsReader(), nil
	})
	filter, err := commonpb.DecodeQueryFilterJSON([]byte(`{"$match":{"id":7}}`), commonpb.QueryTarget_QUERY_TARGET_LOGS)
	require.NoError(t, err)
	pq.onPut(func(_ domain.PreparedQueryKey, updated *commonpb.PreparedQuery) {
		require.Equal(t, commonpb.QueryTarget_QUERY_TARGET_LOGS, updated.GetTarget())
		require.True(t, filter.EqualVT(updated.GetFilter()))
	})
	target := commonpb.QueryTarget_QUERY_TARGET_LOGS
	order := &raftcmdpb.UpdatePreparedQueryOrder{Name: "q1", Target: target, Filter: filter}
	payload, derr := processUpdatePreparedQuery("test-ledger", order, &Context{Scope: mockStore})
	require.Nil(t, derr)
	log := payload.GetUpdatedPreparedQuery()
	require.NotNil(t, log.PreviousTarget)
	require.NotNil(t, log.NewTarget)
	require.Equal(t, commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS, log.GetPreviousTarget())
	require.Equal(t, commonpb.QueryTarget_QUERY_TARGET_LOGS, log.GetNewTarget())
	require.Equal(t, commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS, previous.GetTarget(), "stored reader must remain immutable")
}

// TestProcessUpdatePreparedQuery_RejectsNonExecutableStoredTarget covers a
// legacy escape hatch: CLI/gRPC creation used to accept non-executable targets
// (e.g. AUDIT) before EN-1504, so such a query can already sit in storage. An
// update must not write its filter back — ExecutePreparedQuery cannot hydrate
// AUDIT — so the stored-target executability gate fires before condition
// validity is ever evaluated. Delete stays allowed; only the rewrite is blocked.
// (LOGS is executable as of EN-1503, so it no longer belongs in this class —
// AUDIT is the remaining non-executable target.)
func TestProcessUpdatePreparedQuery_RejectsNonExecutableStoredTarget(t *testing.T) {
	t.Parallel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockStore := NewMockScope(ctrl)
	expectGetLedger(mockStore, domain.LedgerKey{Name: "test-ledger"}, (&commonpb.LedgerInfo{Name: "test-ledger"}).AsReader(), nil)

	pq := setupPreparedQueriesStub(mockStore)
	pq.onGet(func(_ domain.PreparedQueryKey) (commonpb.PreparedQueryReader, error) {
		return (&commonpb.PreparedQuery{
			Name:   "legacy-audit",
			Target: commonpb.QueryTarget_QUERY_TARGET_AUDIT,
		}).AsReader(), nil
	})
	pq.onPut(func(domain.PreparedQueryKey, *commonpb.PreparedQuery) {
		t.Fatal("Put must not be called when the stored target is not executable")
	})

	// The stored-target executability gate fires before condition validity is
	// even evaluated, so the filter's own validity is irrelevant here — any
	// structurally decodable filter must be rejected on the non-executable
	// stored target.
	newFilter := &commonpb.QueryFilter{}
	require.NoError(t, json.Unmarshal([]byte(`{"$exists":{"metadata":"x"}}`), newFilter))

	order := &raftcmdpb.UpdatePreparedQueryOrder{Name: "legacy-audit", Filter: newFilter, Target: commonpb.QueryTarget_QUERY_TARGET_AUDIT}
	_, derr := processUpdatePreparedQuery("test-ledger", order, &Context{Scope: mockStore})
	require.NotNil(t, derr)
	require.ErrorIs(t, derr, domain.ErrPreparedQueryTargetUnsupported)
}
