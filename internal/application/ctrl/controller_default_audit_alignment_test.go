package ctrl

import (
	"context"
	"errors"
	"path/filepath"
	"strconv"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/application/indexbuilder"
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

type testCloseFunc func() error

func (f testCloseFunc) Close() error { return f() }

func TestJoinedCloserClosesEverySnapshotAndJoinsErrors(t *testing.T) {
	t.Parallel()

	wantErr := errors.New("close failure")
	closed := 0
	err := (joinedCloser{
		testCloseFunc(func() error {
			closed++

			return wantErr
		}),
		testCloseFunc(func() error {
			closed++

			return nil
		}),
	}).Close()

	require.Equal(t, 2, closed)
	require.ErrorIs(t, err, wantErr)
}

func TestListAuditEntriesRejectsMainSnapshotBehindReadBarrier(t *testing.T) {
	t.Parallel()

	ctrl, _ := newAuditAlignmentController(t, 12, 1)
	ctx := query.WithReadBarrierHorizon(context.Background(), 13)

	_, err := ctrl.listAuditEntriesFrom(ctx, ctrl.store, ctrl.readStore, 10, 0, nil, false)
	require.EqualError(t, err, "main-store snapshot applied index 12 is behind ReadIndex horizon 13")
}

func TestListAuditEntriesFrozenProjectionMustCoverMainCheckpoint(t *testing.T) {
	t.Parallel()

	ctrl, rs := newAuditAlignmentController(t, 12, 1)
	batch := rs.NewBatch()
	require.NoError(t, rs.WriteAuditProgress(batch, 1))
	require.NoError(t, rs.WriteAuditRaftProgress(batch, 11))
	require.NoError(t, batch.Commit())

	checkpointDir := filepath.Join(t.TempDir(), "readindex")
	require.NoError(t, rs.CreateCheckpoint(checkpointDir))
	frozen, err := readstore.OpenReadOnly(checkpointDir, logging.NopZap())
	require.NoError(t, err)
	defer func() { _ = frozen.Close() }()

	_, err = ctrl.listAuditEntriesFrom(
		context.Background(), ctrl.store, frozen, 10, 0, auditLedgerFilter("main"), false,
	)
	require.ErrorContains(t, err, "audit checkpoint")
}

func newAuditAlignmentController(t *testing.T, appliedIndex uint64, sequences ...uint64) (*DefaultController, *readstore.Store) {
	t.Helper()

	logger := logging.NopZap()
	meter := noop.NewMeterProvider().Meter("test")
	store, err := dal.NewStore(t.TempDir(), logger, meter, dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })

	batch := store.OpenWriteSession()
	for _, sequence := range sequences {
		key := dal.NewKeyBuilder().PutDefaultBucketZonePrefix(dal.BucketZoneHistory, dal.SubHistoryAudit).PutUint64(sequence).Build()
		require.NoError(t, batch.SetProto(key, &auditpb.AuditEntry{
			Sequence: sequence,
			Outcome:  &auditpb.AuditEntry_Success{Success: &auditpb.AuditSuccess{}},
			Ledgers:  []string{"main"},
		}))
	}
	require.NoError(t, state.SetAppliedIndex(batch, appliedIndex))
	require.NoError(t, batch.Commit())

	rs, err := readstore.New(t.TempDir(), logger, readstore.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = rs.Close() })

	return NewDefaultController(nil, store, logger, attributes.New(), rs, nil, meter, nil), rs
}

func auditSequenceFilter(minimum uint64) *commonpb.QueryFilter {
	return &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Audit{Audit: &commonpb.AuditCondition{
		Field: commonpb.AuditField_AUDIT_FIELD_SEQUENCE,
		Condition: &commonpb.AuditCondition_UintCond{UintCond: &commonpb.UintCondition{
			Min: &minimum,
		}},
	}}}
}

func auditLedgerFilter(ledger string) *commonpb.QueryFilter {
	return &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Audit{Audit: &commonpb.AuditCondition{
		Field: commonpb.AuditField_AUDIT_FIELD_LEDGER,
		Condition: &commonpb.AuditCondition_StringCond{StringCond: &commonpb.StringCondition{
			Value: &commonpb.StringCondition_Hardcoded{Hardcoded: ledger},
		}},
	}}}
}

func collectAuditSequences(t *testing.T, c cursor.Cursor[*auditpb.AuditEntryView]) []uint64 {
	t.Helper()

	entries, err := cursor.Collect(c)
	require.NoError(t, err)
	sequences := make([]uint64, len(entries))
	for index, entry := range entries {
		sequences[index] = entry.GetSequence()
	}

	return sequences
}

func TestListAuditEntriesOnlyWaitsWhenFilterUsesAuditProjection(t *testing.T) {
	t.Parallel()

	ctrl, rs := newAuditAlignmentController(t, 12, 1, 2)
	rs.SetAuditProjectionState(true)
	_, err := ctrl.listAuditEntriesFrom(context.Background(), ctrl.store, ctrl.readStore, 10, 0, &commonpb.QueryFilter{}, false)
	require.Equal(t, codes.InvalidArgument, status.Code(err),
		"malformed filters must be validated before projection readiness")

	for name, filter := range map[string]*commonpb.QueryFilter{
		"unfiltered":    nil,
		"sequence-only": auditSequenceFilter(2),
	} {
		t.Run(name, func(t *testing.T) {
			c, err := ctrl.listAuditEntriesFrom(context.Background(), ctrl.store, ctrl.readStore, 10, 0, filter, false)
			require.NoError(t, err, "a query independent of the rebuilding projection must remain available")
			got := collectAuditSequences(t, c)
			if filter == nil {
				require.Equal(t, []uint64{1, 2}, got)
			} else {
				require.Equal(t, []uint64{2}, got)
			}
		})
	}

	_, err = ctrl.listAuditEntriesFrom(context.Background(), ctrl.store, ctrl.readStore, 10, 0, auditLedgerFilter("main"), false)
	var rebuilding *domain.ErrIndexBuilding
	require.ErrorAs(t, err, &rebuilding)
	require.Equal(t, "audit (rebuilding)", rebuilding.Index)
	require.Equal(t, domain.ErrReasonIndexBuilding, rebuilding.Reason())
	require.Equal(t, domain.KindUnavailable, rebuilding.Kind(),
		"a rebuilding projection remains retryable")
}

func TestListAuditEntriesEmptyOrDoesNotDependOnAuditProjection(t *testing.T) {
	t.Parallel()

	emptyOr := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Or{Or: &commonpb.OrFilter{}}}
	ctrl, rs := newAuditAlignmentController(t, 12, 1, 2)
	rs.SetAuditProjectionState(true)

	c, err := ctrl.listAuditEntriesFrom(t.Context(), ctrl.store, ctrl.readStore, 10, 0, emptyOr, false)
	require.NoError(t, err)
	require.Empty(t, collectAuditSequences(t, c),
		"OR() is an empty set and must not wait for an index it never reads")
}

func TestListAuditEntriesIndexedFilterHonorsCancellation(t *testing.T) {
	t.Parallel()

	ctrl, _ := newAuditAlignmentController(t, 12, 1)
	ctx, cancel := context.WithCancel(query.WithReadBarrierHorizon(context.Background(), 12))
	cancel()

	_, err := ctrl.listAuditEntriesFrom(ctx, ctrl.store, ctrl.readStore, 10, 0, auditLedgerFilter("main"), false)
	require.ErrorIs(t, err, context.Canceled,
		"an unavailable required projection must not silently return an incomplete result")
}

func TestListAuditEntriesMapsConcurrentProjectionFailureToUnavailable(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		ctrl, rs := newAuditAlignmentController(t, 12, 1)
		errCh := make(chan error, 1)
		go func() {
			_, err := ctrl.listAuditEntriesFrom(t.Context(), ctrl.store, ctrl.readStore, 10, 0, auditLedgerFilter("main"), false)
			errCh <- err
		}()

		// Wait returns only once the read is parked on the projection wait.
		synctest.Wait()
		require.Empty(t, errCh, "the indexed read must wait while the projection certificate is behind")
		rs.SetAuditProjectionFailed()

		synctest.Wait()
		var err error
		select {
		case err = <-errCh:
		default:
			t.Fatal("the parked read must return once the projection fails")
		}
		var rebuilding *domain.ErrIndexBuilding
		require.ErrorAs(t, err, &rebuilding)
		require.Equal(t, "audit (rebuilding)", rebuilding.Index)
		require.Equal(t, domain.ErrReasonIndexBuilding, rebuilding.Reason())
		require.Equal(t, domain.KindUnavailable, rebuilding.Kind(),
			"a projection failure racing the wait must keep the retryable rebuilding contract")
	})
}

func TestListAuditEntriesUsesAlignedAuditSnapshotAndMainHorizon(t *testing.T) {
	t.Parallel()

	ctrl, rs := newAuditAlignmentController(t, 12, 1)
	batch := rs.NewBatch()
	kb := dal.NewKeyBuilder()
	require.NoError(t, batch.SetBytes(readstore.AuditIndexStringKey(kb, readstore.AuditFieldLedger, "main", 1), nil))
	// This row is ahead of the fixed main snapshot and must be horizon-trimmed.
	require.NoError(t, batch.SetBytes(readstore.AuditIndexStringKey(kb, readstore.AuditFieldLedger, "main", 2), nil))
	require.NoError(t, rs.WriteAuditProgress(batch, 2))
	require.NoError(t, rs.WriteAuditRaftProgress(batch, 12))
	require.NoError(t, batch.Commit())

	ctx := query.WithReadBarrierHorizon(context.Background(), 12)
	c, err := ctrl.listAuditEntriesFrom(ctx, ctrl.store, ctrl.readStore, 10, 0, auditLedgerFilter("main"), false)
	require.NoError(t, err)
	require.Equal(t, []uint64{1}, collectAuditSequences(t, c),
		"audit candidates ahead of H must be trimmed before main-store materialization")
}

func TestListAuditEntriesAcceptsCoveredOrAbsentReadBarrier(t *testing.T) {
	t.Parallel()
	for _, barrier := range []uint64{0, 11, 12} {
		t.Run(strconv.FormatUint(barrier, 10), func(t *testing.T) {
			t.Parallel()
			ctrl, _ := newAuditAlignmentController(t, 12, 1)
			ctx := t.Context()
			if barrier != 0 {
				ctx = query.WithReadBarrierHorizon(ctx, barrier)
			}
			cursor, err := ctrl.listAuditEntriesFrom(ctx, ctrl.store, ctrl.readStore, 10, 0, nil, false)
			require.NoError(t, err)
			require.Equal(t, []uint64{1}, collectAuditSequences(t, cursor))
		})
	}
}

func TestRegisteredAuditFieldsUsePinnedRegistryAndPeerState(t *testing.T) {
	t.Parallel()
	c, rs := newAuditAlignmentController(t, 12, 1)

	require.NoError(t, indexbuilder.CatchUpAuditSearch(t.Context(), c.store, rs, c.attrs.Index, 0))
	filter := auditLedgerFilter("main")
	_, err := c.listAuditEntriesFrom(t.Context(), c.store, c.readStore, 10, 0, filter, false)
	require.ErrorAs(t, err, new(*domain.ErrIndexNotFound))
	for _, primaryFilter := range []*commonpb.QueryFilter{nil, auditSequenceFilter(1)} {
		cur, err := c.listAuditEntriesFrom(t.Context(), c.store, c.readStore, 10, 0, primaryFilter, false)
		require.NoError(t, err)
		require.Equal(t, []uint64{1}, collectAuditSequences(t, cur))
	}

	id := indexes.AuditID(commonpb.AuditField_AUDIT_FIELD_LEDGER)
	batch := c.store.OpenWriteSession()
	_, err = c.attrs.Index.Set(batch, indexes.KeyFor("", id).Bytes(), &commonpb.Index{
		Id: id, CreatedAt: &commonpb.Timestamp{Data: 42}, ForwardEncodingVersion: 1,
	})
	require.NoError(t, err)
	require.NoError(t, batch.Commit())
	_, err = c.listAuditEntriesFrom(t.Context(), c.store, c.readStore, 10, 0, filter, false)
	require.ErrorAs(t, err, new(*domain.ErrIndexBuilding))
	require.NoError(t, indexbuilder.CatchUpAuditSearch(t.Context(), c.store, rs, c.attrs.Index, 0))
	cur, err := c.listAuditEntriesFrom(t.Context(), c.store, c.readStore, 10, 0, filter, false)
	require.NoError(t, err)
	require.Equal(t, []uint64{1}, collectAuditSequences(t, cur))

	peerBatch := rs.NewBatch()
	require.NoError(t, readstore.WriteAuditFieldState(peerBatch, readstore.AuditFieldLedger, readstore.AuditFieldState{
		CreatedAt: 41, Sequence: 1, AppliedIndex: 12,
	}))
	require.NoError(t, peerBatch.Commit())
	_, err = c.listAuditEntriesFrom(t.Context(), c.store, c.readStore, 10, 0, filter, false)
	require.ErrorAs(t, err, new(*domain.ErrIndexBuilding), "a certificate from another incarnation cannot authorize this field")
}

func TestAuditMissingNumericReferencesRejectEmptyRanges(t *testing.T) {
	t.Parallel()
	for _, field := range []commonpb.AuditField{
		commonpb.AuditField_AUDIT_FIELD_LOG_SEQUENCE,
		commonpb.AuditField_AUDIT_FIELD_PROPOSAL_ID,
		commonpb.AuditField_AUDIT_FIELD_TIMESTAMP,
	} {
		t.Run(field.String(), func(t *testing.T) {
			t.Parallel()
			c, rs := newAuditAlignmentController(t, 12, 1)

			require.NoError(t, indexbuilder.CatchUpAuditSearch(t.Context(), c.store, rs, c.attrs.Index, 0))
			dir := filepath.Join(t.TempDir(), "readindex")
			require.NoError(t, rs.CreateCheckpoint(dir))
			frozen, err := readstore.OpenReadOnly(dir, logging.NopZap())
			require.NoError(t, err)
			defer func() { require.NoError(t, frozen.Close()) }()
			zero := uint64(0)
			empty := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Audit{Audit: &commonpb.AuditCondition{
				Field: field, Condition: &commonpb.AuditCondition_UintCond{UintCond: &commonpb.UintCondition{Max: &zero, MaxExclusive: true}},
			}}}
			or := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Or{Or: &commonpb.OrFilter{Filters: []*commonpb.QueryFilter{empty, auditLedgerFilter("main")}}}}
			and := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_And{And: &commonpb.AndFilter{Filters: []*commonpb.QueryFilter{empty, auditSequenceFilter(1)}}}}
			for _, store := range []*readstore.Store{rs, frozen} {
				for _, filter := range []*commonpb.QueryFilter{empty, or, and} {
					_, err := c.listAuditEntriesFrom(t.Context(), c.store, store, 10, 0, filter, false)
					require.ErrorAs(t, err, new(*domain.ErrIndexNotFound))
				}
			}
		})
	}
}

func TestAuditIndexStatusReadsLocalStateWithoutSynthesizingVersions(t *testing.T) {
	t.Parallel()
	ctrl, rs := newAuditAlignmentController(t, 12, 1)
	id := indexes.AuditID(commonpb.AuditField_AUDIT_FIELD_LEDGER)
	batch := ctrl.store.OpenWriteSession()
	_, err := ctrl.attrs.Index.Set(batch, indexes.KeyFor("", id).Bytes(), &commonpb.Index{
		Id: id, CreatedAt: &commonpb.Timestamp{Data: 42}, ForwardEncodingVersion: 1,
	})
	require.NoError(t, err)
	require.NoError(t, batch.Commit())

	request := &servicepb.GetIndexEntryStatusRequest{Id: id}
	entry, err := ctrl.GetIndexEntryStatus(t.Context(), request)
	require.NoError(t, err)
	require.NotNil(t, entry.GetAuditStatus())
	require.Nil(t, entry.GetAuditStatus().GetCreatedAt())

	peer := rs.NewBatch()
	require.NoError(t, readstore.WriteAuditFieldState(peer, readstore.AuditFieldLedger, readstore.AuditFieldState{
		CreatedAt: 41, Sequence: 7, AppliedIndex: 11,
	}))
	require.NoError(t, peer.Commit())

	single, err := ctrl.GetIndexEntryStatus(t.Context(), request)
	require.NoError(t, err)
	aggregate, err := ctrl.GetIndexStatus(t.Context(), &servicepb.GetIndexStatusRequest{})
	require.NoError(t, err)
	require.Len(t, aggregate.GetIndexes(), 1)
	for _, entry := range []*servicepb.IndexEntry{single, aggregate.GetIndexes()[0]} {
		require.EqualValues(t, 42, entry.GetIndex().GetCreatedAt().GetData())
		require.EqualValues(t, 41, entry.GetAuditStatus().GetCreatedAt().GetData())
		require.EqualValues(t, 7, entry.GetAuditStatus().GetSequence())
		require.EqualValues(t, 11, entry.GetAuditStatus().GetAppliedIndex())
		require.Zero(t, entry.GetCursor())
		require.Zero(t, entry.GetCurrentVersion())
		require.Zero(t, entry.GetPendingVersion())
	}
}
