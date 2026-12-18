package state

import (
	"context"
	"encoding/hex"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestScope_DeclaredAccessAndRejectedAccess(t *testing.T) {
	t.Parallel()

	fsm, _, _ := newTestMachine(t)
	key := domain.LedgerKey{Name: "declared"}
	id, _ := attributes.MakeKey(key.Bytes())
	fsm.writeSet.Reset(&commonpb.Timestamp{Data: 1})
	factory := NewScopeFactory(fsm.writeSet, &raftcmdpb.ExecutionPlan{
		Attributes: []*raftcmdpb.AttributeCoverage{declareTestPlan(id, dal.SubAttrLedger)},
	}, fsm.logger, fsm.preloadMissCounter, 42)
	scope, err := factory.NewScope([]byte{1})
	require.NoError(t, err)
	info := &commonpb.LedgerInfo{Id: 7, Name: key.Name}
	scope.Ledgers().Put(key, info)
	got, err := scope.Ledgers().Get(key)
	require.NoError(t, err)
	require.Equal(t, info.GetId(), got.GetId())
	require.Equal(t, info.GetName(), got.GetName())

	scope, err = factory.NewScope(nil)
	require.NoError(t, err)
	_, err = scope.Ledgers().Get(key)
	var miss *ErrCoverageMiss
	require.ErrorAs(t, err, &miss)
	require.Equal(t, domain.ErrReasonCoverageMiss, miss.Reason())
	require.Equal(t, "ledgers", miss.Attribute)
	require.Equal(t, hex.EncodeToString(key.Bytes()), miss.CanonicalHex)
	require.Equal(t, id.Hex(), miss.IDHex)
	require.Equal(t, uint64(42), miss.RaftIndex)
	require.False(t, domain.IsFreezableFailure(miss.Kind()))

	// The refused access did not delete or alter the staged value.
	scope, err = factory.NewScope([]byte{1})
	require.NoError(t, err)
	got, err = scope.Ledgers().Get(key)
	require.NoError(t, err)
	require.Equal(t, info.GetId(), got.GetId())
	require.Equal(t, info.GetName(), got.GetName())
}

func TestScope_CoverageMissDoesNotFreezeIdempotency(t *testing.T) {
	t.Parallel()

	fsm, store, _ := newTestMachine(t)
	proposal := makeProposal(1, createLedgerOrder("coverage"))
	proposal.Idempotency = &commonpb.Idempotency{Key: "retryable"}
	proposal.ExecutionPlan.Attributes = nil // Deliberately omit the ledger read.
	before := fsm.State.NextAuditSequenceID
	beforeTimestamp := fsm.State.LastAppliedTimestamp
	result, err := fsm.ApplyEntries(context.Background(), store, makeEntry(t, 1, proposal))
	require.NoError(t, err, "a coverage miss must not become a fatal apply failure")
	var miss *ErrCoverageMiss
	require.ErrorAs(t, result.Results[0].Error, &miss)
	require.Equal(t, "ledgers", miss.Attribute)
	var business *domain.BusinessError
	require.ErrorAs(t, result.Results[0].Error, &business)
	message, metadata, overridden := domain.PublicErrorDetails(business)
	require.True(t, overridden)
	require.Equal(t, "preload coverage miss", message)
	require.Empty(t, metadata)
	require.False(t, result.Results[0].AuditEntryWritten)
	require.Equal(t, before, fsm.State.NextAuditSequenceID)
	require.Equal(t, beforeTimestamp, fsm.State.LastAppliedTimestamp)
	_, frozen := fsm.Registry.Idempotency.Get("retryable")
	require.False(t, frozen)

	// Repair only the admission declaration and retry the identical business
	// request under the same key. It must execute, not replay a frozen failure.
	proposal = makeProposal(2, createLedgerOrder("coverage"))
	proposal.Idempotency = &commonpb.Idempotency{Key: "retryable"}
	result, err = fsm.ApplyEntries(context.Background(), store, makeEntry(t, 2, proposal))
	require.NoError(t, err)
	require.NoError(t, result.Results[0].Error)
	require.False(t, result.Results[0].Replayed)
	require.Equal(t, before+1, fsm.State.NextAuditSequenceID)
}

// TestScope_TechnicalUpdate_CoverageMissShortCircuits pins that an
// undeclared ledger read in a technical-update handler propagates the
// *ErrCoverageMiss out of applyTechnicalUpdates, short-circuiting any
// later handlers in the loop. Coverage miss = malformed plan, surfaced
// as a business rejection — handlers that swallowed read errors before
// the refactor no longer mask an admission bug.
func TestScope_TechnicalUpdate_CoverageMissShortCircuits(t *testing.T) {
	t.Parallel()

	fsm, dataStore, _ := newTestMachine(t)

	const gen0Byte byte = 0

	// Seed the "ok" ledger in the cache + global store so the second
	// handler would have a real entry to read if it were reached.
	okKey := domain.LedgerKey{Name: "ok"}
	okInfo := &commonpb.LedgerInfo{Id: 1, Name: "ok"}

	seedBatch := dataStore.OpenWriteSession()
	_, _, err := fsm.Registry.Ledgers.PutWithCache(seedBatch, gen0Byte, okKey.Bytes(), okInfo)
	require.NoError(t, err)
	require.NoError(t, SaveLedger(seedBatch, okInfo.GetName(), okInfo))
	require.NoError(t, seedBatch.Commit())

	// ExecutionPlan declares ONLY "ok" — "missed" is intentionally absent so
	// the first handler hits a coverage miss.
	okID, _ := attributes.MakeKey(okKey.Bytes())
	executionPlan := &raftcmdpb.ExecutionPlan{
		LastPersistedIndex: fsm.Registry.Cache.BaseIndex.Gen0,
		Attributes: []*raftcmdpb.AttributeCoverage{
			declareTestPlan(okID, dal.SubAttrLedger),
		},
	}

	// Build the proposal with TWO MirrorSyncUpdate TechnicalUpdates.
	// Order matters: "missed" first so its short-circuit happens BEFORE
	// the second handler would queue a mirror-sync write. MirrorSync's
	// handler calls scope.GetLedger — so the coverage miss surfaces
	// from the same code path the historical IndexReady test exercised.
	proposal := &raftcmdpb.Proposal{
		Payload: &raftcmdpb.Proposal_Batch{Batch: &raftcmdpb.ExecutionBatch{TechnicalUpdates: []*raftcmdpb.TechnicalUpdate{
			{Kind: &raftcmdpb.TechnicalUpdate_MirrorSync{MirrorSync: &raftcmdpb.MirrorSyncUpdate{LedgerName: "missed"}}},
			{Kind: &raftcmdpb.TechnicalUpdate_MirrorSync{MirrorSync: &raftcmdpb.MirrorSyncUpdate{LedgerName: "ok"}}},
		}}},
		Id:            1,
		Date:          &commonpb.Timestamp{Data: 1700000000},
		ExecutionPlan: executionPlan,
	}

	applyBatch := dataStore.OpenWriteSession()
	defer func() { _ = applyBatch.Cancel() }()

	fsm.writeSet.Reset(proposal.GetDate())
	buffer := fsm.writeSet
	scopeFactory := NewScopeFactory(buffer, executionPlan, fsm.logger, fsm.preloadMissCounter, proposal.GetId())

	err = fsm.applyTechnicalUpdates(scopeFactory, applyBatch, proposal.GetId(), proposal)
	require.Error(t, err, "coverage miss must propagate out of applyTechnicalUpdates")

	var miss *ErrCoverageMiss
	require.ErrorAs(t, err, &miss, "the propagated error must wrap *ErrCoverageMiss")
	// applyIndexReady reads LedgerInfo before the Index (to soft-skip on
	// DeletedAt), so the first undeclared key the gate rejects is "ledgers".
	require.Equal(t, "ledgers", miss.Attribute)

	// The second handler MUST NOT have been reached — the first
	// handler's coverage miss short-circuits the loop before "ok" is
	// touched. A successful second handler would have queued a
	// MirrorSyncWrite for "ok".
	require.Empty(t, buffer.pendingMirrorSyncs, "later handler must not have queued an update — short-circuit failed")
}

// TestScope_TechnicalUpdate_PerUpdateCoverageIsolation pins that the
// TechnicalUpdate envelope's coverage_bits isolates each tech-update from
// the others' declared keys. A MirrorSyncUpdate on ledger "A" with bits
// flagging ONLY "A" must NOT be able to read ledger "B" even when "B" is
// declared elsewhere in the proposal's ExecutionPlan. Symmetric to per-
// order coverage on Order.coverage_bits.
func TestScope_TechnicalUpdate_PerUpdateCoverageIsolation(t *testing.T) {
	t.Parallel()

	fsm, dataStore, _ := newTestMachine(t)

	const gen0Byte byte = 0

	// Seed both ledgers in the cache so the read path could resolve them
	// if coverage admitted the access.
	aKey := domain.LedgerKey{Name: "A"}
	bKey := domain.LedgerKey{Name: "B"}
	aInfo := &commonpb.LedgerInfo{Id: 1, Name: "A"}
	bInfo := &commonpb.LedgerInfo{Id: 2, Name: "B"}

	seedBatch := dataStore.OpenWriteSession()
	_, _, err := fsm.Registry.Ledgers.PutWithCache(seedBatch, gen0Byte, aKey.Bytes(), aInfo)
	require.NoError(t, err)
	_, _, err = fsm.Registry.Ledgers.PutWithCache(seedBatch, gen0Byte, bKey.Bytes(), bInfo)
	require.NoError(t, err)
	require.NoError(t, SaveLedger(seedBatch, aInfo.GetName(), aInfo))
	require.NoError(t, SaveLedger(seedBatch, bInfo.GetName(), bInfo))
	require.NoError(t, seedBatch.Commit())

	// Both ledgers are declared in the ExecutionPlan — under proposal-wide
	// scope this used to mean "any tech-update can read either". The
	// per-update envelope changes that: only the bits flagged on the TU
	// itself admit reads.
	aID, _ := attributes.MakeKey(aKey.Bytes())
	bID, _ := attributes.MakeKey(bKey.Bytes())
	executionPlan := &raftcmdpb.ExecutionPlan{
		LastPersistedIndex: fsm.Registry.Cache.BaseIndex.Gen0,
		Attributes: []*raftcmdpb.AttributeCoverage{
			declareTestPlan(aID, dal.SubAttrLedger), // bit 0
			declareTestPlan(bID, dal.SubAttrLedger), // bit 1
		},
	}

	// The TU targets ledger "B" via the MirrorSyncUpdate but its
	// coverage_bits flag ONLY position 0 (ledger "A"). The gate must
	// reject the read on "B" with *ErrCoverageMiss even though "B" is
	// declared elsewhere in the plan.
	proposal := &raftcmdpb.Proposal{
		Payload: &raftcmdpb.Proposal_Batch{Batch: &raftcmdpb.ExecutionBatch{TechnicalUpdates: []*raftcmdpb.TechnicalUpdate{{
			CoverageBits: []byte{0b00000001}, // only "A"
			Kind: &raftcmdpb.TechnicalUpdate_MirrorSync{
				MirrorSync: &raftcmdpb.MirrorSyncUpdate{LedgerName: "B"},
			},
		}}}},
		Id:            1,
		Date:          &commonpb.Timestamp{Data: 1700000000},
		ExecutionPlan: executionPlan,
	}

	applyBatch := dataStore.OpenWriteSession()
	defer func() { _ = applyBatch.Cancel() }()

	fsm.writeSet.Reset(proposal.GetDate())
	buffer := fsm.writeSet
	scopeFactory := NewScopeFactory(buffer, executionPlan, fsm.logger, fsm.preloadMissCounter, proposal.GetId())

	err = fsm.applyTechnicalUpdates(scopeFactory, applyBatch, proposal.GetId(), proposal)
	require.Error(t, err, "TU reading an undeclared (on this TU) ledger must surface a coverage miss")

	var miss *ErrCoverageMiss
	require.ErrorAs(t, err, &miss)
	require.Equal(t, "ledgers", miss.Attribute)
}

// TestScope_OrderRead_RequiresCoverageEvenForOverlayHit pins the overlay-
// gate invariant. A handler that writes ledger "K" into the in-batch
// overlay does not make "K" transparently readable to a later handler
// whose coverage_bits do not flag it — the gate sits ABOVE the overlay
// so an undeclared reader cannot bypass per-order isolation by hopping
// through DerivedKeyStore.
func TestScope_OrderRead_RequiresCoverageEvenForOverlayHit(t *testing.T) {
	t.Parallel()

	fsm, _, _ := newTestMachine(t)

	// Empty ExecutionPlan → no plans declared → all reads must miss.
	plan := &raftcmdpb.ExecutionPlan{}

	fsm.writeSet.Reset(&commonpb.Timestamp{Data: 1})
	buffer := fsm.writeSet
	scope, err := NewScopeFactory(buffer, plan, fsm.logger, fsm.preloadMissCounter, 42).NewScope(nil)
	require.NoError(t, err)

	// Simulate a prior handler write inside this batch.
	scope.Ledgers().Put(domain.LedgerKey{Name: "K"}, &commonpb.LedgerInfo{Id: 7, Name: "K"})

	// A later handler reads "K" through the same Scope. The overlay HAS it,
	// but coverage doesn't — the wrapper must gate before the engine reads
	// the value out of the overlay.
	_, err = scope.Ledgers().Get(domain.LedgerKey{Name: "K"})

	var miss *ErrCoverageMiss
	require.ErrorAs(t, err, &miss, "Scope.GetLedger must surface ErrCoverageMiss instead of the overlay value")
}

// TestScope_OrderDelete_RequiresCoverage pins the delete-gate invariant
// added in EN-1242: gatedAccessor.Delete must call CheckCoverage before
// delegating, so a handler that tries to delete a key its coverage_bits
// did not declare is rejected with ErrCoverageMiss rather than silently
// tombstoning an undeclared entry. Symmetric with Get's gate.
func TestScope_OrderDelete_RequiresCoverage(t *testing.T) {
	t.Parallel()

	fsm, _, _ := newTestMachine(t)

	// Empty ExecutionPlan → no plans declared → every gated operation must miss.
	plan := &raftcmdpb.ExecutionPlan{}

	fsm.writeSet.Reset(&commonpb.Timestamp{Data: 1})
	buffer := fsm.writeSet
	scope, err := NewScopeFactory(buffer, plan, fsm.logger, fsm.preloadMissCounter, 42).NewScope(nil)
	require.NoError(t, err)

	// A handler attempts to delete an undeclared metadata key. Put isn't
	// gated (the batch overlay isolates it), but Delete IS — the coverage
	// gate must reject before the deletion is queued.
	err = scope.AccountMetadata().Delete(domain.MetadataKey{
		AccountKey: domain.AccountKey{LedgerName: "L", Account: "alice"},
		Key:        "label",
	})

	var miss *ErrCoverageMiss
	require.ErrorAs(t, err, &miss, "Scope.AccountMetadata().Delete on an undeclared key must surface ErrCoverageMiss")
	require.Equal(t, "account_metadata", miss.Attribute)
}

// TestScope_IsCoveredRecordsNoMiss pins that the probe answers like the gate
// but leaves no coverage-miss trace, unlike CheckCoverage.
func TestScope_IsCoveredRecordsNoMiss(t *testing.T) {
	t.Parallel()

	fsm, _, _ := newTestMachine(t)
	reader := sdkmetric.NewManualReader()
	misses, err := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("scope").Int64Counter("misses")
	require.NoError(t, err)
	key := domain.NumscriptEntryKey{LedgerName: "l", Name: "ns", Version: "1.0.0"}
	id, _ := attributes.MakeKey(key.Bytes())
	fsm.writeSet.Reset(&commonpb.Timestamp{Data: 1})
	factory := NewScopeFactory(fsm.writeSet, &raftcmdpb.ExecutionPlan{
		Attributes: []*raftcmdpb.AttributeCoverage{declareTestPlan(id, dal.SubAttrNumscriptContent)},
	}, fsm.logger, misses, 1)
	// NewScope reconfigures one scope in place, so check each configuration
	// before requesting the next.
	declared, err := factory.NewScope([]byte{1})
	require.NoError(t, err)
	require.True(t, declared.IsCovered(dal.SubAttrNumscriptContent, key))
	undeclared, err := factory.NewScope(nil)
	require.NoError(t, err)
	require.False(t, undeclared.IsCovered(dal.SubAttrNumscriptContent, key))
	require.False(t, undeclared.IsCovered(dal.SubAttrNumscriptVersion, domain.NumscriptVersionKey{LedgerName: "l", Name: "ns"}))

	missCount := func() int64 {
		var rm metricdata.ResourceMetrics
		require.NoError(t, reader.Collect(context.Background(), &rm))
		var total int64
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				if sum, ok := m.Data.(metricdata.Sum[int64]); ok {
					for _, dp := range sum.DataPoints {
						total += dp.Value
					}
				}
			}
		}

		return total
	}
	require.Zero(t, missCount())
	require.Error(t, undeclared.CheckCoverage(dal.SubAttrNumscriptContent, key))
	require.Equal(t, int64(1), missCount(), "the gate itself still records the miss")
}

// TestScope_AbsenceExpectationsBindToTheirOrder pins that a gated read fails
// stale only when it finds a key its own order expected absent.
func TestScope_AbsenceExpectationsBindToTheirOrder(t *testing.T) {
	t.Parallel()

	fsm, _, _ := newTestMachine(t)
	saved := domain.NumscriptEntryKey{LedgerName: "l", Name: "ns", Version: "1.0.0"}
	missing := domain.NumscriptEntryKey{LedgerName: "l", Name: "ns", Version: "2.0.0"}
	ledger := domain.LedgerKey{Name: "l"}
	executionPlan := &raftcmdpb.ExecutionPlan{}
	for _, declared := range []struct {
		code byte
		key  []byte
	}{
		{dal.SubAttrNumscriptContent, saved.Bytes()},
		{dal.SubAttrNumscriptContent, missing.Bytes()},
		{dal.SubAttrLedger, ledger.Bytes()},
	} {
		id, _ := attributes.MakeKey(declared.key)
		entry := declareTestPlan(id, declared.code)
		entry.ExpectedAbsentForOrders = []uint32{1, 3}
		executionPlan.Attributes = append(executionPlan.Attributes, entry)
	}
	fsm.writeSet.Reset(&commonpb.Timestamp{Data: 1})
	fsm.writeSet.PutNumscript("l", &commonpb.NumscriptInfo{Name: "ns", Version: "1.0.0", Content: "send"})
	fsm.writeSet.Ledgers().Put(ledger, &commonpb.LedgerInfo{Id: 1, Name: "l"})
	factory := NewScopeFactory(fsm.writeSet, executionPlan, fsm.logger, nil, 1)
	allPlans := []byte{0b111}

	// Each call reconfigures one scope in place, so check before the next.
	requireReads := func(t *testing.T, scope processing.Scope, stale bool) {
		t.Helper()
		info, err := scope.ResolveNumscriptContent("l", "ns", "1.0.0")
		exists, existsErr := scope.NumscriptVersionExists("l", "ns", "1.0.0")
		_, ledgerErr := scope.Ledgers().Get(ledger)
		if stale {
			require.ErrorIs(t, err, domain.ErrStaleInputsResolution)
			require.ErrorIs(t, existsErr, domain.ErrStaleInputsResolution)
			require.ErrorIs(t, ledgerErr, domain.ErrStaleInputsResolution)
		} else {
			require.NoError(t, err)
			require.NotNil(t, info)
			require.NoError(t, existsErr)
			require.True(t, exists)
			require.NoError(t, ledgerErr)
		}
		absent, err := scope.ResolveNumscriptContent("l", "ns", "2.0.0")
		require.NoError(t, err, "an expected-absent key that is still absent reads normally")
		require.Nil(t, absent)
	}
	other, err := factory.NewOrderScope(0, allPlans)
	require.NoError(t, err)
	requireReads(t, other, false)
	bound, err := factory.NewOrderScope(1, allPlans)
	require.NoError(t, err)
	requireReads(t, bound, true)
	between, err := factory.NewOrderScope(2, allPlans)
	require.NoError(t, err)
	requireReads(t, between, false)
	last, err := factory.NewOrderScope(3, allPlans)
	require.NoError(t, err)
	requireReads(t, last, true)
	technical, err := factory.NewScope(allPlans)
	require.NoError(t, err)
	requireReads(t, technical, false)
	proposalWide, err := factory.NewProposalScope()
	require.NoError(t, err)
	requireReads(t, proposalWide, false)
}

func TestValidateAbsenceExpectations(t *testing.T) {
	t.Parallel()

	id, _ := attributes.MakeKey(domain.NumscriptVersionKey{LedgerName: "l", Name: "ns"}.Bytes())
	other, _ := attributes.MakeKey(domain.LedgerKey{Name: "l"}.Bytes())
	// The expecting entry sits at plan position 1.
	planWith := func(entry *raftcmdpb.AttributeCoverage) *raftcmdpb.ExecutionPlan {
		return &raftcmdpb.ExecutionPlan{Attributes: []*raftcmdpb.AttributeCoverage{declareTestPlan(other, dal.SubAttrLedger), entry}}
	}
	expecting := func(orders ...uint32) *raftcmdpb.AttributeCoverage {
		entry := declareTestPlan(id, dal.SubAttrNumscriptVersion)
		entry.ExpectedAbsentForOrders = orders

		return entry
	}
	order := func(bits ...byte) *raftcmdpb.Order {
		return &raftcmdpb.Order{Technical: &raftcmdpb.OrderTechnical{CoverageBits: bits}}
	}
	covering := []*raftcmdpb.Order{order(0b10), order(0b11)}

	require.Nil(t, validateAbsenceExpectations(nil, nil))
	require.Nil(t, validateAbsenceExpectations(planWith(expecting()), nil))
	require.Nil(t, validateAbsenceExpectations(planWith(expecting(0, 1)), covering))

	shortID := expecting(0)
	shortID.Id.Id = shortID.GetId().GetId()[:8]
	ungated := expecting(0)
	ungated.AttrCode = 0xff
	for name, tc := range map[string]struct {
		entry  *raftcmdpb.AttributeCoverage
		orders []*raftcmdpb.Order
	}{
		"order outside the batch":   {entry: expecting(2), orders: covering},
		"decreasing orders":         {entry: expecting(1, 0), orders: covering},
		"duplicate order":           {entry: expecting(1, 1), orders: covering},
		"short id":                  {entry: shortID, orders: covering},
		"ungated attr code":         {entry: ungated, orders: covering},
		"order covers another key":  {entry: expecting(0), orders: []*raftcmdpb.Order{order(0b01)}},
		"order without coverage":    {entry: expecting(0), orders: []*raftcmdpb.Order{{}}},
		"bit past the order's bits": {entry: expecting(0), orders: []*raftcmdpb.Order{order()}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			require.NotNil(t, validateAbsenceExpectations(planWith(tc.entry), tc.orders))
		})
	}
}

// BenchmarkNewOrderScopeAbsenceBinding reports the binding cost per order
// when every order of the batch expects the same key absent: one binary
// search of the entry's order list.
func BenchmarkNewOrderScopeAbsenceBinding(b *testing.B) {
	key := domain.NumscriptEntryKey{LedgerName: "l", Name: "ns", Version: "1.0.0"}
	id, _ := attributes.MakeKey(key.Bytes())
	for _, orders := range []int{64, 1024, 16384} {
		b.Run(strconv.Itoa(orders), func(b *testing.B) {
			entry := declareTestPlan(id, dal.SubAttrNumscriptContent)
			for o := range orders {
				entry.ExpectedAbsentForOrders = append(entry.ExpectedAbsentForOrders, uint32(o))
			}
			for b.Loop() {
				g := &gatedScope{plans: []*raftcmdpb.AttributeCoverage{entry}}
				for o := range orders {
					if _, err := g.NewOrderScope(o, []byte{0b1}); err != nil {
						b.Fatal(err)
					}
					if len(g.absent) != 1 {
						b.Fatal("order did not bind its expectation")
					}
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*orders), "ns/order")
		})
	}
}
