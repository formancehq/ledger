package state

import (
	"io"
	"math"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/cache"
	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func newTestAuditReplayer(t *testing.T) (*AuditReplayer, error) {
	t.Helper()

	return newTestAuditReplayerWithInterval(t, math.MaxUint64)
}

func newTestAuditReplayerWithInterval(t *testing.T, interval uint64) (*AuditReplayer, error) {
	t.Helper()

	dir := t.TempDir()
	meter := noop.NewMeterProvider().Meter("test")
	c, err := cache.New(interval, meter)
	require.NoError(t, err)
	store, err := dal.NewStore(dir, logging.Testing(), meter, dal.DefaultConfig())
	require.NoError(t, err)
	replayer, err := NewAuditReplayer(logging.Testing(), "test-cluster", store, c, nil, func() error {
		return os.RemoveAll(dir)
	})
	if err != nil {
		require.NoError(t, store.Close())
	}

	return replayer, err
}

func TestAuditReplayRevertPostingOrderFromProposalCapability(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name             string
		expectedPostings []*commonpb.Posting
		capability       bool
	}{
		{name: "historical proposal", expectedPostings: []*commonpb.Posting{
			newPosting("A", "world", "USD", 10), newPosting("B", "A", "USD", 10),
		}},
		{name: "reverse posting order proposal", expectedPostings: []*commonpb.Posting{
			newPosting("B", "A", "USD", 10), newPosting("A", "world", "USD", 10),
		}, capability: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			machine, store, _ := newTestMachine(t)
			const ledger = "revert-audit"
			postings := []*commonpb.Posting{
				newPosting("world", "A", "USD", 10),
				newPosting("A", "B", "USD", 10),
			}
			initial := makeProposal(1, createLedgerOrder(ledger), createTransactionOrder(ledger, false, postings...))
			result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, 1, initial))
			require.NoError(t, err)
			require.NoError(t, result.Results[0].Error)
			created := result.Results[0].Logs[1].GetCreatedLog().GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction()
			revert := revertObservedTransactionOrder(ledger, created.GetId(), created.GetPostings())
			revert.GetLedgerScoped().GetApply().GetRevertTransaction().Force = true
			proposal := makeProposal(2, revert)
			proposal.ExecutionPlan.Attributes = append(proposal.ExecutionPlan.Attributes, buildVolumePreloads([]*raftcmdpb.Order{initial.GetOrders()[1]})...)
			if tc.capability {
				proposal.RequiredCapabilities = []uint32{uint32(capabilities.RevertReversePostingOrder)}
			}
			result, err = machine.ApplyEntries(t.Context(), store, makeEntry(t, 2, proposal))
			require.NoError(t, err)
			require.NoError(t, result.Results[0].Error)

			handle, err := store.NewDirectReadHandle()
			require.NoError(t, err)
			defer func() { _ = handle.Close() }()
			replayer, err := newTestAuditReplayer(t)
			require.NoError(t, err)
			defer func() { require.NoError(t, replayer.Close()) }()
			for sequence := uint64(1); sequence <= 2; sequence++ {
				entry, err := query.ReadAuditEntry(t.Context(), handle, sequence)
				require.NoError(t, err)
				items, err := query.ReadAuditItems(t.Context(), handle, sequence)
				require.NoError(t, err)
				orders := make([]*raftcmdpb.Order, len(items))
				for i, item := range items {
					orders[i] = new(raftcmdpb.Order)
					require.NoError(t, orders[i].UnmarshalVT(item.GetSerializedOrder()))
				}
				logs, err := replayer.Replay(entry.GetTimestamp(), orders, entry.GetRequiredCapabilities()...)
				require.NoError(t, err)
				if sequence == 2 {
					require.Equal(t, proposal.GetRequiredCapabilities(), entry.GetRequiredCapabilities())
					got := logs[0].GetPayload().GetApply().GetLog().GetData().GetRevertedTransaction().GetRevertTransaction().GetPostings()
					require.Equal(t, tc.expectedPostings, got)
				}
			}
		})
	}
}

func TestAuditReplayerRotatesSuppliedCache(t *testing.T) {
	t.Parallel()

	replayer, err := newTestAuditReplayerWithInterval(t, 1)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, replayer.Close()) })

	for i, ledger := range []string{"first", "second", "third"} {
		_, err := replayer.Replay(&commonpb.Timestamp{Data: uint64(i + 1)}, []*raftcmdpb.Order{
			createLedgerOrderWithAccountTypes(ledger, nil),
		})
		require.NoError(t, err)
	}

	require.Equal(t, uint64(2), replayer.machine.Registry.Cache.CurrentGeneration())
	_, _, err = replayer.machine.Registry.Ledgers.GetKey(domain.LedgerKey{Name: "first"})
	require.ErrorIs(t, err, domain.ErrNotFound)
}

func TestAuditReplayerFinishTransfersTemporaryLogStore(t *testing.T) {
	t.Parallel()

	replayer, err := newTestAuditReplayer(t)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, replayer.Close()) })
	dir := replayer.store.DataDir()
	for i, ledger := range []string{"first", "second"} {
		_, err := replayer.Replay(&commonpb.Timestamp{Data: uint64(i + 1)}, []*raftcmdpb.Order{
			createLedgerOrderWithAccountTypes(ledger, nil),
		})
		require.NoError(t, err)
	}
	logs, err := replayer.Finish(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, logs.Close())
		require.NoDirExists(t, dir)
	})
	require.NoError(t, replayer.Close(), "the log cursor now owns the store")
	for i, ledger := range []string{"first", "second"} {
		log, err := logs.Next()
		require.NoError(t, err)
		require.Equal(t, uint64(i+1), log.GetSequence())
		require.Equal(t, ledger, log.GetPayload().GetCreateLedger().GetName())
	}
	_, err = logs.Next()
	require.ErrorIs(t, err, io.EOF)
}

// Successful creations from before the strengthened rule remain valid business
// history, even when their initial types are rejected for new orders.
func TestAuditReplayerPreservesLegacyCreateLedgerAccountTypes(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name  string
		types map[string]*commonpb.AccountType
	}{
		{"unknown constraint", map[string]*commonpb.AccountType{"users": {
			Pattern: "users:{id}", SegmentTypes: map[string]*commonpb.SegmentType{
				"unknown": {Constraint: &commonpb.SegmentType_Uuid{Uuid: &commonpb.UUIDConstraint{}}},
			},
		}}},
		{"conflicting types", map[string]*commonpb.AccountType{
			"users-by-id": {Pattern: "users:{id}"}, "users-by-name": {Pattern: "users:{name}"},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			replayer, err := newTestAuditReplayer(t)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, replayer.Close()) })

			logs, err := replayer.Replay(&commonpb.Timestamp{Data: 1}, []*raftcmdpb.Order{
				createLedgerOrderWithAccountTypes("historical", tc.types),
			})
			require.NoError(t, err)
			require.Len(t, logs, 1)
			require.Len(t, logs[0].GetPayload().GetCreateLedger().GetAccountTypes(), len(tc.types))
			strictReplayer, err := newTestAuditReplayer(t)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, strictReplayer.Close()) })
			_, err = strictReplayer.Replay(&commonpb.Timestamp{Data: 1}, []*raftcmdpb.Order{
				createLedgerOrderWithAccountTypes("strict", tc.types),
			}, uint32(capabilities.StrictAccountTypes))
			require.Error(t, err, "the persisted capability must select strict validation during replay")
		})
	}
}

func TestAuditReplayerUsesRecoveredQueryCheckpointCounter(t *testing.T) {
	t.Parallel()

	replayer, err := newTestAuditReplayer(t)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, replayer.Close()) })

	logs, err := replayer.Replay(&commonpb.Timestamp{Data: 1}, []*raftcmdpb.Order{{
		Type: &raftcmdpb.Order_SystemScoped{SystemScoped: &raftcmdpb.SystemScopedOrder{
			Payload: &raftcmdpb.SystemScopedOrder_CreateQueryCheckpoint{
				CreateQueryCheckpoint: &raftcmdpb.CreateQueryCheckpointOrder{},
			},
		}},
	}})
	require.NoError(t, err)
	require.Len(t, logs, 1)
	require.Equal(t, uint64(1), logs[0].GetPayload().GetCreatedQueryCheckpoint().GetCheckpointId())
}

// TestAuditReplayerCompilesScriptsItself: the audit keeps only the business
// part of an order, so a scripted order the checker re-runs never carries the
// compiled numscript code. The replay must compile the script itself — for an
// inline script and for one saved in the library — instead of failing with
// "no compiled numscript artifact".
func TestAuditReplayerCompilesScriptsItself(t *testing.T) {
	t.Parallel()

	const ledger = "test"

	ledgerOrder := func(payload func(*raftcmdpb.LedgerScopedOrder)) *raftcmdpb.Order {
		scoped := &raftcmdpb.LedgerScopedOrder{Ledger: ledger}
		payload(scoped)

		return &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: scoped}}
	}
	createTx := func(tx *raftcmdpb.CreateTransactionOrder) *raftcmdpb.Order {
		return ledgerOrder(func(o *raftcmdpb.LedgerScopedOrder) {
			o.Payload = &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{
				Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{CreateTransaction: tx},
			}}
		})
	}
	requirePosting := func(t *testing.T, logs []*commonpb.Log, amount uint64) {
		t.Helper()

		require.Len(t, logs, 1)
		postings := logs[0].GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction().GetPostings()
		require.Len(t, postings, 1)
		require.Equal(t, "world", postings[0].GetSource())
		require.Equal(t, "users:alice", postings[0].GetDestination())
		require.Equal(t, amount, postings[0].GetAmount().ToBigInt().Uint64())
	}

	replayer, err := newTestAuditReplayer(t)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, replayer.Close()) })

	at := &commonpb.Timestamp{Data: 1}

	_, err = replayer.Replay(at, []*raftcmdpb.Order{ledgerOrder(func(o *raftcmdpb.LedgerScopedOrder) {
		o.Payload = &raftcmdpb.LedgerScopedOrder_CreateLedger{CreateLedger: &raftcmdpb.CreateLedgerOrder{}}
	})})
	require.NoError(t, err)

	logs, err := replayer.Replay(at, []*raftcmdpb.Order{createTx(&raftcmdpb.CreateTransactionOrder{
		Script: &commonpb.Script{Plain: `send [USD/2 100] (
  source = @world
  destination = @users:alice
)`},
	})})
	require.NoError(t, err, "an inline script without compiled code must be compiled by the replay")
	requirePosting(t, logs, 100)

	_, err = replayer.Replay(at, []*raftcmdpb.Order{ledgerOrder(func(o *raftcmdpb.LedgerScopedOrder) {
		o.Payload = &raftcmdpb.LedgerScopedOrder_SaveNumscript{SaveNumscript: &raftcmdpb.SaveNumscriptOrder{
			Name:    "pay",
			Version: "1.0.0",
			Content: `vars {
  monetary $amt
}

send $amt (
  source = @world
  destination = @users:alice
)`,
		}}
	})})
	require.NoError(t, err)

	logs, err = replayer.Replay(at, []*raftcmdpb.Order{createTx(&raftcmdpb.CreateTransactionOrder{
		NumscriptReference: &raftcmdpb.NumscriptReference{
			Name:    "pay",
			Version: "latest",
			Vars:    map[string]string{"amt": "USD/2 250"},
		},
	})})
	require.NoError(t, err, "a library script without compiled code must be compiled by the replay")
	requirePosting(t, logs, 250)
}

func TestAuditReplayerLedgerBoundaries(t *testing.T) {
	t.Parallel()

	replayer, err := newTestAuditReplayer(t)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, replayer.Close()) })

	boundaries, err := replayer.LedgerBoundaries()
	require.NoError(t, err)
	require.Empty(t, boundaries)

	const ledger = "mirror-boundaries"
	create := createLedgerOrder(ledger)
	create.GetLedgerScoped().GetCreateLedger().Mode = commonpb.LedgerMode_LEDGER_MODE_MIRROR
	_, err = replayer.Replay(&commonpb.Timestamp{Data: 1}, []*raftcmdpb.Order{create})
	require.NoError(t, err)

	requireBoundaries := func(nextTx, nextLog, mirrorID uint64) {
		t.Helper()
		rows, err := replayer.LedgerBoundaries()
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.Contains(t, rows, ledger, "export must decode the canonical ledger key")
		require.Equal(t, nextTx, rows[ledger].GetNextTransactionId())
		require.Equal(t, nextLog, rows[ledger].GetNextLogId())
		require.Equal(t, mirrorID, rows[ledger].GetLastMirrorV2LogId())
	}
	requireBoundaries(1, 1, 0)

	for _, step := range []struct {
		sourceID uint64
		skipped  uint64
		nextTx   uint64
		nextLog  uint64
		mirrorID uint64
		logCount int
	}{
		{sourceID: 1, skipped: 99, nextTx: 100, nextLog: 2, mirrorID: 1, logCount: 1},
		// A replayed source position is a no-op even if its serialized order
		// carries a larger skipped transaction ID.
		{sourceID: 1, skipped: 999, nextTx: 100, nextLog: 2, mirrorID: 1, logCount: 0},
		{sourceID: 2, skipped: 199, nextTx: 200, nextLog: 3, mirrorID: 2, logCount: 1},
	} {
		order := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger: ledger,
			Payload: &raftcmdpb.LedgerScopedOrder_MirrorIngest{MirrorIngest: &raftcmdpb.MirrorIngestOrder{
				Entry: &raftcmdpb.MirrorLogEntry{
					V2LogId: step.sourceID,
					Data: &raftcmdpb.MirrorLogEntry_FillGap{FillGap: &raftcmdpb.MirrorFillGap{
						SkippedTransactionIds: []uint64{step.skipped},
					}},
				},
			}},
		}}}
		logs, err := replayer.Replay(&commonpb.Timestamp{Data: 2}, []*raftcmdpb.Order{order})
		require.NoError(t, err)
		require.Len(t, logs, step.logCount)
		requireBoundaries(step.nextTx, step.nextLog, step.mirrorID)
	}

	_, err = replayer.Replay(&commonpb.Timestamp{Data: 3}, []*raftcmdpb.Order{{
		Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger: ledger,
			Payload: &raftcmdpb.LedgerScopedOrder_DeleteLedger{
				DeleteLedger: &raftcmdpb.DeleteLedgerOrder{},
			},
		}},
	}})
	require.NoError(t, err)
	boundaries, err = replayer.LedgerBoundaries()
	require.NoError(t, err)
	require.Empty(t, boundaries, "canonical deletion removes the ledger boundary")
}

func TestAuditReplayerPreservesAccountMetadataCapabilityEra(t *testing.T) {
	t.Parallel()
	replayer, err := newTestAuditReplayer(t)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, replayer.Close()) })
	create := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
		Ledger: "test",
		Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{CreateLedger: &raftcmdpb.CreateLedgerOrder{
			DefaultEnforcementMode: commonpb.ChartEnforcementMode_CHART_ENFORCEMENT_STRICT,
			AccountTypes:           map[string]*commonpb.AccountType{"user": {Name: "user", Pattern: "users:{id}"}},
		}},
	}}}
	_, err = replayer.Replay(&commonpb.Timestamp{Data: 1}, []*raftcmdpb.Order{create})
	require.NoError(t, err)
	transaction := func() *raftcmdpb.Order {
		return &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger: "test",
			Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{
				CreateTransaction: &raftcmdpb.CreateTransactionOrder{
					Postings:        []*commonpb.Posting{{Source: "world", Destination: "users:1", Asset: "USD/2", Amount: commonpb.NewUint256FromUint64(100)}},
					AccountMetadata: map[string]*commonpb.MetadataMap{"rogue:1": {Values: map[string]*commonpb.MetadataValue{"k": commonpb.NewStringValue("v")}}},
				},
			}}},
		}}}
	}
	logs, err := replayer.Replay(&commonpb.Timestamp{Data: 2}, []*raftcmdpb.Order{transaction()})
	require.NoError(t, err)
	require.Len(t, logs, 1)
	_, err = replayer.Replay(&commonpb.Timestamp{Data: 3}, []*raftcmdpb.Order{transaction()}, 1)
	require.ErrorContains(t, err, "account does not match any account type pattern: rogue:1")
}
