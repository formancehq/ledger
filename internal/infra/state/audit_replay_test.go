package state

import (
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/query"
)

func TestAuditReplayerAppliesLegacyAggregateHashNumscriptOrder(t *testing.T) {
	t.Parallel()
	const script = `vars { monetary $amount = balance(@bank, USD/2) }
send $amount (source = @world destination = @bank:legacy-proof)`
	// Pin the RC.5 aggregate-hash format for bank=100 so the target cannot
	// silently replace the historical hash algorithm.
	legacyHash, err := hex.DecodeString("5f32b2cf34cc4636572e6d30a5e8466388e52a055584843336b55ae0a0fb180a")
	require.NoError(t, err)
	replayer, err := NewAuditReplayer(logging.Testing(), "test-cluster")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, replayer.Close()) })
	order := func(payload *raftcmdpb.LedgerScopedOrder) *raftcmdpb.Order {
		return &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: payload}}
	}
	_, err = replayer.Replay(&commonpb.Timestamp{Data: 1}, []*raftcmdpb.Order{order(&raftcmdpb.LedgerScopedOrder{
		Ledger: "test", Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{CreateLedger: &raftcmdpb.CreateLedgerOrder{}},
	})})
	require.NoError(t, err)
	_, err = replayer.Replay(&commonpb.Timestamp{Data: 2}, []*raftcmdpb.Order{order(&raftcmdpb.LedgerScopedOrder{
		Ledger: "test", Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{
			Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{CreateTransaction: &raftcmdpb.CreateTransactionOrder{
				Postings: []*commonpb.Posting{{Source: "world", Destination: "bank", Asset: "USD/2", Amount: commonpb.NewUint256FromUint64(100)}},
			}},
		}},
	})})
	require.NoError(t, err)
	incarnation, err := replayer.machine.Registry.Attrs.AccountIncarnation.Get(replayer.store, (domain.AccountKey{LedgerName: "test", Account: "bank"}).Bytes())
	require.NoError(t, err)
	require.NotNil(t, incarnation, "audit replay must open the account lifetime before the next proposal reads its volume")
	require.Positive(t, incarnation.GetBirthSequence())
	legacy := order(&raftcmdpb.LedgerScopedOrder{
		Ledger: "test", Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{
			Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{CreateTransaction: &raftcmdpb.CreateTransactionOrder{
				Script: &commonpb.Script{Plain: script},
			}},
		}},
	})
	legacy.Technical = &raftcmdpb.OrderTechnical{InputsResolutionHash: legacyHash}
	require.Empty(t, legacy.GetTechnical().GetInputCheckpoints())
	encoded, err := legacy.MarshalVT()
	require.NoError(t, err)
	decoded := new(raftcmdpb.Order)
	require.NoError(t, decoded.UnmarshalVT(encoded))
	wrong := new(raftcmdpb.Order)
	require.NoError(t, wrong.UnmarshalVT(encoded))
	wrong.Technical.InputsResolutionHash[0] ^= 1
	_, err = replayer.Replay(&commonpb.Timestamp{Data: 3}, []*raftcmdpb.Order{wrong})
	require.Error(t, err, "the replay must check the legacy aggregate hash")
	logs, err := replayer.Replay(&commonpb.Timestamp{Data: 3}, []*raftcmdpb.Order{decoded})
	require.NoError(t, err)
	require.Len(t, logs, 1)
	postings := logs[0].GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction().GetPostings()
	require.Len(t, postings, 1)
	require.Equal(t, uint64(100), postings[0].GetAmount().ToBigInt().Uint64())
	require.Equal(t, "bank:legacy-proof", postings[0].GetDestination())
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
			result, err := machine.ApplyEntries(t.Context(), store, makeEntryWithAccountObservations(t, machine, 1, initial))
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
			result, err = machine.ApplyEntries(t.Context(), store, makeEntryWithAccountObservations(t, machine, 2, proposal))
			require.NoError(t, err)
			require.NoError(t, result.Results[0].Error)

			handle, err := store.NewDirectReadHandle()
			require.NoError(t, err)
			defer func() { _ = handle.Close() }()
			replayer, err := NewAuditReplayer(logging.Testing(), "test-cluster")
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

func TestAuditReplayerDisablesWAL(t *testing.T) {
	t.Parallel()

	replayer, err := NewAuditReplayer(logging.Testing(), "test-cluster")
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, replayer.Close())
	})
	replayDir := replayer.store.DataDir()

	_, err = replayer.Replay(&commonpb.Timestamp{Data: 1}, []*raftcmdpb.Order{{
		Type: &raftcmdpb.Order_SystemScoped{SystemScoped: &raftcmdpb.SystemScopedOrder{
			Payload: &raftcmdpb.SystemScopedOrder_CreateQueryCheckpoint{
				CreateQueryCheckpoint: &raftcmdpb.CreateQueryCheckpointOrder{},
			},
		}},
	}})
	require.NoError(t, err)

	err = filepath.WalkDir(replayDir, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".log") {
			info, err := entry.Info()
			if err != nil {
				return err
			}
			if info.Size() != 0 {
				return fmt.Errorf("unexpected WAL contents in %s", path)
			}
		}

		return nil
	})
	require.NoError(t, err)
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
			replayer, err := NewAuditReplayer(logging.Testing(), "test-cluster")
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, replayer.Close()) })

			logs, err := replayer.Replay(&commonpb.Timestamp{Data: 1}, []*raftcmdpb.Order{
				createLedgerOrderWithAccountTypes("historical", tc.types),
			})
			require.NoError(t, err)
			require.Len(t, logs, 1)
			require.Len(t, logs[0].GetPayload().GetCreateLedger().GetAccountTypes(), len(tc.types))
			strictReplayer, err := NewAuditReplayer(logging.Testing(), "test-cluster")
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

	replayer, err := NewAuditReplayer(logging.Testing(), "test-cluster")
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

	replayer, err := NewAuditReplayer(logging.Testing(), "test-cluster")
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

	replayer, err := NewAuditReplayer(logging.Testing(), "test-cluster")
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
	replayer, err := NewAuditReplayer(logging.Testing(), "test-cluster")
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
