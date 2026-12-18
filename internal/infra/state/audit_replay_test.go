package state

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestAuditReplayerAppliesNumscriptBusinessIntent(t *testing.T) {
	t.Parallel()
	const script = `vars { monetary $amount = balance(@bank, USD/2) }
send $amount (source = @world destination = @bank:audit-proof)`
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
	scripted := order(&raftcmdpb.LedgerScopedOrder{
		Ledger: "test", Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{
			Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{CreateTransaction: &raftcmdpb.CreateTransactionOrder{
				Script: &commonpb.Script{Plain: script},
			}},
		}},
	})
	scripted.Technical = &raftcmdpb.OrderTechnical{PreparationReadJournal: &raftcmdpb.PreparationReadJournal{Reads: [][]byte{{1, 2, 3}}}}
	encoded := processing.MarshalOrderBusinessIntent(scripted, nil)
	decoded := new(raftcmdpb.Order)
	require.NoError(t, decoded.UnmarshalVT(encoded))
	require.Nil(t, decoded.GetTechnical())
	logs, err := replayer.Replay(&commonpb.Timestamp{Data: 3}, []*raftcmdpb.Order{decoded})
	require.NoError(t, err)
	require.Len(t, logs, 1)
	postings := logs[0].GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction().GetPostings()
	require.Len(t, postings, 1)
	require.Equal(t, uint64(100), postings[0].GetAmount().ToBigInt().Uint64())
	require.Equal(t, "bank:audit-proof", postings[0].GetDestination())
}

func TestAuditReplaySinglePostingVolumes(t *testing.T) {
	t.Parallel()

	const ledger = "posting-volumes"
	const color = "CASH"
	machine, store, attrs := newTestMachine(t)
	fund := newPosting("world", "bank", "USD", 7)
	spend := newPosting("bank", "retail", "USD", 3)
	fund.Color, spend.Color = color, color
	proposal := makeProposal(1,
		createLedgerOrder(ledger),
		createTransactionOrder(ledger, false, fund),
		createTransactionOrder(ledger, false, spend),
	)
	for _, account := range []string{"world", "bank", "retail"} {
		key := domain.NewVolumeKey(ledger, account, "USD", color)
		volume, _ := declareAccountTestPlan(key.AccountKey, key.Bytes(), dal.SubAttrVolume)
		proposal.ExecutionPlan.Attributes = append(proposal.ExecutionPlan.Attributes, volume)
	}
	result, err := machine.ApplyEntries(t.Context(), store, makeEntry(t, 1, proposal))
	require.NoError(t, err)
	require.NoError(t, result.Results[0].Error)
	liveLogs := result.Results[0].Logs
	require.Len(t, liveLogs, 3)

	for _, check := range []struct {
		order  int
		input  string
		output string
	}{
		{order: 1, input: "7", output: "0"},
		{order: 2, input: "7", output: "3"},
	} {
		tx := liveLogs[check.order].GetCreatedLog().GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction()
		require.NotNil(t, tx)
		entries := tx.GetPostCommitVolumes().GetVolumesByAccount()["bank"].GetVolumes()
		require.Len(t, entries, 1)
		require.Equal(t, color, entries[0].GetColor())
		require.Equal(t, check.input, entries[0].GetVolumes().GetInput().DecimalString())
		require.Equal(t, check.output, entries[0].GetVolumes().GetOutput().DecimalString())
	}
	stored, err := attrs.Volume.Get(store, domain.NewVolumeKey(ledger, "bank", "USD", color).Bytes())
	require.NoError(t, err)
	require.NotNil(t, stored)
	require.Equal(t, uint64(7), stored.GetInput().GetV0())
	require.Equal(t, uint64(3), stored.GetOutput().GetV0())

	reader, err := store.NewDirectReadHandle()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reader.Close()) })
	entry, err := query.ReadAuditEntry(t.Context(), reader, 1)
	require.NoError(t, err)
	items, err := query.ReadAuditItems(t.Context(), reader, 1)
	require.NoError(t, err)
	orders := make([]*raftcmdpb.Order, len(items))
	for i, item := range items {
		orders[i] = new(raftcmdpb.Order)
		require.NoError(t, orders[i].UnmarshalVT(item.GetSerializedOrder()))
	}

	replayer, err := NewAuditReplayer(logging.Testing(), "test-cluster")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, replayer.Close()) })
	replayed, err := replayer.Replay(entry.GetTimestamp(), orders)
	require.NoError(t, err)
	require.Len(t, replayed, len(liveLogs))
	for i, log := range replayed {
		liveBytes := liveLogs[i].GetCreatedLog().MarshalDeterministicVT(nil)
		require.Equal(t, liveBytes, log.MarshalDeterministicVT(nil))
		t.Logf("log hash %x", sha256.Sum256(liveBytes))
	}
	t.Logf("audit hash %x", entry.GetHash())
}

func TestAuditReplayRevertUsesReversePostingOrder(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name             string
		expectedPostings []*commonpb.Posting
	}{
		{name: "reverse posting order proposal", expectedPostings: []*commonpb.Posting{
			newPosting("B", "A", "USD", 10), newPosting("A", "world", "USD", 10),
		}},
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
			proposal.ExecutionPlan.Attributes = append(proposal.ExecutionPlan.Attributes, buildVolumePreloads([]*raftcmdpb.Order{initial.GetBatch().GetOrders()[1]})...)
			result, err = machine.ApplyEntries(t.Context(), store, makeEntry(t, 2, proposal))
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
				logs, err := replayer.Replay(entry.GetTimestamp(), orders)
				require.NoError(t, err)
				if sequence == 2 {
					require.Nil(t, orders[0].GetTechnical())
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

// The new epoch uses the same initial account-type rule during apply and replay.
func TestAuditReplayerRejectsInvalidInitialAccountTypes(t *testing.T) {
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
			require.Nil(t, logs)
			require.Error(t, err)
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
	incarnation, err := replayer.machine.Registry.Attrs.AccountIncarnation.Get(replayer.store, (domain.AccountKey{LedgerName: ledger, Account: "users:alice"}).Bytes())
	require.NoError(t, err)
	require.NotNil(t, incarnation, "audit replay must open the account lifetime before the next proposal reads its volume")
	require.Positive(t, incarnation.GetBirthSequence())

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

func TestAuditReplayerRejectsUntypedAccountMetadata(t *testing.T) {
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
	_, err = replayer.Replay(&commonpb.Timestamp{Data: 2}, []*raftcmdpb.Order{transaction()})
	require.ErrorContains(t, err, "account does not match any account type pattern: rogue:1")
}
