package state

import (
	"fmt"
	"io"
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
)

func TestAuditReplayerFinishTransfersTemporaryLogStore(t *testing.T) {
	t.Parallel()

	replayer, err := NewAuditReplayer(logging.Testing(), "test-cluster")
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

func TestAuditReplayerCacheRotationReloadsFromScratchStore(t *testing.T) {
	t.Parallel()

	replayer, err := NewAuditReplayer(logging.Testing(), "test-cluster")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, replayer.Close()) })

	_, err = replayer.Replay(&commonpb.Timestamp{Data: 1}, []*raftcmdpb.Order{
		createLedgerOrderWithAccountTypes("ledger", nil),
	})
	require.NoError(t, err)

	// Force two cache rotations so the ledger/boundary/volume rows are evicted
	// from both Gen0 and Gen1 and must be reloaded through the Pebble fallback.
	replayer.machine.Registry.Cache.CheckRotationNeeded(10000)
	replayer.machine.Registry.Cache.CheckRotationNeeded(20000)

	logs, err := replayer.Replay(&commonpb.Timestamp{Data: 2}, []*raftcmdpb.Order{{
		Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger: "ledger",
			Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{
				Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{CreateTransaction: &raftcmdpb.CreateTransactionOrder{
					Reference: "ref-1",
					Postings: []*commonpb.Posting{{
						Source:      "world",
						Destination: "users:alice",
						Asset:       "USD/2",
						Amount:      commonpb.NewUint256FromUint64(100),
					}},
				}},
			}},
		}},
	}})
	require.NoError(t, err)
	require.Len(t, logs, 1)

	// Evict again and send a second posting to the same account to prove
	// volume accumulation reloads the persisted value rather than resetting to 0.
	replayer.machine.Registry.Cache.CheckRotationNeeded(30000)
	replayer.machine.Registry.Cache.CheckRotationNeeded(40000)

	logs, err = replayer.Replay(&commonpb.Timestamp{Data: 3}, []*raftcmdpb.Order{{
		Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger: "ledger",
			Payload: &raftcmdpb.LedgerScopedOrder_Apply{Apply: &raftcmdpb.LedgerApplyOrder{
				Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{CreateTransaction: &raftcmdpb.CreateTransactionOrder{
					Reference: "ref-2",
					Postings: []*commonpb.Posting{{
						Source:      "world",
						Destination: "users:alice",
						Asset:       "USD/2",
						Amount:      commonpb.NewUint256FromUint64(50),
					}},
				}},
			}},
		}},
	}})
	require.NoError(t, err)
	require.Len(t, logs, 1)
	pcv := logs[0].GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction().GetPostCommitVolumes()
	aliceVol := pcv.GetVolumesByAccount()["users:alice"].FindVolume("USD/2", "")
	require.NotNil(t, aliceVol)
	gotIn, err := aliceVol.GetInput().ToBigInt()
	require.NoError(t, err)
	require.Equal(t, "150", gotIn.String())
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

func TestAuditReplayerConfiguredRotation(t *testing.T) {
	t.Parallel()

	cfg := DefaultAuditReplayConfig()
	cfg.RotationInterval = 1
	cfg.OtherBloomBytes = 0
	replayer, err := NewAuditReplayerWithConfig(logging.Testing(), "test-cluster", cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, replayer.Close()) })

	for i, ledger := range []string{"first", "second", "third"} {
		_, err := replayer.Replay(&commonpb.Timestamp{Data: uint64(i + 1)}, []*raftcmdpb.Order{
			createLedgerOrderWithAccountTypes(ledger, nil),
		})
		require.NoError(t, err)
	}

	require.Equal(t, uint64(2), replayer.machine.Registry.Cache.CurrentGeneration())
	key := domain.LedgerKey{Name: "first"}
	_, _, err = replayer.machine.Registry.Ledgers.GetKey(key)
	require.ErrorIs(t, err, domain.ErrNotFound)
	ledger, err := replayer.writeSet.Derived.Ledgers.Get(key)
	require.NoError(t, err)
	require.Equal(t, "first", ledger.GetName())
}
