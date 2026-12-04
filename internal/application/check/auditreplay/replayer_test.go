package auditreplay

import (
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func TestAuditReplayerCacheRotationReloadsFromScratchStore(t *testing.T) {
	t.Parallel()

	cfg := DefaultConfig()
	cfg.RotationInterval = 1
	replayer, replayCache, err := newInDirectory(t.Context(), logging.Testing(), cfg, t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, replayer.Close()) })

	_, err = replayer.Replay(&commonpb.Timestamp{Data: 1}, []*raftcmdpb.Order{
		createLedgerOrder("ledger"),
	})
	require.NoError(t, err)
	hasher := attributes.NewKeyHasher()
	ledgerID, _ := hasher.MakeKey(domain.LedgerKey{Name: "ledger"}.Bytes())
	_, present := replayCache.Ledgers.Get(ledgerID)
	require.True(t, present, "ledger must be cached before rotation")

	// Two proposals on other ledgers rotate both generations of the cache.
	advanceReplay(t, replayer, 2, "first", "second")
	_, present = replayCache.Ledgers.Get(ledgerID)
	require.False(t, present, "configured rotation must evict the ledger before replay reads it")

	logs, err := replayer.Replay(&commonpb.Timestamp{Data: 4}, []*raftcmdpb.Order{{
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
	volumeID, _ := hasher.MakeKey(domain.NewVolumeKey("ledger", "users:alice", "USD/2", "").Bytes())
	_, present = replayCache.Volumes.Get(volumeID)
	require.True(t, present, "volume must be cached before rotation")

	// Rotate again before updating the same volume; its old value is on disk.
	advanceReplay(t, replayer, 5, "third", "fourth")
	_, present = replayCache.Volumes.Get(volumeID)
	require.False(t, present, "configured rotation must evict the volume before the next posting")

	logs, err = replayer.Replay(&commonpb.Timestamp{Data: 7}, []*raftcmdpb.Order{{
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

func TestAuditReplayerDoesNotOpenPebble(t *testing.T) {
	t.Parallel()

	replayDir := t.TempDir()
	replayer, _, err := newInDirectory(t.Context(), logging.Testing(), DefaultConfig(), replayDir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, replayer.Close()) })

	_, err = replayer.Replay(&commonpb.Timestamp{Data: 1}, []*raftcmdpb.Order{{
		Type: &raftcmdpb.Order_SystemScoped{SystemScoped: &raftcmdpb.SystemScopedOrder{
			Payload: &raftcmdpb.SystemScopedOrder_CreateQueryCheckpoint{
				CreateQueryCheckpoint: &raftcmdpb.CreateQueryCheckpointOrder{},
			},
		}},
	}})
	require.NoError(t, err)

	entries, err := os.ReadDir(replayDir)
	require.NoError(t, err)
	require.Len(t, entries, 2, "only the ordered state and expected log spool may remain")
	names := []string{entries[0].Name(), entries[1].Name()}
	require.True(t, strings.HasPrefix(names[0], "expected-logs-"))
	require.True(t, strings.HasPrefix(names[1], "ordered-"))
}

func TestAuditReplayerConfiguredRotationWithoutBloom(t *testing.T) {
	t.Parallel()

	cfg := DefaultConfig()
	cfg.RotationInterval = 1
	cfg.OtherBloomBytes = 0
	replayer, replayCache, err := newInDirectory(t.Context(), logging.Testing(), cfg, t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, replayer.Close()) })

	advanceReplay(t, replayer, 1, "first")
	firstID, _ := attributes.NewKeyHasher().MakeKey(domain.LedgerKey{Name: "first"}.Bytes())
	_, present := replayCache.Ledgers.Get(firstID)
	require.True(t, present, "ledger must be cached before rotation")
	advanceReplay(t, replayer, 2, "second", "third")
	_, present = replayCache.Ledgers.Get(firstID)
	require.False(t, present, "configured rotation must evict the ledger before deletion")
	// At this point "first" is evicted from both generations. Deleting it
	// needs its persisted ledger info even when the Bloom filter is disabled.
	logs, err := replayer.Replay(&commonpb.Timestamp{Data: 4}, []*raftcmdpb.Order{{
		Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger: "first",
			Payload: &raftcmdpb.LedgerScopedOrder_DeleteLedger{
				DeleteLedger: &raftcmdpb.DeleteLedgerOrder{},
			},
		}},
	}})
	require.NoError(t, err)
	require.Len(t, logs, 1)
	require.NotNil(t, logs[0].GetPayload().GetDeleteLedger())
}

func advanceReplay(t *testing.T, replayer *Replayer, at uint64, names ...string) {
	t.Helper()
	for _, name := range names {
		_, err := replayer.Replay(&commonpb.Timestamp{Data: at}, []*raftcmdpb.Order{createLedgerOrder(name)})
		require.NoError(t, err)
		at++
	}
}

func createLedgerOrder(name string) *raftcmdpb.Order {
	return &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
		Ledger: name,
		Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{
			CreateLedger: &raftcmdpb.CreateLedgerOrder{},
		},
	}}}
}

func TestAuditReplayerStreamReadFailureDoesNotCommit(t *testing.T) {
	t.Parallel()

	replayer, _, err := newInDirectory(t.Context(), logging.Testing(), DefaultConfig(), t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, replayer.Close()) })

	at := &commonpb.Timestamp{Data: 1}
	const ledger = "stream-failure"
	readErr := errors.New("injected audit row read error")
	passes := 0
	_, err = replayer.ReplayStream(at, func(yield func(*raftcmdpb.Order) bool) error {
		passes++
		require.True(t, yield(createLedgerOrder(ledger)))
		if passes == 2 {
			return readErr
		}

		return nil
	})
	require.ErrorIs(t, err, readErr)
	require.Equal(t, 2, passes)

	logs, err := replayer.Replay(at, []*raftcmdpb.Order{createLedgerOrder(ledger)})
	require.NoError(t, err, "the failed stream must not leave the ledger committed")
	require.Len(t, logs, 1)
	require.Equal(t, uint64(1), logs[0].GetSequence())
}
