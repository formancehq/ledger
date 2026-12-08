package numscript

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"

	numscriptlib "github.com/formancehq/numscript"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func TestCheckpointStore_MutableReadAttempted(t *testing.T) {
	t.Parallel()
	forced := NewCheckpointStore(NewStore(newFakeSource().build(t), true), nil, true)
	_, err := forced.GetBalances(context.Background(), numscriptlib.BalanceQuery{{Account: "a", Asset: "USD/2"}})
	require.NoError(t, err)
	require.False(t, forced.MutableReadAttempted())
	_, err = forced.GetAccountsMetadata(context.Background(), numscriptlib.MetadataQuery{{Account: "a", Keys: []string{"k"}}})
	require.NoError(t, err)
	require.True(t, forced.MutableReadAttempted())

	failure := errors.New("read failed")
	failed := NewCheckpointStore(NewStore(newFakeSource().withBalanceError(failure).build(t), false), nil, false)
	_, err = failed.GetBalances(context.Background(), numscriptlib.BalanceQuery{{Account: "a", Asset: "USD/2"}})
	require.ErrorIs(t, err, failure)
	require.True(t, failed.MutableReadAttempted())
}

func TestCheckpointStore_BatchesAndRepeatedReads(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	query := numscriptlib.BalanceQuery{{Account: "treasury", Asset: "USD/2"}}
	inner := NewStore(newFakeSource().withBalance("treasury", "USD/2", 100).build(t), false)
	admission := NewCheckpointStore(inner, nil, false)
	_, err := admission.GetBalances(ctx, query)
	require.NoError(t, err)
	_, err = admission.GetBalances(ctx, query)
	require.NoError(t, err)
	require.Len(t, admission.Checkpoints(), 1)
	require.Len(t, admission.Checkpoints()[0], 8)

	apply := NewCheckpointStore(inner, admission.Checkpoints(), false)
	_, err = apply.GetBalances(ctx, query)
	require.NoError(t, err)
	require.NoError(t, apply.Complete())
	_, err = apply.GetBalances(ctx, query)
	require.NoError(t, err)
	require.NoError(t, apply.Complete())
}

type mutableCheckpointSource struct{ balance *big.Int }

func (s *mutableCheckpointSource) Balance(_, _, _ string) (*big.Int, error) { return s.balance, nil }
func (*mutableCheckpointSource) Metadata(_, _ string) (string, bool, error) { return "", false, nil }

func TestCheckpointStore_RepeatedKeyChangedValueIsStale(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	query := numscriptlib.BalanceQuery{{Account: "treasury", Asset: "USD/2"}}
	admission := NewCheckpointStore(NewStore(&mutableCheckpointSource{balance: big.NewInt(100)}, false), nil, false)
	_, err := admission.GetBalances(ctx, query)
	require.NoError(t, err)
	applySource := &mutableCheckpointSource{balance: big.NewInt(100)}
	apply := NewCheckpointStore(NewStore(applySource, false), admission.Checkpoints(), false)
	_, err = apply.GetBalances(ctx, query)
	require.NoError(t, err)
	applySource.balance = big.NewInt(200)
	_, err = apply.GetBalances(ctx, query)
	require.ErrorIs(t, err, domain.ErrStaleInputsResolution)
}

func TestCheckpointStore_BatchOrderDoesNotChangeDigest(t *testing.T) {
	t.Parallel()
	inner := NewStore(newFakeSource().withBalance("a", "USD/2", 100).withBalance("b", "USD/2", 200).build(t), false)
	first := NewCheckpointStore(inner, nil, false)
	second := NewCheckpointStore(inner, nil, false)
	_, err := first.GetBalances(context.Background(), numscriptlib.BalanceQuery{{Account: "a", Asset: "USD/2"}, {Account: "b", Asset: "USD/2"}})
	require.NoError(t, err)
	_, err = second.GetBalances(context.Background(), numscriptlib.BalanceQuery{{Account: "b", Asset: "USD/2"}, {Account: "a", Asset: "USD/2"}})
	require.NoError(t, err)
	require.Equal(t, first.Checkpoints(), second.Checkpoints())
}

func TestCheckpointStore_MetadataBatchBindsAbsence(t *testing.T) {
	t.Parallel()
	query := numscriptlib.MetadataQuery{{Account: "config", Keys: []string{"existing", "missing"}}}
	admission := NewCheckpointStore(NewStore(newFakeSource().withMetadata("config", "existing", "treasury").build(t), false), nil, false)
	_, err := admission.GetAccountsMetadata(context.Background(), query)
	require.NoError(t, err)
	require.Len(t, admission.Checkpoints(), 1)
	matching := NewCheckpointStore(NewStore(newFakeSource().withMetadata("config", "existing", "treasury").build(t), false), admission.Checkpoints(), false)
	_, err = matching.GetAccountsMetadata(context.Background(), query)
	require.NoError(t, err)
	require.NoError(t, matching.Complete())

	apply := NewCheckpointStore(NewStore(newFakeSource().withMetadata("config", "existing", "treasury").withMetadata("config", "missing", "reserve").build(t), false), admission.Checkpoints(), false)
	_, err = apply.GetAccountsMetadata(context.Background(), query)
	require.ErrorIs(t, err, domain.ErrStaleInputsResolution)
}

func TestCheckpointWireSize(t *testing.T) {
	t.Parallel()
	for _, count := range []int{1, 2, 10, 100} {
		observations := make([]*raftcmdpb.InputObservation, count)
		checkpoints := make([][]byte, count)
		for i := range observations {
			observations[i] = &raftcmdpb.InputObservation{
				Account: fmt.Sprintf("accounts:treasury:%03d", i), Asset: "USD/2", ValueHash: make([]byte, 32),
			}
			checkpoints[i] = make([]byte, 8)
		}
		current := (&raftcmdpb.OrderTechnical{InputsResolutionHash: make([]byte, 32), InputObservations: observations}).SizeVT()
		candidate := (&raftcmdpb.OrderTechnical{InputCheckpoints: checkpoints}).SizeVT()
		proposalSize := func(technical *raftcmdpb.OrderTechnical) int {
			return (&raftcmdpb.Proposal{Payload: &raftcmdpb.Proposal_Batch{Batch: &raftcmdpb.ExecutionBatch{
				Orders: []*raftcmdpb.Order{{Technical: technical}},
			}}}).SizeVT()
		}
		currentProposal := proposalSize(&raftcmdpb.OrderTechnical{InputsResolutionHash: make([]byte, 32), InputObservations: observations})
		candidateProposal := proposalSize(&raftcmdpb.OrderTechnical{InputCheckpoints: checkpoints})
		t.Logf("distinct inputs=%d: technical %d -> %d bytes; proposal %d -> %d bytes", count, current, candidate, currentProposal, candidateProposal)
	}
	currentRepeated := (&raftcmdpb.OrderTechnical{InputsResolutionHash: make([]byte, 32), InputObservations: []*raftcmdpb.InputObservation{{Account: "treasury", Asset: "USD/2", ValueHash: make([]byte, 32)}}}).SizeVT()
	repeated := [][]byte{make([]byte, 8)}
	candidateRepeated := (&raftcmdpb.OrderTechnical{InputCheckpoints: repeated}).SizeVT()
	t.Logf("100 repeated reads of one input: current=%d bytes candidate=%d bytes", currentRepeated, candidateRepeated)
}

type checkpointBenchmarkSource struct{}

func (checkpointBenchmarkSource) Balance(_, _, _ string) (*big.Int, error) {
	return big.NewInt(1000), nil
}

func (checkpointBenchmarkSource) Metadata(_, _ string) (string, bool, error) {
	return "treasury", true, nil
}

func BenchmarkResolutionBinding(b *testing.B) {
	const script = `vars { account $src = meta(@config, "payout_account")
 monetary $amt = balance($src, USD/2) }
send $amt (source = $src destination = @merchant)`
	cache := NewNumscriptCache(16)
	parsed, parseErr := cache.GetOrParse(script)
	if parseErr != nil {
		b.Fatal(parseErr)
	}
	for _, mode := range []string{"observations", "distinct_inputs"} {
		b.Run(mode, func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				store := NewStore(checkpointBenchmarkSource{}, false)
				var resolver numscriptlib.Store
				if mode == "observations" {
					recording := NewRecordingStore(store, false)
					resolver = recording
					_, resolveErr := SafeResolveDependencies(parsed, context.Background(), nil, resolver)
					if resolveErr != nil {
						b.Fatal(resolveErr)
					}
					_ = recording.Hash()
					_ = recording.Observations()
				} else {
					checkpointing := NewCheckpointStore(store, nil, false)
					resolver = checkpointing
					_, resolveErr := SafeResolveDependencies(parsed, context.Background(), nil, resolver)
					if resolveErr != nil {
						b.Fatal(resolveErr)
					}
					_ = checkpointing.Checkpoints()
				}
			}
		})
	}
}
