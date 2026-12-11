package numscript

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"strings"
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
	admissionSource := &mutableCheckpointSource{balance: big.NewInt(100)}
	admission = NewCheckpointStore(NewStore(admissionSource, false), nil, false)
	_, err = admission.GetBalances(ctx, query)
	require.NoError(t, err)
	admissionSource.balance = big.NewInt(200)
	_, err = admission.GetBalances(ctx, query)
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

func TestCheckpointStore_ChainedBatchesDetectChangedLaterInput(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	firstQuery := numscriptlib.BalanceQuery{{Account: "a", Asset: "USD/2"}}
	secondQuery := numscriptlib.BalanceQuery{{Account: "b", Asset: "USD/2"}}
	admission := NewCheckpointStore(NewStore(newFakeSource().withBalance("a", "USD/2", 100).withBalance("b", "USD/2", 200).build(t), false), nil, false)
	_, err := admission.GetBalances(ctx, firstQuery)
	require.NoError(t, err)
	_, err = admission.GetBalances(ctx, secondQuery)
	require.NoError(t, err)
	require.Len(t, admission.Checkpoints(), 2)
	require.Equal(t, "6a2af3755a0b2ab7", hex.EncodeToString(admission.Checkpoints()[1]), "checkpoint wire format changed")

	apply := NewCheckpointStore(NewStore(newFakeSource().withBalance("a", "USD/2", 100).withBalance("b", "USD/2", 201).build(t), false), admission.Checkpoints(), false)
	_, err = apply.GetBalances(ctx, firstQuery)
	require.NoError(t, err)
	_, err = apply.GetBalances(ctx, secondQuery)
	require.ErrorIs(t, err, domain.ErrStaleInputsResolution)
	require.Len(t, apply.Checkpoints(), 1)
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
	for _, mode := range []string{"aggregate_hash", "distinct_inputs"} {
		b.Run(mode, func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				store := NewStore(checkpointBenchmarkSource{}, false)
				var resolver numscriptlib.Store
				if mode == "aggregate_hash" {
					recording := NewRecordingStore(store, false)
					resolver = recording
					_, resolveErr := SafeResolveDependencies(parsed, context.Background(), nil, resolver)
					if resolveErr != nil {
						b.Fatal(resolveErr)
					}
					_ = recording.Hash()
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

// BenchmarkResolutionBindingCardinality measures the admission resolution path
// at distinct and repeated input counts; run it with -benchmem for allocations.
func BenchmarkResolutionBindingCardinality(b *testing.B) {
	for _, count := range []int{1, 8, 32} {
		for _, repeated := range []bool{false, true} {
			var script strings.Builder
			script.WriteString("vars {\n")
			for i := range count {
				account := i
				if repeated {
					account = 0
				}
				fmt.Fprintf(&script, "monetary $m%d = balance(@account%d, USD/2)\n", i, account)
			}
			script.WriteString("}\nsend $m0 (source = @world destination = @merchant)")
			cache := NewNumscriptCache(16)
			parsed, err := cache.GetOrParse(script.String())
			if err != nil {
				b.Fatal(err)
			}
			for _, mode := range []string{"aggregate_hash", "checkpoints"} {
				b.Run(fmt.Sprintf("count=%d/repeated=%t/%s", count, repeated, mode), func(b *testing.B) {
					b.ReportAllocs()
					for range b.N {
						store := NewStore(checkpointBenchmarkSource{}, false)
						if mode == "aggregate_hash" {
							recording := NewRecordingStore(store, false)
							_, err := SafeResolveDependencies(parsed, context.Background(), nil, recording)
							if err != nil {
								b.Fatal(err)
							}
							order := &raftcmdpb.Order{Technical: &raftcmdpb.OrderTechnical{InputsResolutionHash: recording.Hash()}}
							encoded, marshalErr := order.MarshalVT()
							if marshalErr != nil {
								b.Fatal(marshalErr)
							}
							b.ReportMetric(float64(len(encoded)), "technical-bytes")
						} else {
							checkpoints := NewCheckpointStore(store, nil, false)
							_, err := SafeResolveDependencies(parsed, context.Background(), nil, checkpoints)
							if err != nil {
								b.Fatal(err)
							}
							order := &raftcmdpb.Order{Technical: &raftcmdpb.OrderTechnical{InputCheckpoints: checkpoints.Checkpoints()}}
							encoded, marshalErr := order.MarshalVT()
							if marshalErr != nil {
								b.Fatal(marshalErr)
							}
							b.ReportMetric(float64(len(encoded)), "technical-bytes")
						}
					}
				})
			}
		}
	}
}

func TestCheckpointProposalSizeAtRepresentativeCardinality(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		repeated bool
		maxBytes int
	}{
		{name: "distinct", maxBytes: 400},
		{name: "repeated", repeated: true, maxBytes: 16},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var script strings.Builder
			script.WriteString("vars {\n")
			for i := range 32 {
				account := i
				if tc.repeated {
					account = 0
				}
				fmt.Fprintf(&script, "monetary $m%d = balance(@account%d, USD/2)\n", i, account)
			}
			script.WriteString("}\nsend $m0 (source = @world destination = @merchant)")
			cache := NewNumscriptCache(16)
			parsed, err := cache.GetOrParse(script.String())
			require.NoError(t, err)
			checkpoints := NewCheckpointStore(NewStore(checkpointBenchmarkSource{}, false), nil, false)
			_, resolveErr := SafeResolveDependencies(parsed, context.Background(), nil, checkpoints)
			require.NoError(t, resolveErr)
			order := &raftcmdpb.Order{Technical: &raftcmdpb.OrderTechnical{InputCheckpoints: checkpoints.Checkpoints()}}
			encoded, marshalErr := order.MarshalVT()
			require.NoError(t, marshalErr)
			require.LessOrEqual(t, len(encoded), tc.maxBytes)
			if tc.repeated {
				require.Len(t, checkpoints.Checkpoints(), 1)
			} else {
				require.Len(t, checkpoints.Checkpoints(), 32)
			}
		})
	}
}
