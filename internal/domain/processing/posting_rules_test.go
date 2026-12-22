package processing

import (
	"math"
	"math/rand/v2"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// Compile-time strict equality check that maxPostingUint64 == math.MaxUint64.
var (
	_ [math.MaxUint64 - maxPostingUint64]struct{}
	_ [maxPostingUint64 - math.MaxUint64]struct{}
)

func TestPostingRules_DifferentialUint256(t *testing.T) {
	t.Parallel()

	edgeLimbs := []uint64{0, 1, 2, math.MaxUint64 - 2, math.MaxUint64 - 1, math.MaxUint64}
	var pairs [][2][4]uint64
	for _, a0 := range edgeLimbs {
		for _, b0 := range edgeLimbs {
			pairs = append(pairs,
				[2][4]uint64{{a0, 0, 0, 0}, {b0, 0, 0, 0}},
				[2][4]uint64{{a0, math.MaxUint64, math.MaxUint64, math.MaxUint64}, {b0, 0, 0, 0}},
				[2][4]uint64{{math.MaxUint64, a0, math.MaxUint64, b0}, {1, b0, 0, a0}},
			)
		}
	}

	rng := rand.New(rand.NewPCG(42, 99))
	for range 2000 {
		pairs = append(pairs, [2][4]uint64{
			{rng.Uint64(), rng.Uint64(), rng.Uint64(), rng.Uint64()},
			{rng.Uint64(), rng.Uint64(), rng.Uint64(), rng.Uint64()},
		})
	}

	for _, tc := range pairs {
		a := uint256.Int(tc[0])
		b := uint256.Int(tc[1])

		var expectedSum uint256.Int
		_, expectedOverflow := expectedSum.AddOverflow(&a, &b)

		gotSum, gotOverflow := AddUint256Checked(tc[0], tc[1])
		require.Equal(t, expectedOverflow, gotOverflow)
		require.Equal(t, [4]uint64(expectedSum), gotSum)
		require.Equal(t, a.Lt(&b), LtUint256(tc[0], tc[1]))
		require.Equal(t, b.Lt(&a), LtUint256(tc[1], tc[0]))

		for _, skip := range []bool{false, true} {
			for _, world := range []bool{false, true} {
				out, st := EvaluateSourceDebit(tc[0], tc[1], tc[0], skip, world)
				var expOut uint256.Int
				_, expOv := expOut.AddOverflow(&b, &a)
				switch {
				case !skip && !world && (expOv || a.Lt(&expOut)):
					require.Equal(t, PostingStatusInsufficientFunds, st)
					require.Equal(t, tc[1], out)
				case expOv:
					require.Equal(t, PostingStatusSourceOverflow, st)
					require.Equal(t, tc[1], out)
				default:
					require.Equal(t, PostingStatusOK, st)
					require.Equal(t, [4]uint64(expOut), out)
				}
			}
		}

		dstOut, dstSt := EvaluateDestCredit(tc[0], tc[1])
		if expectedOverflow {
			require.Equal(t, PostingStatusDestOverflow, dstSt)
			require.Equal(t, tc[0], dstOut)
		} else {
			require.Equal(t, PostingStatusOK, dstSt)
			require.Equal(t, [4]uint64(expectedSum), dstOut)
		}
	}
}

func FuzzAddUint256Checked(f *testing.F) {
	f.Add(uint64(0), uint64(0), uint64(0), uint64(0), uint64(0), uint64(0), uint64(0), uint64(0))
	f.Add(uint64(math.MaxUint64), uint64(math.MaxUint64), uint64(math.MaxUint64), uint64(math.MaxUint64), uint64(1), uint64(0), uint64(0), uint64(0))
	f.Fuzz(func(t *testing.T, a0, a1, a2, a3, b0, b1, b2, b3 uint64) {
		aLimbs := [4]uint64{a0, a1, a2, a3}
		bLimbs := [4]uint64{b0, b1, b2, b3}
		a := uint256.Int(aLimbs)
		b := uint256.Int(bLimbs)

		var expected uint256.Int
		_, expOv := expected.AddOverflow(&a, &b)

		got, gotOv := AddUint256Checked(aLimbs, bLimbs)
		require.Equal(t, expOv, gotOv)
		require.Equal(t, [4]uint64(expected), got)
		require.Equal(t, a.Lt(&b), LtUint256(aLimbs, bLimbs))
	})
}

func TestApplyPosting_SelfTransferAndDestOverflowAtomicity(t *testing.T) {
	t.Parallel()

	maxU256Proto := func() *commonpb.Uint256 {
		return &commonpb.Uint256{
			V0: math.MaxUint64,
			V1: math.MaxUint64,
			V2: math.MaxUint64,
			V3: math.MaxUint64,
		}
	}

	t.Run("self transfer preserves net balance with single Put", func(t *testing.T) {
		t.Parallel()

		ctrl := gomock.NewController(t)
		mockStore := NewMockScope(ctrl)
		key := domain.NewVolumeKey("l1", "alice", "USD/2", "")
		vol := &raftcmdpb.VolumePair{
			Input:  commonpb.NewUint256FromUint64(100),
			Output: commonpb.NewUint256FromUint64(40),
		}

		expectGetVolume(mockStore, key, vol.AsReader(), nil)
		expectPutVolume(t, mockStore, key, &raftcmdpb.VolumePair{
			Input:  commonpb.NewUint256FromUint64(160),
			Output: commonpb.NewUint256FromUint64(100),
		})

		err := applyPosting(mockStore, "l1", &commonpb.Posting{
			Source:      "alice",
			Destination: "alice",
			Asset:       "USD/2",
			Amount:      commonpb.NewUint256FromUint64(60),
		}, false, nil)
		require.Nil(t, err)
	})

	t.Run("self transfer insufficient funds performs zero Put", func(t *testing.T) {
		t.Parallel()

		ctrl := gomock.NewController(t)
		mockStore := NewMockScope(ctrl)
		key := domain.NewVolumeKey("l1", "alice", "USD/2", "")
		vol := &raftcmdpb.VolumePair{
			Input:  commonpb.NewUint256FromUint64(50),
			Output: commonpb.NewUint256FromUint64(10),
		}

		expectGetVolume(mockStore, key, vol.AsReader(), nil)

		err := applyPosting(mockStore, "l1", &commonpb.Posting{
			Source:      "alice",
			Destination: "alice",
			Asset:       "USD/2",
			Amount:      commonpb.NewUint256FromUint64(41),
		}, false, nil)
		var insuff *domain.ErrInsufficientFunds
		require.ErrorAs(t, err, &insuff)
	})

	t.Run("self transfer input overflow performs zero Put", func(t *testing.T) {
		t.Parallel()

		ctrl := gomock.NewController(t)
		mockStore := NewMockScope(ctrl)
		key := domain.NewVolumeKey("l1", "alice", "USD/2", "")
		vol := &raftcmdpb.VolumePair{
			Input:  maxU256Proto(),
			Output: commonpb.NewUint256FromUint64(0),
		}

		expectGetVolume(mockStore, key, vol.AsReader(), nil)

		err := applyPosting(mockStore, "l1", &commonpb.Posting{
			Source:      "alice",
			Destination: "alice",
			Asset:       "USD/2",
			Amount:      commonpb.NewUint256FromUint64(1),
		}, false, nil)
		var ov *domain.ErrVolumeOverflow
		require.ErrorAs(t, err, &ov)
		require.Equal(t, "input", ov.Side)
	})

	t.Run("distinct account destination overflow performs zero Put", func(t *testing.T) {
		t.Parallel()

		ctrl := gomock.NewController(t)
		mockStore := NewMockScope(ctrl)
		srcKey := domain.NewVolumeKey("l1", "alice", "USD/2", "")
		dstKey := domain.NewVolumeKey("l1", "bob", "USD/2", "")
		srcVol := &raftcmdpb.VolumePair{
			Input:  commonpb.NewUint256FromUint64(100),
			Output: commonpb.NewUint256FromUint64(0),
		}
		dstVol := &raftcmdpb.VolumePair{
			Input:  maxU256Proto(),
			Output: commonpb.NewUint256FromUint64(0),
		}

		expectGetVolume(mockStore, srcKey, srcVol.AsReader(), nil)
		expectGetVolume(mockStore, dstKey, dstVol.AsReader(), nil)

		err := applyPosting(mockStore, "l1", &commonpb.Posting{
			Source:      "alice",
			Destination: "bob",
			Asset:       "USD/2",
			Amount:      commonpb.NewUint256FromUint64(1),
		}, false, nil)
		var ov *domain.ErrVolumeOverflow
		require.ErrorAs(t, err, &ov)
		require.Equal(t, "input", ov.Side)
	})
}

func BenchmarkPostingArithmetic(b *testing.B) {
	a64 := [4]uint64{1_000_000, 0, 0, 0}
	b64 := [4]uint64{250_000, 0, 0, 0}
	a64U256 := uint256.Int(a64)
	b64U256 := uint256.Int(b64)

	aLimbs := [4]uint64{math.MaxUint64 - 5, 12345, 0, 0}
	bLimbs := [4]uint64{10, 99999, 0, 0}
	aU256 := uint256.Int(aLimbs)
	bU256 := uint256.Int(bLimbs)

	b.Run("AddUint256Checked_64Bit", func(b *testing.B) {
		var sink [4]uint64
		var ov bool
		for b.Loop() {
			sink, ov = AddUint256Checked(a64, b64)
		}
		_, _ = sink, ov
	})

	b.Run("HolimanUint256_AddOverflow_64Bit", func(b *testing.B) {
		var sink uint256.Int
		var ov bool
		for b.Loop() {
			_, ov = sink.AddOverflow(&a64U256, &b64U256)
		}
		_, _ = sink, ov
	})

	b.Run("AddUint256Checked_MultiLimb", func(b *testing.B) {
		var sink [4]uint64
		var ov bool
		for b.Loop() {
			sink, ov = AddUint256Checked(aLimbs, bLimbs)
		}
		_, _ = sink, ov
	})

	b.Run("HolimanUint256_AddOverflow_MultiLimb", func(b *testing.B) {
		var sink uint256.Int
		var ov bool
		for b.Loop() {
			_, ov = sink.AddOverflow(&aU256, &bU256)
		}
		_, _ = sink, ov
	})
}

func BenchmarkApplyPosting(b *testing.B) {
	srcKey := domain.NewVolumeKey("l1", "alice", "USD/2", "")
	dstKey := domain.NewVolumeKey("l1", "bob", "USD/2", "")
	worldKey := domain.NewVolumeKey("l1", "world", "USD/2", "")

	newScope := func() *benchScope {
		vols := map[domain.VolumeKey]*raftcmdpb.VolumePair{
			srcKey:   {Input: commonpb.NewUint256FromUint64(math.MaxUint64), Output: commonpb.NewUint256FromUint64(0)},
			dstKey:   {Input: commonpb.NewUint256FromUint64(0), Output: commonpb.NewUint256FromUint64(0)},
			worldKey: {Input: commonpb.NewUint256FromUint64(0), Output: commonpb.NewUint256FromUint64(0)},
		}

		return &benchScope{
			volumes: &kindStub[domain.VolumeKey, *raftcmdpb.VolumePair, raftcmdpb.VolumePairReader]{
				getHook: func(k domain.VolumeKey) (raftcmdpb.VolumePairReader, error) {
					v, ok := vols[k]
					if !ok {
						return nil, domain.ErrNotFound
					}

					return v.AsReader(), nil
				},
				putHook: func(k domain.VolumeKey, v *raftcmdpb.VolumePair) {
					vols[k] = v
				},
			},
		}
	}

	b.Run("UserTransfer", func(b *testing.B) {
		s := newScope()
		posting := &commonpb.Posting{
			Source:      "alice",
			Destination: "bob",
			Asset:       "USD/2",
			Amount:      commonpb.NewUint256FromUint64(1),
		}
		for b.Loop() {
			if err := applyPosting(s, "l1", posting, false, nil); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("WorldTransfer", func(b *testing.B) {
		s := newScope()
		posting := &commonpb.Posting{
			Source:      "world",
			Destination: "bob",
			Asset:       "USD/2",
			Amount:      commonpb.NewUint256FromUint64(1),
		}
		for b.Loop() {
			if err := applyPosting(s, "l1", posting, false, nil); err != nil {
				b.Fatal(err)
			}
		}
	})
}
