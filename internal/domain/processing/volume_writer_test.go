package processing

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func TestAccountEffectsOrderOverlayCommitOrDiscard(t *testing.T) {
	t.Parallel()
	for _, commit := range []bool{false, true} {
		t.Run(map[bool]string{false: "discard", true: "commit"}[commit], func(t *testing.T) {
			t.Parallel()
			stubs := wireOverlayParent(gomock.NewController(t))
			overlay := newOrderOverlayScope(stubs.parent)
			effects := &AccountEffects{}
			key := domain.NewVolumeKey("ledger", "account", "USD", "")
			first := &raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(5), Output: commonpb.NewUint256FromUint64(5)}
			final := &raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(10), Output: commonpb.NewUint256FromUint64(5)}
			calls := 0
			stubs.volumes.onPut(func(actual domain.VolumeKey, value *raftcmdpb.VolumePair) {
				calls++
				require.Equal(t, key, actual)
				require.Equal(t, final, value)
			})
			require.NoError(t, effects.PutVolume(overlay, key, first))
			require.NoError(t, effects.PutVolume(overlay, key, final))
			require.Nil(t, effects.Volumes[key].Before)
			require.Equal(t, final, effects.Volumes[key].After)
			require.Zero(t, calls)
			if commit {
				require.NoError(t, overlay.Commit())
				require.Equal(t, 1, calls)
			} else {
				next := newOrderOverlayScope(stubs.parent)
				require.NoError(t, next.Commit())
				require.Zero(t, calls, "discarded order's writes must never reach parent")
			}
		})
	}
}

func TestAccountEffectsPropagatesCoveredReadError(t *testing.T) {
	t.Parallel()
	stubs := wireOverlayParent(gomock.NewController(t))
	overlay := newOrderOverlayScope(stubs.parent)
	failure := errors.New("covered volume read failed")
	stubs.volumes.getHook = func(domain.VolumeKey) (raftcmdpb.VolumePairReader, error) { return nil, failure }
	stubs.volumes.onPut(func(domain.VolumeKey, *raftcmdpb.VolumePair) { t.Fatal("failed capture must not write") })
	effects := &AccountEffects{}
	require.ErrorIs(t, effects.PutVolume(overlay, domain.NewVolumeKey("ledger", "account", "USD", ""), &raftcmdpb.VolumePair{}), failure)
	require.Empty(t, effects.Volumes)
}

func TestAccountEffectsCapturesFirstAndFinalValuesWithoutRepeatedRead(t *testing.T) {
	t.Parallel()
	stubs := wireOverlayParent(gomock.NewController(t))
	key := domain.NewVolumeKey("ledger", "account", "USD", "")
	original := &raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(5), Output: commonpb.NewUint256FromUint64(0)}
	reads := 0
	stubs.volumes.getHook = func(domain.VolumeKey) (raftcmdpb.VolumePairReader, error) {
		reads++

		return original.AsReader(), nil
	}
	effects := &AccountEffects{}
	zero := &raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(5), Output: commonpb.NewUint256FromUint64(5)}
	final := &raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(10), Output: commonpb.NewUint256FromUint64(5)}
	require.NoError(t, effects.PutVolume(stubs.parent, key, zero))
	require.NoError(t, effects.PutVolume(stubs.parent, key, final))
	require.Equal(t, 1, reads)
	require.Equal(t, original, effects.Volumes[key].Before)
	require.Equal(t, final, effects.Volumes[key].After)
	final.Input = commonpb.NewUint256FromUint64(100)
	require.Equal(t, uint64(10), effects.Volumes[key].After.GetInput().ToBigInt().Uint64(), "effects own their snapshots")
}

func TestAccountEffectsMetadataTracksLatestMutation(t *testing.T) {
	t.Parallel()
	stubs := wireOverlayParent(gomock.NewController(t))
	key := domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: "ledger", Account: "account"}, Key: "owner"}
	effects := &AccountEffects{}
	effects.PutMetadata(stubs.parent, key, commonpb.NewStringValue("old"))
	require.NoError(t, effects.DeleteMetadata(stubs.parent, key))
	require.True(t, effects.Metadata[key.AccountKey][key].Deleted)
	effects.PutMetadata(stubs.parent, key, commonpb.NewStringValue("new"))
	effect := effects.Metadata[key.AccountKey][key]
	require.False(t, effect.Deleted)
}

func TestProcessOrdersAccountEffectsResetBetweenOrders(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	scope := metadataCommandScope(t, ctrl)
	sink := NewMockSignalSink(ctrl)
	first := metadataScriptOrder(t, `set_account_meta(@users:alice,"k","v")`)
	second := metadataScriptOrder(t, `set_tx_meta("k","v")`)
	key := domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: "test-ledger", Account: "users:alice"}, Key: "k"}
	var firstEffects AccountEffects
	gomock.InOrder(
		sink.EXPECT().CompleteOrder(scope, first, gomock.Any(), gomock.Any()).DoAndReturn(func(_ Scope, _ *raftcmdpb.Order, _ *commonpb.Log, effects *AccountEffects) domain.Describable {
			require.NotNil(t, effects)
			firstEffects = *effects
			require.Contains(t, effects.Metadata[key.AccountKey], key)
			require.False(t, effects.Metadata[key.AccountKey][key].Deleted)
			require.Len(t, effects.Volumes, 2)

			return nil
		}),
		sink.EXPECT().CompleteOrder(scope, second, gomock.Any(), gomock.Any()).DoAndReturn(func(_ Scope, _ *raftcmdpb.Order, _ *commonpb.Log, effects *AccountEffects) domain.Describable {
			require.Empty(t, effects.Metadata, "preceding order metadata must not leak")
			require.Len(t, effects.Volumes, 2)
			require.Contains(t, firstEffects.Metadata[key.AccountKey], key, "earlier effects stay intact")

			return nil
		}),
	)
	processor, err := NewRequestProcessor(nil, 0)
	require.NoError(t, err)
	_, procErr := processor.ProcessOrders([]*raftcmdpb.Order{first, second}, mockFactory(scope), sink)
	require.NoError(t, procErr)
}

func TestPostingEffectsTemporaryZeroAndRefundKeepFirstPrior(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	scope := NewMockScope(ctrl)
	volumes := setupVolumesStub(scope)
	key := domain.NewVolumeKey("ledger", "account", "USD", "")
	original := &raftcmdpb.VolumePair{Input: commonpb.NewUint256FromUint64(5), Output: commonpb.NewUint256FromUint64(0)}
	current := map[domain.VolumeKey]*raftcmdpb.VolumePair{key: original}
	volumes.onGet(func(k domain.VolumeKey) (raftcmdpb.VolumePairReader, error) {
		if v := current[k]; v != nil {
			return v.AsReader(), nil
		}

		return nil, domain.ErrNotFound
	})
	volumes.onPut(func(k domain.VolumeKey, v *raftcmdpb.VolumePair) { current[k] = v })
	effects := &AccountEffects{}
	posting := &commonpb.Posting{Source: "account", Destination: "world", Asset: "USD", Amount: commonpb.NewUint256FromUint64(5)}
	require.NoError(t, applyPosting(scope, "ledger", posting, true, nil, effects))
	require.Equal(t, "5", effects.Volumes[key].After.GetOutput().ToBigInt().String())
	require.Equal(t, "5", effects.Volumes[key].After.GetInput().ToBigInt().String())
	posting.Source, posting.Destination = "world", "account"
	require.NoError(t, applyPosting(scope, "ledger", posting, true, nil, effects))
	require.Equal(t, original, effects.Volumes[key].Before)
	require.Equal(t, "10", effects.Volumes[key].After.GetInput().ToBigInt().String())
	require.Equal(t, "5", effects.Volumes[key].After.GetOutput().ToBigInt().String())
}

func TestAccountEffectsTransactionMetadataUsesEffectiveTimestamp(t *testing.T) {
	t.Parallel()
	for _, mirrored := range []bool{false, true} {
		t.Run(map[bool]string{false: "ordinary", true: "mirror"}[mirrored], func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			scope := metadataCommandScope(t, ctrl)
			effective := &commonpb.Timestamp{Data: 12}
			key := domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: "test-ledger", Account: "users:alice"}, Key: "k"}
			assertEffects := func(effects *AccountEffects, data *commonpb.LedgerLogPayload) {
				require.Contains(t, effects.Metadata[key.AccountKey], key)
				require.False(t, effects.Metadata[key.AccountKey][key].Deleted)
				var dates []*commonpb.Timestamp
				domain.VisitAccountWrites(data, &commonpb.Timestamp{Data: 22}, func(account string, at *commonpb.Timestamp) {
					if account == key.Account {
						dates = append(dates, at)
					}
				})
				require.NotEmpty(t, dates)
				for _, at := range dates {
					require.Equal(t, effective, at, "first usage follows the audited transaction date")
				}
			}
			if mirrored {
				ctx := &Context{Scope: scope, Boundaries: &raftcmdpb.LedgerBoundaries{NextTransactionId: 1}}
				data, err := processMirrorCreatedTransaction("test-ledger", &raftcmdpb.MirrorCreatedTransaction{
					TransactionId: 1, Timestamp: effective, AccountMetadata: map[string]*commonpb.MetadataMap{"users:alice": {Values: map[string]*commonpb.MetadataValue{"k": commonpb.NewStringValue("v")}}},
				}, &commonpb.Timestamp{Data: 22}, ctx)
				require.NoError(t, err)
				assertEffects(&ctx.AccountEffects, data)
			} else {
				order := metadataScriptOrder(t, `set_account_meta(@users:alice,"k","v")`)
				order.GetLedgerScoped().GetApply().GetCreateTransaction().Timestamp = effective
				sink := NewMockSignalSink(ctrl)
				sink.EXPECT().CompleteOrder(scope, order, gomock.Any(), gomock.Any()).DoAndReturn(func(_ Scope, _ *raftcmdpb.Order, log *commonpb.Log, effects *AccountEffects) domain.Describable {
					assertEffects(effects, log.GetPayload().GetApply().GetLog().GetData())

					return nil
				})
				processor, err := NewRequestProcessor(nil, 0)
				require.NoError(t, err)
				_, procErr := processor.ProcessOrders([]*raftcmdpb.Order{order}, mockFactory(scope), sink)
				require.NoError(t, procErr)
			}
		})
	}
}
