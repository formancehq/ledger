package admission

import (
	"math/big"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/pkg/actions"
)

func normalLifecycleMove(ledger, source, destination, asset, color string, amount int64) *servicepb.Request {
	p := actions.NewPosting(source, destination, big.NewInt(amount), asset)
	p.Color = color

	return actions.CreateTransactionAction(ledger, []*commonpb.Posting{p}, nil, nil)
}

func TestAdmitNormalAccountMetadataConversionUsesOwnCoverage(t *testing.T) {
	t.Parallel()
	for _, closeAndRefund := range []bool{false, true} {
		name := "remaining_colored_asset"
		if closeAndRefund {
			name = "closure_and_refund"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newMetadataReplayHarness(t)
			const ledger, account = "metadata-replay", "pool:one"
			key := domain.AccountKey{LedgerName: ledger, Account: account}
			usd := domain.NewVolumeKey(ledger, account, "USD", "")
			eur := domain.NewVolumeKey(ledger, account, "EUR", "RED")
			orders := []*servicepb.Request{
				normalLifecycleMove(ledger, "world", account, "USD", "", 5),
				normalLifecycleMove(ledger, "world", account, "EUR", "RED", 7),
				actions.SaveAccountMetadataAction(ledger, account, map[string]string{"owner": "old"}),
				normalLifecycleMove(ledger, account, "world", "USD", "", 5),
				actions.AddEphemeralAccountTypeAction(ledger, "pool", "pool:{id}"),
				actions.SaveAccountMetadataAction(ledger, account, map[string]string{"conversion": "yes"}),
			}
			if closeAndRefund {
				orders = append(orders,
					normalLifecycleMove(ledger, account, "world", "EUR", "RED", 7),
					normalLifecycleMove(ledger, "world", account, "USD", "", 3))
			}
			result, err := h.admission.Admit(attributedTestContext(t.Context()), servicepb.UnsignedApplyRequest("", orders...))
			require.NoError(t, err)
			require.Len(t, result.Logs, len(orders))
			// Prove the metadata conversion cannot rely on proposal-wide volume coverage.
			proposal := h.proposals[len(h.proposals)-1]
			bits := proposal.GetBatch().GetOrders()[5].GetTechnical().GetCoverageBits()
			owners := 0
			for i, attr := range proposal.GetExecutionPlan().GetAttributes() {
				selected := i/8 < len(bits) && bits[i/8]&(1<<uint(i%8)) != 0
				if !selected {
					continue
				}
				require.NotEqual(t, uint32(dal.SubAttrVolume), attr.GetAttrCode())
				if attr.GetAttrCode() == uint32(dal.SubAttrAccountIncarnation) {
					id, _ := attributes.MakeKey(key.Bytes())
					if string(attr.GetId().GetId()) == string(id[:]) {
						owners++
					}
				}
			}
			require.Equal(t, 1, owners, "the converting order must declare this account owner")
			current, err := h.admission.attrs.AccountIncarnation.Get(h.admission.store, key.Bytes())
			require.NoError(t, err)
			require.NotNil(t, current)
			require.Equal(t, commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL, current.GetPersistence())
			require.Empty(t, result.Logs[5].GetPayload().GetApply().GetLog().GetPurgedAccounts(), "the colored EUR cell still holds a balance")
			require.Contains(t, result.Logs[0].GetPayload().GetApply().GetLog().GetNewKeptVolumes(), &commonpb.TouchedVolume{Account: account, Asset: "USD"})
			require.Contains(t, result.Logs[1].GetPayload().GetApply().GetLog().GetNewKeptVolumes(), &commonpb.TouchedVolume{Account: account, Asset: "EUR", Color: "RED"})
			if closeAndRefund {
				require.Equal(t, uint64(1), current.GetVolumeCount())
				require.Equal(t, uint64(1), current.GetLiveVolumeCount())
				require.Equal(t, result.Logs[7].GetSequence(), current.GetBirthSequence())
				require.Equal(t, []string{account}, result.Logs[6].GetPayload().GetApply().GetLog().GetPurgedAccounts())
				require.Empty(t, result.Logs[7].GetPayload().GetApply().GetLog().GetPurgedAccounts())
				require.Contains(t, result.Logs[7].GetPayload().GetApply().GetLog().GetNewKeptVolumes(), &commonpb.TouchedVolume{Account: account, Asset: "USD"})
				volume, err := h.admission.attrs.Volume.Get(h.admission.store, usd.Bytes())
				require.NoError(t, err)
				require.Equal(t, "3", volume.GetInput().ToBigInt().String())
				require.Zero(t, volume.GetOutput().ToBigInt().Sign())
				volume, err = h.admission.attrs.Volume.Get(h.admission.store, eur.Bytes())
				require.NoError(t, err)
				require.Nil(t, volume)
			} else {
				require.Equal(t, result.Logs[0].GetSequence(), current.GetBirthSequence())
				require.Equal(t, uint64(2), current.GetVolumeCount())
				require.Equal(t, uint64(1), current.GetLiveVolumeCount())
			}
			for _, name := range []string{"owner", "conversion"} {
				metadata, err := h.admission.attrs.Metadata.Get(h.admission.store, (domain.MetadataKey{AccountKey: key, Key: name}).Bytes())
				require.NoError(t, err)
				if closeAndRefund {
					require.Nil(t, metadata)
				} else {
					require.NotNil(t, metadata)
				}
			}
		})
	}
}

func TestAdmitNormalAccountKeepsBirthAndEarliestUsageAcrossFinalChartChange(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	const ledger, account = "metadata-replay", "pool:dated"
	earlier := time.Date(2019, time.January, 1, 0, 0, 0, 0, time.UTC)
	later := earlier.AddDate(1, 0, 0)
	result, err := h.admission.Admit(attributedTestContext(t.Context()), servicepb.UnsignedApplyRequest("",
		actions.WithTimestamp(normalLifecycleMove(ledger, "world", account, "USD", "", 5), later),
		actions.WithTimestamp(normalLifecycleMove(ledger, "world", account, "USD", "", 2), earlier),
		normalLifecycleMove(ledger, account, "world", "USD", "", 7),
		actions.SaveAccountMetadataAction(ledger, account, map[string]string{"keep": "yes"}),
		actions.AddEphemeralAccountTypeAction(ledger, "pool", "pool:{id}")))
	require.NoError(t, err)
	key := domain.AccountKey{LedgerName: ledger, Account: account}
	current, err := h.admission.attrs.AccountIncarnation.Get(h.admission.store, key.Bytes())
	require.NoError(t, err)
	require.NotNil(t, current)
	require.Equal(t, commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL, current.GetPersistence())
	require.Equal(t, result.Logs[0].GetSequence(), current.GetBirthSequence())
	require.Equal(t, uint64(earlier.UnixMicro()), current.GetFirstUsage().GetData())
	require.Equal(t, uint64(1), current.GetVolumeCount())
	require.Zero(t, current.GetLiveVolumeCount())
	for _, log := range result.Logs {
		require.Empty(t, log.GetPayload().GetApply().GetLog().GetPurgedAccounts())
	}
	metadata, err := h.admission.attrs.Metadata.Get(h.admission.store, (domain.MetadataKey{AccountKey: key, Key: "keep"}).Bytes())
	require.NoError(t, err)
	require.Equal(t, commonpb.NewStringValue("yes"), metadata)
}

func TestAdmitNormalAccountRejectedBatchPreservesPriorState(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	const ledger, account = "metadata-replay", "pool:rollback"
	key := domain.NewVolumeKey(ledger, account, "USD", "")
	_, err := h.admission.Admit(attributedTestContext(t.Context()), servicepb.UnsignedApplyRequest("", normalLifecycleMove(ledger, "world", account, "USD", "", 10)))
	require.NoError(t, err)
	prior, err := h.admission.attrs.AccountIncarnation.Get(h.admission.store, key.AccountKey.Bytes())
	require.NoError(t, err)
	volume, err := h.admission.attrs.Volume.Get(h.admission.store, key.Bytes())
	require.NoError(t, err)
	_, err = h.admission.Admit(attributedTestContext(t.Context()), servicepb.UnsignedApplyRequest("",
		normalLifecycleMove(ledger, account, "world", "USD", "", 5),
		normalLifecycleMove(ledger, "world", account, "USD", "", 2),
		actions.AddEphemeralAccountTypeAction(ledger, "pool", "pool:{id}"),
		actions.SaveAccountMetadataAction(ledger, account, map[string]string{"uncommitted": "yes"}),
		normalLifecycleMove(ledger, account, "world", "USD", "", 8)))
	var insufficient *domain.ErrInsufficientFunds
	require.ErrorAs(t, err, &insufficient)
	require.Equal(t, account, insufficient.Account)
	require.Equal(t, "7", insufficient.Balance)
	current, readErr := h.admission.attrs.AccountIncarnation.Get(h.admission.store, key.AccountKey.Bytes())
	require.NoError(t, readErr)
	require.Equal(t, prior, current)
	finalVolume, readErr := h.admission.attrs.Volume.Get(h.admission.store, key.Bytes())
	require.NoError(t, readErr)
	require.Equal(t, volume, finalVolume)
	metadata, readErr := h.admission.attrs.Metadata.Get(h.admission.store, (domain.MetadataKey{AccountKey: key.AccountKey, Key: "uncommitted"}).Bytes())
	require.NoError(t, readErr)
	require.Nil(t, metadata)
}

func TestAdmitNormalAccountMixedRepeatedAndNewCells(t *testing.T) {
	t.Parallel()
	for _, asset := range []string{"AAA", "ZZZ"} {
		for _, persistence := range []commonpb.AccountTypePersistence{
			commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL,
			commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT,
		} {
			t.Run(asset+"/"+persistence.String(), func(t *testing.T) {
				t.Parallel()
				h := newMetadataReplayHarness(t)
				const ledger, account = "metadata-replay", "pool:mixed"
				key := domain.AccountKey{LedgerName: ledger, Account: account}
				mixed := actions.CreateTransactionAction(ledger, []*commonpb.Posting{
					actions.NewPosting("world", account, big.NewInt(2), "USD"),
					actions.NewPosting("world", account, big.NewInt(7), asset),
				}, nil, nil)
				result, err := h.admission.Admit(attributedTestContext(t.Context()), servicepb.UnsignedApplyRequest("",
					normalLifecycleMove(ledger, "world", account, "USD", "", 5),
					normalLifecycleMove(ledger, "world", account, "USD", "", 1),
					mixed,
					actions.AddAccountTypeWithPersistenceAction(ledger, "pool", "pool:{id}", persistence),
					actions.SaveAccountMetadataAction(ledger, account, map[string]string{"convert": "yes"})))
				if persistence == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT {
					// The unchanged TRANSIENT path uses the proposal's final chart:
					// neither newly created cell may finish the batch funded.
					var nonzero *domain.ErrTransientAccountNonZero
					require.ErrorAs(t, err, &nonzero)
					require.Len(t, nonzero.Accounts, 2)
					for _, cell := range nonzero.Accounts {
						require.Equal(t, account, cell.Account)
						require.Contains(t, []string{"USD", asset}, cell.Asset)
					}
					owner, readErr := h.admission.attrs.AccountIncarnation.Get(h.admission.store, key.Bytes())
					require.NoError(t, readErr)
					require.Nil(t, owner)
					for _, a := range []string{"USD", asset} {
						volume, readErr := h.admission.attrs.Volume.Get(h.admission.store, domain.NewVolumeKey(ledger, account, a, "").Bytes())
						require.NoError(t, readErr)
						require.Nil(t, volume)
					}

					return
				}
				require.NoError(t, err)
				current, err := h.admission.attrs.AccountIncarnation.Get(h.admission.store, key.Bytes())
				require.NoError(t, err)
				require.NotNil(t, current)
				require.Equal(t, result.Logs[0].GetSequence(), current.GetBirthSequence())
				require.Equal(t, persistence, current.GetPersistence())
				require.Equal(t, uint64(2), current.GetVolumeCount())
				require.Equal(t, uint64(2), current.GetLiveVolumeCount())
				mixedLog := result.Logs[2].GetPayload().GetApply().GetLog()
				require.Contains(t, mixedLog.GetNewKeptVolumes(), &commonpb.TouchedVolume{Account: account, Asset: asset})
				require.NotContains(t, mixedLog.GetNewKeptVolumes(), &commonpb.TouchedVolume{Account: account, Asset: "USD"})
				require.Empty(t, result.Logs[4].GetPayload().GetApply().GetLog().GetPurgedAccounts())
				for _, cell := range []struct{ asset, input string }{{"USD", "8"}, {asset, "7"}} {
					volume, err := h.admission.attrs.Volume.Get(h.admission.store, domain.NewVolumeKey(ledger, account, cell.asset, "").Bytes())
					require.NoError(t, err)
					require.NotNil(t, volume)
					require.Equal(t, cell.input, volume.GetInput().ToBigInt().String())
					require.Zero(t, volume.GetOutput().ToBigInt().Sign())
				}
				drained, err := h.admission.Admit(attributedTestContext(t.Context()), servicepb.UnsignedApplyRequest("",
					normalLifecycleMove(ledger, account, "world", "USD", "", 8),
					normalLifecycleMove(ledger, account, "world", asset, "", 7)))
				require.NoError(t, err)
				require.Empty(t, drained.Logs[0].GetPayload().GetApply().GetLog().GetPurgedAccounts())
				closed, err := h.admission.attrs.AccountIncarnation.Get(h.admission.store, key.Bytes())
				require.NoError(t, err)
				require.Nil(t, closed)
				require.Equal(t, []string{account}, drained.Logs[1].GetPayload().GetApply().GetLog().GetPurgedAccounts())
				for _, a := range []string{"USD", asset} {
					volume, err := h.admission.attrs.Volume.Get(h.admission.store, domain.NewVolumeKey(ledger, account, a, "").Bytes())
					require.NoError(t, err)
					require.Nil(t, volume)
				}
			})
		}
	}
}

func TestAdmitNormalAccountFutureTypeNameReusedAcrossPatterns(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	const ledger, first, second, ordinary = "metadata-replay", "first:one", "second:one", "ordinary"
	_, err := h.admission.Admit(attributedTestContext(t.Context()), servicepb.UnsignedApplyRequest("",
		actions.AddAccountTypeAction(ledger, "fallback", "{kind}:{id}"),
		actions.AddAccountTypeAction(ledger, "ordinary", ordinary)))
	require.NoError(t, err)
	result, err := h.admission.Admit(attributedTestContext(t.Context()), servicepb.UnsignedApplyRequest("",
		normalLifecycleMove(ledger, "world", first, "USD", "", 5),
		normalLifecycleMove(ledger, first, "world", "USD", "", 5),
		normalLifecycleMove(ledger, "world", second, "USD", "", 7),
		normalLifecycleMove(ledger, second, "world", "USD", "", 7),
		normalLifecycleMove(ledger, "world", ordinary, "USD", "", 3),
		normalLifecycleMove(ledger, "world", ordinary, "USD", "", 2),
		actions.AddEphemeralAccountTypeAction(ledger, "switch", "first:{id}"),
		actions.SaveAccountMetadataAction(ledger, first, map[string]string{"trigger": "first"}),
		actions.RemoveAccountTypeAction(ledger, "switch"),
		actions.AddEphemeralAccountTypeAction(ledger, "switch", "second:{id}"),
		actions.SaveAccountMetadataAction(ledger, second, map[string]string{"trigger": "second"}),
		normalLifecycleMove(ledger, ordinary, "world", "USD", "", 5)))
	require.NoError(t, err)
	require.Len(t, result.Logs, 12)
	for _, tc := range []struct {
		account string
		closing int
	}{{first, 7}, {second, 10}} {
		key := domain.NewVolumeKey(ledger, tc.account, "USD", "")
		owner, err := h.admission.attrs.AccountIncarnation.Get(h.admission.store, key.AccountKey.Bytes())
		require.NoError(t, err)
		require.Nil(t, owner)
		volume, err := h.admission.attrs.Volume.Get(h.admission.store, key.Bytes())
		require.NoError(t, err)
		require.Nil(t, volume)
		metadata, err := h.admission.attrs.Metadata.Get(h.admission.store, (domain.MetadataKey{AccountKey: key.AccountKey, Key: "trigger"}).Bytes())
		require.NoError(t, err)
		require.Nil(t, metadata)
		require.Equal(t, []string{tc.account}, result.Logs[tc.closing].GetPayload().GetApply().GetLog().GetPurgedAccounts())
	}
	ordinaryKey := domain.NewVolumeKey(ledger, ordinary, "USD", "")
	owner, err := h.admission.attrs.AccountIncarnation.Get(h.admission.store, ordinaryKey.AccountKey.Bytes())
	require.NoError(t, err)
	require.NotNil(t, owner)
	require.Equal(t, commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL, owner.GetPersistence())
	require.Equal(t, result.Logs[0].GetSequence(), owner.GetBirthSequence(), "ordinary accounts retain the proposal minimum birth sequence")
	require.Equal(t, uint64(1), owner.GetVolumeCount())
	require.Zero(t, owner.GetLiveVolumeCount())
	volume, err := h.admission.attrs.Volume.Get(h.admission.store, ordinaryKey.Bytes())
	require.NoError(t, err)
	require.Equal(t, "5", volume.GetInput().ToBigInt().String())
	require.Equal(t, "5", volume.GetOutput().ToBigInt().String())
	require.Contains(t, result.Logs[4].GetPayload().GetApply().GetLog().GetNewKeptVolumes(), &commonpb.TouchedVolume{Account: ordinary, Asset: "USD"})
	require.Contains(t, result.Logs[5].GetPayload().GetApply().GetLog().GetNewKeptVolumes(), &commonpb.TouchedVolume{Account: ordinary, Asset: "USD"}, "ordinary annotations retain proposal-wide new-cell attribution")
	require.Contains(t, result.Logs[11].GetPayload().GetApply().GetLog().GetNewKeptVolumes(), &commonpb.TouchedVolume{Account: ordinary, Asset: "USD"})
	require.Empty(t, result.Logs[11].GetPayload().GetApply().GetLog().GetPurgedAccounts())
}

func TestAdmitNormalAccountRemovingShadowingTypeUsesEphemeralPath(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	const ledger, account = "metadata-replay", "pool:one"
	_, err := h.admission.Admit(attributedTestContext(t.Context()), servicepb.UnsignedApplyRequest("",
		actions.AddEphemeralAccountTypeAction(ledger, "fallback", "{kind}:{id}"),
		actions.AddAccountTypeAction(ledger, "specific", "pool:{id}")))
	require.NoError(t, err)
	result, err := h.admission.Admit(attributedTestContext(t.Context()), servicepb.UnsignedApplyRequest("",
		normalLifecycleMove(ledger, "world", account, "USD", "", 5),
		normalLifecycleMove(ledger, account, "world", "USD", "", 5),
		actions.RemoveAccountTypeAction(ledger, "specific"),
		actions.SaveAccountMetadataAction(ledger, account, map[string]string{"trigger": "close"})))
	require.NoError(t, err)
	require.Equal(t, []string{account}, result.Logs[3].GetPayload().GetApply().GetLog().GetPurgedAccounts())
	key := domain.NewVolumeKey(ledger, account, "USD", "")
	owner, err := h.admission.attrs.AccountIncarnation.Get(h.admission.store, key.AccountKey.Bytes())
	require.NoError(t, err)
	require.Nil(t, owner)
	volume, err := h.admission.attrs.Volume.Get(h.admission.store, key.Bytes())
	require.NoError(t, err)
	require.Nil(t, volume)
}

func TestAdmitEphemeralConversionCountsPriorTransientCellAsNew(t *testing.T) {
	t.Parallel()
	for _, closeAndRefund := range []bool{false, true} {
		t.Run(map[bool]string{false: "retained", true: "closed_and_refunded"}[closeAndRefund], func(t *testing.T) {
			t.Parallel()
			h := newMetadataReplayHarness(t)
			const ledger, account = "metadata-replay", "pool:converted"
			transient := actions.AddAccountTypeAction(ledger, "pool", "pool:{id}")
			transient.GetAddAccountType().GetAccountType().Persistence = commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT
			_, err := h.admission.Admit(attributedTestContext(t.Context()), servicepb.UnsignedApplyRequest("", transient))
			require.NoError(t, err)
			requests := []*servicepb.Request{
				normalLifecycleMove(ledger, "world", account, "USD", "", 5),
				normalLifecycleMove(ledger, account, "world", "USD", "", 2),
				actions.RemoveAccountTypeAction(ledger, "pool"),
				actions.AddEphemeralAccountTypeAction(ledger, "pool", "pool:{id}"),
				normalLifecycleMove(ledger, "world", account, "USD", "", 2),
			}
			if closeAndRefund {
				requests = append(requests, normalLifecycleMove(ledger, account, "world", "USD", "", 5), normalLifecycleMove(ledger, "world", account, "USD", "", 1))
			}
			result, err := h.admission.Admit(attributedTestContext(t.Context()), servicepb.UnsignedApplyRequest("", requests...))
			require.NoError(t, err)
			key := domain.NewVolumeKey(ledger, account, "USD", "")
			owner, err := h.admission.attrs.AccountIncarnation.Get(h.admission.store, key.AccountKey.Bytes())
			require.NoError(t, err)
			require.NotNil(t, owner)
			require.Equal(t, uint64(1), owner.GetVolumeCount())
			require.Equal(t, uint64(1), owner.GetLiveVolumeCount())
			require.Contains(t, result.Logs[4].GetPayload().GetApply().GetLog().GetNewKeptVolumes(), &commonpb.TouchedVolume{Account: account, Asset: "USD"})
			volume, err := h.admission.attrs.Volume.Get(h.admission.store, key.Bytes())
			require.NoError(t, err)
			require.NotNil(t, volume)
			if closeAndRefund {
				require.Equal(t, result.Logs[6].GetSequence(), owner.GetBirthSequence())
				require.Equal(t, "1", volume.GetInput().ToBigInt().String())
				require.Zero(t, volume.GetOutput().ToBigInt().Sign())
				require.Equal(t, []string{account}, result.Logs[5].GetPayload().GetApply().GetLog().GetPurgedAccounts())
			} else {
				require.Equal(t, result.Logs[4].GetSequence(), owner.GetBirthSequence())
				require.Equal(t, "7", volume.GetInput().ToBigInt().String())
				require.Equal(t, "2", volume.GetOutput().ToBigInt().String())
			}
		})
	}
}

func TestAdmitEphemeralCandidateDoesNotReuseDrainedTransientExemption(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	const ledger, account = "metadata-replay", "pool:exemption"
	_, err := h.admission.Admit(attributedTestContext(t.Context()), servicepb.UnsignedApplyRequest("", normalLifecycleMove(ledger, "world", account, "USD", "", 5)))
	require.NoError(t, err)
	transient := actions.AddAccountTypeAction(ledger, "pool", "pool:{id}")
	transient.GetAddAccountType().GetAccountType().Persistence = commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT
	_, err = h.admission.Admit(attributedTestContext(t.Context()), servicepb.UnsignedApplyRequest("", transient))
	require.NoError(t, err)
	key := domain.NewVolumeKey(ledger, account, "USD", "")
	prior, err := h.admission.attrs.Volume.Get(h.admission.store, key.Bytes())
	require.NoError(t, err)
	_, err = h.admission.Admit(attributedTestContext(t.Context()), servicepb.UnsignedApplyRequest("",
		normalLifecycleMove(ledger, account, "world", "USD", "", 5),
		normalLifecycleMove(ledger, "world", account, "USD", "", 2),
		actions.RemoveAccountTypeAction(ledger, "pool"),
		actions.AddEphemeralAccountTypeAction(ledger, "pool", "pool:{id}")))
	var nonzero *domain.ErrTransientAccountNonZero
	require.ErrorAs(t, err, &nonzero)
	require.Equal(t, []domain.AccountAssetKey{{Account: account, Asset: "USD"}}, nonzero.Accounts)
	current, err := h.admission.attrs.Volume.Get(h.admission.store, key.Bytes())
	require.NoError(t, err)
	require.Equal(t, prior, current)
}
