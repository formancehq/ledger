package admission

import (
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/application/check"
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/pkg/actions"
)

func TestAdmitEphemeralRecreationClearsMetadataBeforeScriptResolution(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	const ledger, account = "metadata-replay", "clearing:one"
	admit := func(requests ...*servicepb.Request) *domain.ApplyResult {
		t.Helper()
		result, err := h.admission.Admit(attributedTestContext(t.Context()), servicepb.UnsignedApplyRequest("", requests...))
		require.NoError(t, err)

		return result
	}
	move := func(source, destination string) *servicepb.Request {
		return actions.CreateTransactionAction(ledger, []*commonpb.Posting{actions.NewPosting(source, destination, big.NewInt(5), "USD")}, nil, nil)
	}
	admit(actions.AddEphemeralAccountTypeAction(ledger, "clearing", "clearing:{id}"), actions.AddAccountTypeAction(ledger, "destination", "destination"))
	admit(move("world", account), actions.SaveAccountMetadataAction(ledger, account, map[string]string{"owner": "old"}))
	accountKey := domain.AccountKey{LedgerName: ledger, Account: account}
	prior, err := h.admission.attrs.AccountIncarnation.Get(h.admission.store, accountKey.Bytes())
	require.NoError(t, err)
	_, err = h.admission.Admit(attributedTestContext(t.Context()), servicepb.UnsignedApplyRequest("", move(account, "world"), move("world", account), actions.CreateScriptTransactionAction(ledger, `vars { account $dest = meta(@clearing:one, "owner") }
send [USD 1] (source = @clearing:one destination = $dest)`, nil, nil)))
	require.Error(t, err, "dependency discovery must see absent metadata after closure, rather than the old incarnation's owner")
	require.ErrorContains(t, err, "owner")
	// The script must resolve the new lifetime's metadata, without stale input
	// checkpoints caused by the old lifetime or an earlier same-batch write.
	result := admit(move(account, "world"), move("world", account), actions.SaveAccountMetadataAction(ledger, account, map[string]string{"owner": "destination"}),
		actions.CreateScriptTransactionAction(ledger, `vars { account $dest = meta(@clearing:one, "owner") }
send [USD 1] (source = @clearing:one destination = $dest)`, nil, nil))
	require.Len(t, result.Logs, 4)
	current, err := h.admission.attrs.AccountIncarnation.Get(h.admission.store, accountKey.Bytes())
	require.NoError(t, err)
	require.Greater(t, current.GetBirthSequence(), prior.GetBirthSequence())
	volume, err := h.admission.attrs.Volume.Get(h.admission.store, domain.NewVolumeKey(ledger, account, "USD", "").Bytes())
	require.NoError(t, err)
	require.Equal(t, "5", volume.GetInput().ToBigInt().String())
	require.Equal(t, "1", volume.GetOutput().ToBigInt().String())
}

func TestBatchBalanceReadsAreCachedWithoutAliasing(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	const ledger, account = "metadata-replay", "cached"
	writeVolume(t, h.admission, ledger, account, "USD", 10, 5)
	newSource := func() admissionValueSource {
		effects := newBatchEffects()

		return admissionValueSource{admission: h.admission, ledgerName: ledger, effects: effects}
	}
	source := newSource()
	balance, err := source.Balance(account, "USD", "")
	require.NoError(t, err)
	require.Equal(t, "5", balance.String())
	balance.SetInt64(999) // A resolver must not mutate the memoized base.
	writeVolume(t, h.admission, ledger, account, "USD", 20, 5)
	key := domain.NewVolumeKey(ledger, account, "USD", "")
	source.effects.addBalanceDelta(key, big.NewInt(2))
	balance, err = source.Balance(account, "USD", "")
	require.NoError(t, err)
	require.Equal(t, "7", balance.String(), "same-batch reads reuse the original base and apply current deltas")
	fresh := newSource()
	balance, err = fresh.Balance(account, "USD", "")
	require.NoError(t, err)
	require.Equal(t, "15", balance.String(), "a new admission attempt must read a fresh base")
	balance, err = source.Balance(account, "USD", "RED")
	require.NoError(t, err)
	require.Zero(t, balance.Sign(), "a different color has a separate cache entry")
}

func TestAdmitChartConversionTracksEarlierNormalWrites(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	const ledger, account = "metadata-replay", "clearing:one"
	move := func(source, destination string) *servicepb.Request {
		return actions.CreateTransactionAction(ledger, []*commonpb.Posting{actions.NewPosting(source, destination, big.NewInt(5), "USD")}, nil, nil)
	}
	_, err := h.admission.Admit(attributedTestContext(t.Context()), servicepb.UnsignedApplyRequest("",
		move("world", account), actions.SaveAccountMetadataAction(ledger, account, map[string]string{"owner": "destination"})))
	require.NoError(t, err)
	_, err = h.admission.Admit(attributedTestContext(t.Context()), servicepb.UnsignedApplyRequest("",
		move(account, "world"), actions.AddEphemeralAccountTypeAction(ledger, "clearing", "clearing:{id}"),
		actions.SaveAccountMetadataAction(ledger, account, map[string]string{"trigger": "closure"}), move("world", account),
		actions.CreateScriptTransactionAction(ledger, `vars { account $dest = meta(@clearing:one, "owner") }
send [USD 1] (source = @clearing:one destination = $dest)`, nil, nil)))
	require.ErrorContains(t, err, "owner", "conversion must include the earlier normal drain and discard the old metadata before discovery")
	// Exercise apply as well as discovery: after the converted zero-balance
	// lifetime closes, only metadata written to the replacement may resolve.
	result, err := h.admission.Admit(attributedTestContext(t.Context()), servicepb.UnsignedApplyRequest("",
		move(account, "world"), actions.AddEphemeralAccountTypeAction(ledger, "clearing", "clearing:{id}"),
		actions.SaveAccountMetadataAction(ledger, account, map[string]string{"trigger": "closure"}), move("world", account),
		actions.SaveAccountMetadataAction(ledger, account, map[string]string{"owner": "world"}),
		actions.CreateScriptTransactionAction(ledger, `vars { account $dest = meta(@clearing:one, "owner") }
send [USD 1] (source = @clearing:one destination = $dest)`, nil, nil)))
	require.NoError(t, err)
	require.Len(t, result.Logs, 6)
	require.Equal(t, []string{account}, result.Logs[2].GetPayload().GetApply().GetLog().GetPurgedAccounts())
	volume, err := h.admission.attrs.Volume.Get(h.admission.store, domain.NewVolumeKey(ledger, account, "USD", "").Bytes())
	require.NoError(t, err)
	require.NotNil(t, volume)
	require.Equal(t, "5", volume.GetInput().ToBigInt().String())
	require.Equal(t, "1", volume.GetOutput().ToBigInt().String())
}

func TestBatchLifecycleSkipsStableNonEphemeralChart(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	effects := newBatchEffects()
	effects.ephemeral = newEphemeralMetadata(nil)
	order := &raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{Ledger: "metadata-replay"}}}
	require.NoError(t, effects.ephemeral.observeAccountTypes(h.admission, order))
	effects.addBalanceDelta(domain.NewVolumeKey("metadata-replay", "normal", "USD", ""), big.NewInt(1))
	require.NoError(t, effects.ephemeral.invalidateMetadata(h.admission, effects))
	require.Empty(t, effects.ephemeral.accounts, "non-ephemeral charts need no incarnation reads")
	require.Empty(t, effects.baseBalances, "non-ephemeral charts need no lifecycle balance reads")
}

func TestAdmitEphemeralTemporaryZeroRetainsMetadata(t *testing.T) {
	t.Parallel()
	for _, scripted := range []bool{false, true} {
		t.Run(map[bool]string{false: "postings", true: "numscript"}[scripted], func(t *testing.T) {
			t.Parallel()
			h := newMetadataReplayHarness(t)
			const ledger, account = "metadata-replay", "clearing:one"
			admit := func(requests ...*servicepb.Request) *domain.ApplyResult {
				t.Helper()
				result, err := h.admission.Admit(attributedTestContext(t.Context()), servicepb.UnsignedApplyRequest("", requests...))
				require.NoError(t, err)

				return result
			}
			admit(actions.AddEphemeralAccountTypeAction(ledger, "clearing", "clearing:{id}"), actions.AddAccountTypeAction(ledger, "destination", "destination"))
			admit(actions.CreateTransactionAction(ledger, []*commonpb.Posting{actions.NewPosting("world", account, big.NewInt(5), "USD")}, nil, nil),
				actions.SaveAccountMetadataAction(ledger, account, map[string]string{"owner": "destination"}))
			key := domain.AccountKey{LedgerName: ledger, Account: account}
			prior, err := h.admission.attrs.AccountIncarnation.Get(h.admission.store, key.Bytes())
			require.NoError(t, err)
			transaction := actions.CreateTransactionAction(ledger, []*commonpb.Posting{
				actions.NewPosting(account, "world", big.NewInt(5), "USD"),
				actions.NewPosting("world", account, big.NewInt(5), "USD"),
			}, nil, nil)
			if scripted {
				transaction = actions.CreateScriptTransactionAction(ledger, `send [USD 5] (source = @clearing:one destination = @world)
send [USD 5] (source = @world destination = @clearing:one)`, nil, nil)
			}
			result := admit(transaction, actions.CreateScriptTransactionAction(ledger, `vars { account $dest = meta(@clearing:one, "owner") }
send [USD 1] (source = @clearing:one destination = $dest)`, nil, nil))
			require.Len(t, result.Logs, 2)
			require.Empty(t, result.Logs[0].GetPayload().GetApply().GetLog().GetPurgedAccounts())
			current, err := h.admission.attrs.AccountIncarnation.Get(h.admission.store, key.Bytes())
			require.NoError(t, err)
			require.Equal(t, prior.GetBirthSequence(), current.GetBirthSequence())
			volume, err := h.admission.attrs.Volume.Get(h.admission.store, domain.NewVolumeKey(ledger, "destination", "USD", "").Bytes())
			require.NoError(t, err)
			require.NotNil(t, volume)
			require.Equal(t, "1", volume.GetInput().ToBigInt().String(), "the later script must resolve the retained metadata in admission and apply")
		})
	}
}

func TestAdmitTransientConversionRetainsMetadataForLaterScript(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	const ledger, account = "metadata-replay", "clearing:one"
	admit := func(requests ...*servicepb.Request) *domain.ApplyResult {
		t.Helper()
		result, err := h.admission.Admit(attributedTestContext(t.Context()), servicepb.UnsignedApplyRequest("", requests...))
		require.NoError(t, err)

		return result
	}
	admit(actions.AddEphemeralAccountTypeAction(ledger, "fallback", "clearing:{id}"),
		actions.AddAccountTypeWithPersistenceAction(ledger, "one", account, commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT),
		actions.AddAccountTypeAction(ledger, "destination", "destination"))
	result := admit(normalLifecycleMove(ledger, "world", account, "USD", "", 5),
		actions.RemoveAccountTypeAction(ledger, "one"),
		actions.SaveAccountMetadataAction(ledger, account, map[string]string{"owner": "destination"}),
		actions.CreateScriptTransactionAction(ledger, `vars { account $dest = meta(@clearing:one, "owner") }
send [USD 1] (source = @clearing:one destination = $dest)`, nil, nil))
	require.Len(t, result.Logs, 4)
	require.Empty(t, result.Logs[2].GetPayload().GetApply().GetLog().GetPurgedAccounts(), "the pending transient balance must keep the converted metadata visible")
	volume, err := h.admission.attrs.Volume.Get(h.admission.store, domain.NewVolumeKey(ledger, account, "USD", "").Bytes())
	require.NoError(t, err)
	require.NotNil(t, volume)
	require.Equal(t, "5", volume.GetInput().ToBigInt().String())
	require.Equal(t, "1", volume.GetOutput().ToBigInt().String())
	destination, err := h.admission.attrs.Volume.Get(h.admission.store, domain.NewVolumeKey(ledger, "destination", "USD", "").Bytes())
	require.NoError(t, err)
	require.Equal(t, "1", destination.GetInput().ToBigInt().String())
	var findings []*servicepb.CheckStoreError
	require.NoError(t, check.NewChecker(h.admission.store, h.admission.attrs, logging.Testing()).Check(t.Context(), func(event *servicepb.CheckStoreEvent) {
		if event.GetError() != nil {
			findings = append(findings, event.GetError())
		}
	}))
	require.Empty(t, findings)
}
