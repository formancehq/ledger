package admission

import (
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/pkg/actions"
)

func ephemeralMetadataEffects(t *testing.T, h *metadataReplayHarness) *batchEffects {
	t.Helper()
	order := scriptOrder("metadata-replay", "send [USD 1] (source = @world destination = @ephemeral:one)")
	effects := newBatchEffects()
	effects.ephemeral = newEphemeralMetadata([]*raftcmdpb.Order{order})
	require.NoError(t, effects.ephemeral.observeAccountTypes(h.admission, order))

	return effects
}

func TestEphemeralMetadataIgnoresNormalCellsInMixedChart(t *testing.T) {
	t.Parallel()
	for _, kind := range []byte{dal.SubAttrAccountIncarnation, dal.SubAttrVolume} {
		t.Run(map[byte]string{dal.SubAttrAccountIncarnation: "incarnation", dal.SubAttrVolume: "volume"}[kind], func(t *testing.T) {
			t.Parallel()
			h := newMetadataReplayHarness(t)
			_, err := h.admission.Admit(attributedTestContext(t.Context()), servicepb.UnsignedApplyRequest("", actions.AddEphemeralAccountTypeAction("metadata-replay", "ephemeral", "ephemeral:{id}")))
			require.NoError(t, err)
			volume := domain.NewVolumeKey("metadata-replay", "normal", "USD", "")
			canonical := volume.Bytes()
			if kind == dal.SubAttrAccountIncarnation {
				canonical = volume.AccountKey.Bytes()
			}
			key := append([]byte{dal.ZoneAttributes, kind}, canonical...)
			batch := h.admission.store.OpenWriteSession()
			require.NoError(t, batch.SetBytes(key, []byte{0xff}))
			require.NoError(t, batch.Commit())
			if kind == dal.SubAttrAccountIncarnation {
				_, err = h.admission.attrs.AccountIncarnation.Get(h.admission.store, canonical)
			} else {
				_, err = h.admission.attrs.Volume.Get(h.admission.store, canonical)
			}
			require.Error(t, err, "poison must fail if helper attempts an unnecessary normal-account read")
			effects := ephemeralMetadataEffects(t, h)
			meta := domain.MetadataKey{AccountKey: volume.AccountKey, Key: "owner"}
			effects.setMetadata(meta, "keep")
			effects.addBalanceDelta(volume, big.NewInt(1))
			require.NoError(t, effects.ephemeral.invalidateMetadata(h.admission, effects))
			require.Equal(t, "keep", effects.metadataWrites[meta.AccountKey][meta.Key].value)
			require.Empty(t, effects.baseBalances)
			require.Empty(t, effects.ephemeral.accounts)
			require.Empty(t, effects.ephemeral.pending)
		})
	}
}

func TestEphemeralMetadataClosesMetadataOnlyAccount(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	_, err := h.admission.Admit(attributedTestContext(t.Context()), servicepb.UnsignedApplyRequest("", actions.AddEphemeralAccountTypeAction("metadata-replay", "ephemeral", "ephemeral:{id}")))
	require.NoError(t, err)
	effects := ephemeralMetadataEffects(t, h)
	owner := domain.AccountKey{LedgerName: "metadata-replay", Account: "ephemeral:one"}
	key := domain.MetadataKey{AccountKey: owner, Key: "owner"}
	batch := h.admission.store.OpenWriteSession()
	_, err = h.admission.attrs.Metadata.Set(batch, key.Bytes(), commonpb.NewStringValue("stale"))
	require.NoError(t, err)
	require.NoError(t, batch.Commit())
	effects.setMetadata(key, "new")
	normal := domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: owner.LedgerName, Account: "normal"}, Key: "owner"}
	effects.setMetadata(normal, "keep")
	require.NoError(t, effects.ephemeral.invalidateMetadata(h.admission, effects))
	require.NotContains(t, effects.metadataWrites[key.AccountKey], key.Key)
	require.Contains(t, effects.metadataWrites[normal.AccountKey], normal.Key)
	source := admissionValueSource{admission: h.admission, ledgerName: owner.LedgerName, effects: effects}
	_, present, err := source.Metadata(owner.Account, key.Key)
	require.NoError(t, err)
	require.False(t, present, "closed metadata must not fall through to the stale persisted value")
	absent, err := h.admission.accountMetadataAbsent(owner.LedgerName, owner.Account, key.Key, effects)
	require.NoError(t, err)
	require.True(t, absent, "skip prediction and Numscript must agree after closure")
	persisted, err := h.admission.attrs.Metadata.Get(h.admission.store, key.Bytes())
	require.NoError(t, err)
	require.Equal(t, commonpb.NewStringValue("stale"), persisted, "dependency tracking does not mutate durable state")
}

func TestEphemeralMetadataWaitsForAllAssetsAndColors(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	const ledger, account = "metadata-replay", "ephemeral:one"
	_, err := h.admission.Admit(attributedTestContext(t.Context()), servicepb.UnsignedApplyRequest("",
		actions.AddEphemeralAccountTypeAction(ledger, "ephemeral", "ephemeral:{id}"),
		normalLifecycleMove(ledger, "world", account, "USD", "", 5),
		normalLifecycleMove(ledger, "world", account, "EUR", "RED", 7),
		normalLifecycleMove(ledger, "world", account, "EUR", "BLUE", 11)))
	require.NoError(t, err)
	effects := ephemeralMetadataEffects(t, h)
	key := domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: ledger, Account: account}, Key: "owner"}
	effects.setMetadata(key, "retain")
	effects.addBalanceDelta(domain.NewVolumeKey(ledger, account, "USD", ""), big.NewInt(-5))
	effects.addBalanceDelta(domain.NewVolumeKey(ledger, account, "EUR", "RED"), big.NewInt(-7))
	require.NoError(t, effects.ephemeral.invalidateMetadata(h.admission, effects))
	require.Contains(t, effects.metadataWrites[key.AccountKey], key.Key, "BLUE still holds a balance")
	effects.addBalanceDelta(domain.NewVolumeKey(ledger, account, "EUR", "BLUE"), big.NewInt(-11))
	require.NoError(t, effects.ephemeral.invalidateMetadata(h.admission, effects))
	require.NotContains(t, effects.metadataWrites[key.AccountKey], key.Key)
	effects.addBalanceDelta(domain.NewVolumeKey(ledger, account, "USD", ""), big.NewInt(2))
	effects.setMetadata(key, "fresh")
	require.NoError(t, effects.ephemeral.invalidateMetadata(h.admission, effects))
	source := admissionValueSource{admission: h.admission, ledgerName: ledger, effects: effects}
	value, present, err := source.Metadata(account, key.Key)
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, "fresh", value)
}

func TestEphemeralMetadataChartConversionsClearPriorNormalMetadata(t *testing.T) {
	t.Parallel()
	for _, removeOverride := range []bool{false, true} {
		name := "future_ephemeral_addition"
		if removeOverride {
			name = "remove_normal_override"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newMetadataReplayHarness(t)
			const ledger, account = "metadata-replay", "pool:one"
			if removeOverride {
				_, err := h.admission.Admit(attributedTestContext(t.Context()), servicepb.UnsignedApplyRequest("",
					actions.AddEphemeralAccountTypeAction(ledger, "fallback", "{kind}:{id}"), actions.AddAccountTypeAction(ledger, "normal", "pool:{id}")))
				require.NoError(t, err)
			}
			_, err := h.admission.Admit(attributedTestContext(t.Context()), servicepb.UnsignedApplyRequest("", normalLifecycleMove(ledger, "world", account, "USD", "", 5), actions.SaveAccountMetadataAction(ledger, account, map[string]string{"owner": "destination"})))
			require.NoError(t, err)
			change := actions.AddEphemeralAccountTypeAction(ledger, "pool", "pool:{id}")
			if removeOverride {
				change = actions.RemoveAccountTypeAction(ledger, "normal")
			}
			_, err = h.admission.Admit(attributedTestContext(t.Context()), servicepb.UnsignedApplyRequest("",
				normalLifecycleMove(ledger, account, "world", "USD", "", 5), change,
				actions.SaveAccountMetadataAction(ledger, account, map[string]string{"trigger": "close"}), normalLifecycleMove(ledger, "world", account, "USD", "", 5),
				actions.CreateScriptTransactionAction(ledger, `vars { account $dest = meta(@pool:one, "owner") }
send [USD 1] (source = @world destination = $dest)`, nil, nil)))
			require.ErrorContains(t, err, "owner", "dependency discovery must see the cleared lifetime")
		})
	}
}

func TestEphemeralMetadataSkippedTypeAdditionLeavesNormalMetadata(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	const ledger, account = "metadata-replay", "pool:one"
	_, err := h.admission.Admit(attributedTestContext(t.Context()), servicepb.UnsignedApplyRequest("",
		actions.AddAccountTypeAction(ledger, "pool", "pool:{id}"), actions.AddAccountTypeAction(ledger, "destination", "destination"),
		normalLifecycleMove(ledger, "world", account, "USD", "", 5), actions.SaveAccountMetadataAction(ledger, account, map[string]string{"owner": "destination"})))
	require.NoError(t, err)
	result, err := h.admission.Admit(attributedTestContext(t.Context()), servicepb.UnsignedApplyRequest("",
		normalLifecycleMove(ledger, account, "world", "USD", "", 5),
		actions.WithSkippableReasons(&servicepb.Request{Type: &servicepb.Request_Apply{Apply: &servicepb.LedgerApplyRequest{Ledger: ledger, Action: &servicepb.LedgerAction{Data: &servicepb.LedgerAction_AddAccountType{AddAccountType: &servicepb.AddAccountTypeRequest{AccountType: &commonpb.AccountType{Name: "pool", Pattern: "pool:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL}}}}}}}, commonpb.ErrorReason_ERROR_REASON_ACCOUNT_TYPE_ALREADY_EXISTS),
		actions.CreateScriptTransactionAction(ledger, `vars { account $dest = meta(@pool:one, "owner") }
send [USD 1] (source = @world destination = $dest)`, nil, nil)))
	require.NoError(t, err)
	skipped := result.Logs[1].GetPayload().GetApply().GetLog().GetData().GetOrderSkipped()
	require.NotNil(t, skipped)
	require.Equal(t, commonpb.ErrorReason_ERROR_REASON_ACCOUNT_TYPE_ALREADY_EXISTS, skipped.GetReason())
	volume, err := h.admission.attrs.Volume.Get(h.admission.store, domain.NewVolumeKey(ledger, "destination", "USD", "").Bytes())
	require.NoError(t, err)
	require.Equal(t, "1", volume.GetInput().ToBigInt().String())
}

func TestEphemeralMetadataSkippedTypeAdditionWithMetadataWriteLeavesNormalMetadata(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	const ledger, account = "metadata-replay", "pool:one"
	_, err := h.admission.Admit(attributedTestContext(t.Context()), servicepb.UnsignedApplyRequest("",
		actions.AddAccountTypeAction(ledger, "pool", "pool:{id}"), actions.AddAccountTypeAction(ledger, "destination", "destination"),
		normalLifecycleMove(ledger, "world", account, "USD", "", 5), actions.SaveAccountMetadataAction(ledger, account, map[string]string{"owner": "destination"})))
	require.NoError(t, err)
	result, err := h.admission.Admit(attributedTestContext(t.Context()), servicepb.UnsignedApplyRequest("",
		normalLifecycleMove(ledger, account, "world", "USD", "", 5),
		actions.WithSkippableReasons(&servicepb.Request{Type: &servicepb.Request_Apply{Apply: &servicepb.LedgerApplyRequest{Ledger: ledger, Action: &servicepb.LedgerAction{Data: &servicepb.LedgerAction_AddAccountType{AddAccountType: &servicepb.AddAccountTypeRequest{AccountType: &commonpb.AccountType{Name: "pool", Pattern: "pool:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL}}}}}}}, commonpb.ErrorReason_ERROR_REASON_ACCOUNT_TYPE_ALREADY_EXISTS),
		actions.SaveAccountMetadataAction(ledger, account, map[string]string{"trigger": "closure"}),
		actions.CreateScriptTransactionAction(ledger, `vars { account $dest = meta(@pool:one, "owner") }
send [USD 1] (source = @world destination = $dest)`, nil, nil)))
	require.NoError(t, err)
	skipped := result.Logs[1].GetPayload().GetApply().GetLog().GetData().GetOrderSkipped()
	require.NotNil(t, skipped)
	require.Equal(t, commonpb.ErrorReason_ERROR_REASON_ACCOUNT_TYPE_ALREADY_EXISTS, skipped.GetReason())
	volume, err := h.admission.attrs.Volume.Get(h.admission.store, domain.NewVolumeKey(ledger, "destination", "USD", "").Bytes())
	require.NoError(t, err)
	require.Equal(t, "1", volume.GetInput().ToBigInt().String())
}

func TestEphemeralMetadataPreservesSpeculativeUnderflowClamp(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	const ledger, account = "metadata-replay", "ephemeral:one"
	_, err := h.admission.Admit(attributedTestContext(t.Context()), servicepb.UnsignedApplyRequest("",
		actions.AddEphemeralAccountTypeAction(ledger, "ephemeral", "ephemeral:{id}"),
		normalLifecycleMove(ledger, "world", account, "USD", "", 5)))
	require.NoError(t, err)
	effects := ephemeralMetadataEffects(t, h)
	volume := domain.NewVolumeKey(ledger, account, "USD", "")
	// Model independently observed owner/cell values racing with a committed drain.
	effects.ephemeral.accounts = map[domain.AccountKey]*ephemeralMetadataAccount{
		volume.AccountKey: {live: 0, cells: map[domain.VolumeKey]bool{volume: true}},
	}
	metadata := domain.MetadataKey{AccountKey: volume.AccountKey, Key: "owner"}
	effects.setMetadata(metadata, "old-lifetime")
	effects.addBalanceDelta(volume, big.NewInt(-5))
	require.NoError(t, effects.ephemeral.invalidateMetadata(h.admission, effects))
	require.Zero(t, effects.ephemeral.accounts[volume.AccountKey].live)
	require.True(t, effects.ephemeral.metadataCleared(volume.AccountKey))
	require.NotContains(t, effects.metadataWrites[metadata.AccountKey], metadata.Key)
}

func TestEphemeralMetadataNormalChartSkipsCompilationAndTracking(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	effects := ephemeralMetadataEffects(t, h)
	chart := effects.ephemeral.charts["metadata-replay"]
	require.Nil(t, chart.compiled)
	require.Empty(t, chart.candidates)
	for range 50 {
		effects.addBalanceDelta(domain.NewVolumeKey("metadata-replay", "world", "USD", ""), big.NewInt(-1))
		effects.addBalanceDelta(domain.NewVolumeKey("metadata-replay", "bank", "USD", ""), big.NewInt(1))
		require.NoError(t, effects.ephemeral.invalidateMetadata(h.admission, effects))
	}
	require.Nil(t, effects.ephemeral.pending)
	require.Nil(t, effects.ephemeral.accounts)
	require.Nil(t, effects.baseBalances)
}

func TestEphemeralMetadataRemovedPatternRetainsTrackedAccountPolicy(t *testing.T) {
	t.Parallel()
	key := domain.AccountKey{LedgerName: "ledger", Account: "pool:one"}
	predictor := newEphemeralMetadata(nil)
	predictor.accounts = map[domain.AccountKey]*ephemeralMetadataAccount{key: {}}
	chart := &ephemeralMetadataChart{types: map[string]*commonpb.AccountType{
		"transient": {Name: "transient", Pattern: "pool:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT},
	}}
	predictor.charts = map[string]*ephemeralMetadataChart{key.LedgerName: chart}
	predictor.compileChart(key.LedgerName, chart)
	require.Empty(t, chart.candidates)
	require.True(t, predictor.tracks(key), "removing EPHEMERAL must retain an already tracked account")
	require.Len(t, chart.compiled, 1, "tracked accounts still need the active TRANSIENT policy")
}

func TestEphemeralMetadataHotChartDoesNotReadPrimaryLedger(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	ledger := domain.LedgerKey{Name: "metadata-replay"}
	// The harness created the ledger through committed FSM apply, so its
	// immutable configuration is hot. Poison only the primary row to detect
	// a redundant read without adding a production read hook.
	batch := h.admission.store.OpenWriteSession()
	primary := append([]byte{dal.ZoneAttributes, dal.SubAttrLedger}, ledger.Bytes()...)
	require.NoError(t, batch.SetBytes(primary, []byte{0xff}))
	require.NoError(t, batch.Commit())
	_, err := h.admission.attrs.Ledger.Get(h.admission.store, ledger.Bytes())
	require.Error(t, err, "poison must detect a primary ledger read")
	for range 2 {
		effects := ephemeralMetadataEffects(t, h)
		require.Empty(t, effects.ephemeral.charts[ledger.Name].types)
		require.Nil(t, effects.ephemeral.accounts)
	}
}

func TestEphemeralMetadataChartObservesLatestCachedAccountTypes(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	ledger := domain.LedgerKey{Name: "metadata-replay"}
	initial := ephemeralMetadataEffects(t, h)
	require.Empty(t, initial.ephemeral.charts[ledger.Name].types)
	_, err := h.admission.Admit(attributedTestContext(t.Context()), servicepb.UnsignedApplyRequest("", actions.AddEphemeralAccountTypeAction(ledger.Name, "ephemeral", "ephemeral:{id}")))
	require.NoError(t, err)
	after := ephemeralMetadataEffects(t, h)
	require.Contains(t, after.ephemeral.charts[ledger.Name].types, "ephemeral")
	// In-batch changes to the predictor must never mutate the cached ledger.
	delete(after.ephemeral.charts[ledger.Name].types, "ephemeral")
	current, found := h.machine.Registry.Ledgers.KeyStore().GetEntry(ledger.Bytes())
	require.True(t, found)
	require.Contains(t, current.Data.GetAccountTypes(), "ephemeral")
}
