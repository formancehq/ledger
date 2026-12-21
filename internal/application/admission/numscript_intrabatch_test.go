package admission

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/plan"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// scriptOrder builds a ledger-scoped inline-script CreateTransaction order.
func scriptOrder(ledger, plain string) *raftcmdpb.Order {
	return &raftcmdpb.Order{
		Type: &raftcmdpb.Order_LedgerScoped{
			LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Ledger: ledger,
				Payload: &raftcmdpb.LedgerScopedOrder_Apply{
					Apply: &raftcmdpb.LedgerApplyOrder{
						Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{
							CreateTransaction: &raftcmdpb.CreateTransactionOrder{
								Script: &commonpb.Script{Plain: plain},
							},
						},
					},
				},
			},
		},
	}
}

func createTxOf(order *raftcmdpb.Order) *raftcmdpb.CreateTransactionOrder {
	return order.GetLedgerScoped().
		GetPayload().(*raftcmdpb.LedgerScopedOrder_Apply).Apply.
		GetData().(*raftcmdpb.LedgerApplyOrder_CreateTransaction).CreateTransaction
}

// applyOrder wraps a LedgerApplyOrder in a ledger-scoped Order.
func applyOrder(ledger string, data *raftcmdpb.LedgerApplyOrder) *raftcmdpb.Order {
	return &raftcmdpb.Order{
		Type: &raftcmdpb.Order_LedgerScoped{
			LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Ledger: ledger,
				Payload: &raftcmdpb.LedgerScopedOrder_Apply{
					Apply: data,
				},
			},
		},
	}
}

// revertOrder builds a caller-intent revert order and records its original
// postings in the overlay sidecar (admission normally resolves them from the
// store at order-build time), so the FSM's reversed-posting balance
// effect is deterministic in tests.
func revertOrder(overlay *bulkOverlay, ledger string, txID uint64, original ...*commonpb.Posting) *raftcmdpb.Order {
	revert := &raftcmdpb.RevertTransactionOrder{TransactionId: txID}
	overlay.recordRevertTarget(ledger, revert, presentRevertTarget(original))

	return applyOrder(ledger, &raftcmdpb.LedgerApplyOrder{
		Data: &raftcmdpb.LedgerApplyOrder_RevertTransaction{RevertTransaction: revert},
	})
}

// addAccountMetaOrder builds an account-targeted AddMetadata order.
func addAccountMetaOrder(ledger, account, key, value string) *raftcmdpb.Order {
	return applyOrder(ledger, &raftcmdpb.LedgerApplyOrder{
		Data: &raftcmdpb.LedgerApplyOrder_AddMetadata{
			AddMetadata: &raftcmdpb.SaveMetadataOrder{
				Target: &commonpb.Target{
					Target: &commonpb.Target_Account{Account: &commonpb.TargetAccount{Addr: account}},
				},
				Metadata: map[string]*commonpb.MetadataValue{key: commonpb.NewStringValue(value)},
			},
		},
	})
}

// deleteAccountMetaOrder builds an account-targeted DeleteMetadata order.
func deleteAccountMetaOrder(ledger, account, key string) *raftcmdpb.Order {
	return applyOrder(ledger, &raftcmdpb.LedgerApplyOrder{
		Data: &raftcmdpb.LedgerApplyOrder_DeleteMetadata{
			DeleteMetadata: &raftcmdpb.DeleteMetadataOrder{
				Target: &commonpb.Target{
					Target: &commonpb.Target_Account{Account: &commonpb.TargetAccount{Addr: account}},
				},
				Key: key,
			},
		},
	})
}

// posting is a small helper for a world->account original posting.
func posting(source, dest, asset string, amount uint64) *commonpb.Posting {
	return &commonpb.Posting{
		Source:      source,
		Destination: dest,
		Asset:       asset,
		Amount:      commonpb.NewUint256FromUint64(amount),
	}
}

// writeVolume seeds a volume (input/output) directly in Pebble.
func writeVolume(t *testing.T, admission *Admission, ledger, account, asset string, input, output uint64) {
	t.Helper()

	key := domain.NewVolumeKey(ledger, account, asset, "")
	batch := admission.store.OpenWriteSession()
	_, err := admission.attrs.Volume.Set(batch, key.Bytes(), &raftcmdpb.VolumePair{
		Input:  commonpb.NewUint256FromUint64(input),
		Output: commonpb.NewUint256FromUint64(output),
	})
	require.NoError(t, err)
	require.NoError(t, batch.Commit())
}

func resolveJournalFor(t *testing.T, admission *Admission, overlay *bulkOverlay, orders []*raftcmdpb.Order, idx int) [][]byte {
	t.Helper()

	needs, perOrder, err := admission.extractPreloadNeeds(context.Background(), orders, overlay)
	require.NoError(t, err)
	require.NoError(t, admission.resolveScriptsAndEnrichNeeds(context.Background(), orders, overlay, needs, perOrder, false))

	return orders[idx].GetTechnical().GetPreparationReadJournal().GetReads()
}

func TestResolveScripts_MetadataRedirectSecondAdmission(t *testing.T) {
	t.Parallel()
	store := createTestStore(t)
	admission, _ := createTestAdmission(t, store)
	script := `vars { account $src = meta(@config, "payout_account") }
send [USD/2 100] (source = $src destination = @merchant)`
	writeAccountMetadata(t, admission, testLedgerName, "config", "payout_account", commonpb.NewStringValue("treasury"))
	writeVolume(t, admission, testLedgerName, "treasury", "USD/2", 1000, 0)
	writeVolume(t, admission, testLedgerName, "reserve", "USD/2", 1000, 0)

	prepare := func(account string) *raftcmdpb.Order {
		order := scriptOrder(testLedgerName, script)
		orders := []*raftcmdpb.Order{order}
		overlay := newBulkOverlay()
		needs, perOrder, err := admission.extractPreloadNeeds(context.Background(), orders, overlay)
		require.NoError(t, err)
		require.NoError(t, admission.resolveScriptsAndEnrichNeeds(context.Background(), orders, overlay, needs, perOrder, false))
		require.NotEmpty(t, order.GetTechnical().GetPreparationReadJournal().GetReads())
		require.True(t, needs.Has(dal.SubAttrVolume, domain.NewVolumeKey(testLedgerName, account, "USD/2", "").Bytes()))
		config := domain.AccountKey{LedgerName: testLedgerName, Account: "config"}.Bytes()
		require.True(t, needs.Has(dal.SubAttrAccountIncarnation, config), "read-only meta() must cover its account incarnation")
		require.True(t, perOrder[0].Has(dal.SubAttrAccountIncarnation, config), "the metadata reader's order must cover its account incarnation")

		return order
	}

	first := prepare("treasury")
	writeAccountMetadata(t, admission, testLedgerName, "config", "payout_account", commonpb.NewStringValue("reserve"))
	second := prepare("reserve")
	require.NotEqual(t, first.GetTechnical().GetPreparationReadJournal().GetReads(), second.GetTechnical().GetPreparationReadJournal().GetReads())
}

// TestResolveScripts_IntraBatchBalanceDependency pins EN-1406 P1-1: within one
// atomic batch, an order whose balance() depends on an EARLIER order in the same
// batch must resolve against that earlier order's effect. Admission layers the
// preceding order's net balance delta into the value source, so the dependent
// order's preparation journal matches the state the FSM will see (the FSM applies
// batch orders sequentially against a mutated WriteSet). Without the fix the
// dependent order resolves against the pre-batch snapshot (source balance 0) and
// the journal diverges from the FSM's — a permanent STALE_INPUTS_RESOLUTION.
func TestResolveScripts_IntraBatchBalanceDependency(t *testing.T) {
	t.Parallel()

	// Batch: order 0 deposits 100 into bulk:source from world; order 1 sends
	// balance(@bulk:source) onward. Order 1 depends on order 0's deposit.
	batch := []*raftcmdpb.Order{
		scriptOrder(testLedgerName, `send [USD/2 100] (source = @world destination = @bulk:source)`),
		scriptOrder(testLedgerName, `
vars {
  monetary $all = balance(@bulk:source, USD/2)
}
send $all (source = @bulk:source destination = @bulk:dest)
`),
	}

	storeBatch := createTestStore(t)
	admissionBatch, _ := createTestAdmission(t, storeBatch)
	batchReads := resolveJournalFor(t, admissionBatch, newBulkOverlay(), batch, 1)
	require.NotEmpty(t, batchReads, "order 1 reads a balance, so it must carry a preparation journal")

	// Reference: the same order 1 resolved standalone against a store where
	// bulk:source ALREADY holds 100 (the post-order-0 state). Its journal is what
	// the FSM will compute once order 0 has applied. The intra-batch journal must
	// equal this — proving admission resolved order 1 against order 0's effect.
	storeRef := createTestStore(t)
	admissionRef, _ := createTestAdmission(t, storeRef)
	writeVolume(t, admissionRef, testLedgerName, "bulk:source", "USD/2", 100, 0)
	referenceReads := resolveJournalFor(t, admissionRef, newBulkOverlay(), []*raftcmdpb.Order{
		scriptOrder(testLedgerName, `
vars {
  monetary $all = balance(@bulk:source, USD/2)
}
send $all (source = @bulk:source destination = @bulk:dest)
`),
	}, 0)

	require.Equal(t, referenceReads, batchReads,
		"the dependent order's preparation journal must reflect the preceding batch order's deposit")

	// Sanity: resolving the dependent order alone against an EMPTY store (source
	// balance 0) yields a different journal — confirming the overlay actually moved
	// the resolved balance.
	storeEmpty := createTestStore(t)
	admissionEmpty, _ := createTestAdmission(t, storeEmpty)
	emptyReads := resolveJournalFor(t, admissionEmpty, newBulkOverlay(), []*raftcmdpb.Order{
		scriptOrder(testLedgerName, `
vars {
  monetary $all = balance(@bulk:source, USD/2)
}
send $all (source = @bulk:source destination = @bulk:dest)
`),
	}, 0)
	require.NotEqual(t, emptyReads, batchReads,
		"without the deposit the resolved balance (0) differs, so the journal must differ")
}

// TestResolveScripts_IntraBatchMetadataDependency pins the same for metadata: an
// order's meta() must see a set_account_meta a preceding batch order wrote.
func TestResolveScripts_IntraBatchMetadataDependency(t *testing.T) {
	t.Parallel()

	batch := []*raftcmdpb.Order{
		scriptOrder(testLedgerName, `
set_account_meta(@ib:cfg, "dest", "ib:resolved")
send [USD/2 1] (source = @world destination = @ib:cfg)
`),
		scriptOrder(testLedgerName, `
vars {
  account $dst = meta(@ib:cfg, "dest")
}
send [USD/2 5] (source = @world destination = $dst)
`),
	}

	store := createTestStore(t)
	admission, _ := createTestAdmission(t, store)

	overlay := newBulkOverlay()
	needs, perOrder, err := admission.extractPreloadNeeds(context.Background(), batch, overlay)
	require.NoError(t, err)
	require.NoError(t, admission.resolveScriptsAndEnrichNeeds(context.Background(), batch, overlay, needs, perOrder, false))

	// The dependent order's meta() resolved to ib:resolved, so that destination
	// volume must have been preloaded — proving admission saw order 0's write.
	destKey := domain.NewVolumeKey(testLedgerName, "ib:resolved", "USD/2", "")
	require.True(t, needs.Has(dal.SubAttrVolume, destKey.Bytes()),
		"meta()-resolved destination from an earlier batch order must be discovered")
}

func TestResolveScripts_CoversMetadataTargetOutsidePostings(t *testing.T) {
	t.Parallel()
	order := scriptOrder(testLedgerName, `
set_account_meta(@meta:only, "owner", "alice")
send [USD/2 1] (source = @world destination = @posting:only)
`)
	store := createTestStore(t)
	admission, _ := createTestAdmission(t, store)
	orders := []*raftcmdpb.Order{order}
	overlay := newBulkOverlay()
	needs, perOrder, err := admission.extractPreloadNeeds(context.Background(), orders, overlay)
	require.NoError(t, err)
	require.NoError(t, admission.resolveScriptsAndEnrichNeeds(context.Background(), orders, overlay, needs, perOrder, false))
	key := domain.AccountKey{LedgerName: testLedgerName, Account: "meta:only"}.Bytes()
	require.True(t, needs.Has(dal.SubAttrAccountIncarnation, key))
	require.True(t, perOrder[0].Has(dal.SubAttrAccountIncarnation, key))
}

// TestResolveScripts_IntraBatchRevertBalanceDependency pins that a preceding
// RevertTransaction's balance effect is folded into the overlay (flemzord P1
// follow-up). A revert applies the original postings reversed, so a later
// balance() on a reverted account must resolve against the post-revert balance,
// not the pre-batch snapshot — otherwise the journal diverges from the FSM's and
// the dependent order is permanently rejected as STALE_INPUTS_RESOLUTION.
func TestResolveScripts_IntraBatchRevertBalanceDependency(t *testing.T) {
	t.Parallel()

	// Pre-batch: rev:acct holds 250 (input 250, output 0). Order 0 reverts a tx
	// whose original posting sent 100 world->rev:acct; the reversed posting
	// sends 100 rev:acct->world, so rev:acct ends at 150. Order 1 sends
	// balance(@rev:acct) onward and must resolve against 150.
	overlay := newBulkOverlay()
	batch := []*raftcmdpb.Order{
		revertOrder(overlay, testLedgerName, 1, posting("world", "rev:acct", "USD/2", 100)),
		scriptOrder(testLedgerName, `
vars {
  monetary $all = balance(@rev:acct, USD/2)
}
send $all (source = @rev:acct destination = @rev:dest)
`),
	}

	storeBatch := createTestStore(t)
	admissionBatch, _ := createTestAdmission(t, storeBatch)
	writeVolume(t, admissionBatch, testLedgerName, "rev:acct", "USD/2", 250, 0)
	batchReads := resolveJournalFor(t, admissionBatch, overlay, batch, 1)
	require.NotEmpty(t, batchReads, "order 1 reads a balance, so it must carry a preparation journal")

	// Reference: order 1 resolved standalone against a store where rev:acct
	// already holds the post-revert 150. This is the state the FSM sees once the
	// revert has applied.
	storeRef := createTestStore(t)
	admissionRef, _ := createTestAdmission(t, storeRef)
	writeVolume(t, admissionRef, testLedgerName, "rev:acct", "USD/2", 150, 0)
	referenceReads := resolveJournalFor(t, admissionRef, newBulkOverlay(), []*raftcmdpb.Order{
		scriptOrder(testLedgerName, `
vars {
  monetary $all = balance(@rev:acct, USD/2)
}
send $all (source = @rev:acct destination = @rev:dest)
`),
	}, 0)

	require.Equal(t, referenceReads, batchReads,
		"the dependent order's journal must reflect the preceding revert's balance effect (150)")

	// Sanity: resolving against the un-reverted pre-batch balance (250) differs.
	storePre := createTestStore(t)
	admissionPre, _ := createTestAdmission(t, storePre)
	writeVolume(t, admissionPre, testLedgerName, "rev:acct", "USD/2", 250, 0)
	preRevertReads := resolveJournalFor(t, admissionPre, newBulkOverlay(), []*raftcmdpb.Order{
		scriptOrder(testLedgerName, `
vars {
  monetary $all = balance(@rev:acct, USD/2)
}
send $all (source = @rev:acct destination = @rev:dest)
`),
	}, 0)
	require.NotEqual(t, preRevertReads, batchReads,
		"without folding the revert, the resolved balance (250) differs, so the journal must differ")
}

// TestResolveScripts_IntraBatchAddMetadataDependency pins that a preceding
// account-targeted AddMetadata order is folded into the overlay: a later meta()
// must see the value it wrote (flemzord P1 follow-up).
func TestResolveScripts_IntraBatchAddMetadataDependency(t *testing.T) {
	t.Parallel()

	batch := []*raftcmdpb.Order{
		addAccountMetaOrder(testLedgerName, "am:cfg", "dest", "am:resolved"),
		scriptOrder(testLedgerName, `
vars {
  account $dst = meta(@am:cfg, "dest")
}
send [USD/2 5] (source = @world destination = $dst)
`),
	}

	store := createTestStore(t)
	admission, _ := createTestAdmission(t, store)

	overlay := newBulkOverlay()
	needs, perOrder, err := admission.extractPreloadNeeds(context.Background(), batch, overlay)
	require.NoError(t, err)
	require.NoError(t, admission.resolveScriptsAndEnrichNeeds(context.Background(), batch, overlay, needs, perOrder, false))

	// meta() resolved to am:resolved, so that destination volume must have been
	// discovered — proving admission saw the preceding AddMetadata write.
	destKey := domain.NewVolumeKey(testLedgerName, "am:resolved", "USD/2", "")
	require.True(t, needs.Has(dal.SubAttrVolume, destKey.Bytes()),
		"meta()-resolved destination from a preceding AddMetadata order must be discovered")
}

// TestResolveScripts_IntraBatchDeleteMetadataTombstone pins that a preceding
// account-targeted DeleteMetadata tombstones the key end to end: a later
// meta() resolves ABSENT even though the pre-batch snapshot holds a value
// (flemzord P1 follow-up on deletion tombstones). meta() on an absent key is a
// Numscript runtime error, so the batch resolution surfaces
// ErrDependencyDiscoveryFailed — proving the delete order was folded. Without
// the tombstone the pre-batch value would resolve fine.
func TestResolveScripts_IntraBatchDeleteMetadataTombstone(t *testing.T) {
	t.Parallel()

	store := createTestStore(t)
	admission, _ := createTestAdmission(t, store)

	// Pre-batch snapshot holds dm:cfg/dest = "dm:old" — a valid meta() target.
	writeAccountMetadata(t, admission, testLedgerName, "dm:cfg", "dest", commonpb.NewStringValue("dm:old"))

	// Sanity: without any preceding delete, the script resolves against the
	// pre-batch value.
	okBatch := []*raftcmdpb.Order{
		scriptOrder(testLedgerName, `
vars {
  account $dst = meta(@dm:cfg, "dest")
}
send [USD/2 1] (source = @world destination = $dst)
`),
	}
	okOverlay := newBulkOverlay()
	needs, perOrder, err := admission.extractPreloadNeeds(context.Background(), okBatch, okOverlay)
	require.NoError(t, err)
	require.NoError(t, admission.resolveScriptsAndEnrichNeeds(context.Background(), okBatch, okOverlay, needs, perOrder, false))

	// A preceding DeleteMetadata tombstones the key: the dependent meta() now
	// resolves absent and the FSM owns the failure.
	delBatch := []*raftcmdpb.Order{
		deleteAccountMetaOrder(testLedgerName, "dm:cfg", "dest"),
		scriptOrder(testLedgerName, `
vars {
  account $dst = meta(@dm:cfg, "dest")
}
send [USD/2 1] (source = @world destination = $dst)
`),
	}
	delOverlay := newBulkOverlay()
	needs, perOrder, err = admission.extractPreloadNeeds(context.Background(), delBatch, delOverlay)
	require.NoError(t, err)

	err = admission.resolveScriptsAndEnrichNeeds(context.Background(), delBatch, delOverlay, needs, perOrder, false)
	require.NoError(t, err)
	wire := delBatch[1].GetTechnical().GetPreparationReadJournal()
	require.Equal(t, raftcmdpb.PreparationReadJournal_EXECUTION_READY, wire.GetOutcome())
	journal := domain.VerifyPreparationReadsStrictly(wire.GetReads())
	read, err := journal.Begin(dal.SubAttrMetadata, domain.MetadataKey{
		AccountKey: domain.AccountKey{LedgerName: testLedgerName, Account: "dm:cfg"},
		Key:        "dest",
	})
	require.NoError(t, err)
	require.NoError(t, read.Observe("", false))
	require.NoError(t, journal.Complete())
}

// TestResolveScripts_IntraBatchNumscriptExactReference pins that an exact-semver
// reference resolves against a save earlier in the same bulk, while that save is
// still absent from Pebble: the overlay entry is the content source. The contrast
// case — the same reference with nothing in the overlay — is NUMSCRIPT_NOT_FOUND,
// which is what a Pebble-only lookup yields for a not-yet-committed save.
func TestResolveScripts_IntraBatchNumscriptExactReference(t *testing.T) {
	t.Parallel()

	const refScript = `send [USD/2 7] (source = @world destination = @ib:exactref)`

	store := createTestStore(t)
	admission, _ := createTestAdmission(t, store)

	// A save earlier in the same bulk. Nothing is written to Pebble.
	overlay := newBulkOverlay()
	overlay.recordNumscriptSave(testLedgerName, "pay", "1.0.0", refScript)

	batch := []*raftcmdpb.Order{referenceOrder(testLedgerName, "pay", "1.0.0")}
	needs, perOrder, err := admission.extractPreloadNeeds(context.Background(), batch, overlay)
	require.NoError(t, err)
	require.NoError(t, admission.resolveScriptsAndEnrichNeeds(context.Background(), batch, overlay, needs, perOrder, false))

	// The referenced script's destination was discovered, so its content resolved
	// from the overlay.
	destKey := domain.NewVolumeKey(testLedgerName, "ib:exactref", "USD/2", "")
	require.True(t, needs.Has(dal.SubAttrVolume, destKey.Bytes()),
		"destination discovered from an overlay-resolved exact reference must be preloaded")

	// Coverage is declared for the exact version the reference names, so the FSM
	// read of that content key is admitted.
	require.True(t, needs.Has(dal.SubAttrNumscriptContent,
		domain.NumscriptEntryKey{LedgerName: testLedgerName, Name: "pay", Version: "1.0.0"}.Bytes()),
		"the exact content key must be covered")

	require.Equal(t, "1.0.0", createTxOf(batch[0]).GetNumscriptReference().GetVersion())
	require.Len(t, batch[0].GetTechnical().GetPreparationReadJournal().GetReads(), 1)

	// Same reference, no same-bulk save: nothing to resolve from either source.
	bare := []*raftcmdpb.Order{referenceOrder(testLedgerName, "pay", "1.0.0")}
	bareOverlay := newBulkOverlay()
	needs, perOrder, err = admission.extractPreloadNeeds(context.Background(), bare, bareOverlay)
	require.NoError(t, err)

	// The FSM owns that refusal: the order is forwarded with the content key
	// covered so apply resolves it as absent.
	require.NoError(t, admission.resolveScriptsAndEnrichNeeds(context.Background(), bare, bareOverlay, needs, perOrder, false))
	require.True(t, needs.Has(dal.SubAttrNumscriptContent,
		domain.NumscriptEntryKey{LedgerName: testLedgerName, Name: "pay", Version: "1.0.0"}.Bytes()))
	require.False(t, needs.Has(dal.SubAttrVolume, destKey.Bytes()), "an unresolved script has no dependencies to plan")
	require.Len(t, bare[0].GetTechnical().GetPreparationReadJournal().GetReads(), 1)
	require.Equal(t, "1.0.0", createTxOf(bare[0]).GetNumscriptReference().GetVersion())
}

// TestResolveScripts_ReferenceSeesOnlyEarlierSaves pins that a reference
// resolves against the saves before it in the batch, as the FSM applies them: a
// later save must not hide the absence the order is bound to.
func TestResolveScripts_ReferenceSeesOnlyEarlierSaves(t *testing.T) {
	t.Parallel()

	contentKey := domain.NumscriptEntryKey{LedgerName: numscriptReplayLedger, Name: "pay", Version: "1.0.0"}.Bytes()
	pointerKey := domain.NumscriptVersionKey{LedgerName: numscriptReplayLedger, Name: "pay"}.Bytes()
	destKey := domain.NewVolumeKey(numscriptReplayLedger, "alice", "USD/2", "")

	for _, tc := range []struct {
		name      string
		selector  string
		saveFirst bool
	}{
		{name: "exact after save", selector: "1.0.0", saveFirst: true},
		{name: "latest after save", selector: "latest", saveFirst: true},
		{name: "exact before save", selector: "1.0.0"},
		{name: "latest before save", selector: "latest"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			admission, _ := createTestAdmission(t, createTestStore(t))
			requests, refIdx := []*servicepb.Request{numscriptReplayReference("pay", tc.selector), numscriptReplaySave("pay", "1.0.0")}, 0
			if tc.saveFirst {
				requests, refIdx = []*servicepb.Request{numscriptReplaySave("pay", "1.0.0"), numscriptReplayReference("pay", tc.selector)}, 1
			}

			batch, overlay, err := admission.requestsToOrders(t.Context(), requests, nil)
			require.NoError(t, err)
			needs, perOrder, err := admission.extractPreloadNeeds(t.Context(), batch, overlay)
			require.NoError(t, err)
			require.NoError(t, admission.resolveScriptsAndEnrichNeeds(t.Context(), batch, overlay, needs, perOrder, false))

			require.Equal(t, tc.saveFirst || tc.selector != "latest", perOrder[refIdx].Has(dal.SubAttrNumscriptContent, contentKey))
			require.Equal(t, tc.selector == "latest", perOrder[refIdx].Has(dal.SubAttrNumscriptVersion, pointerKey))
			journal := batch[refIdx].GetTechnical().GetPreparationReadJournal()
			if tc.saveFirst {
				readCount := 1
				if tc.selector == "latest" {
					readCount++
				}
				require.Len(t, journal.GetReads(), readCount)
			} else {
				require.Len(t, journal.GetReads(), 1)
			}
			require.Equal(t, tc.saveFirst, needs.Has(dal.SubAttrVolume, destKey.Bytes()),
				"only a reference after the save plans its content")
		})
	}
}

// TestResolveScripts_MissingNumscriptReferenceDeclaresFSMReads pins the exact
// coverage a forwarded unresolved reference carries for each selector, keyed or
// not, the key it expects absent, and that it reaches the FSM without inline
// content or a preload marker.
func TestResolveScripts_MissingNumscriptReferenceDeclaresFSMReads(t *testing.T) {
	t.Parallel()

	for _, version := range []string{"1.0.0", "latest"} {
		for _, keyed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/keyed=%t", version, keyed), func(t *testing.T) {
				t.Parallel()

				store := createTestStore(t)
				admission, _ := createTestAdmission(t, store)
				batch := []*raftcmdpb.Order{referenceOrder(testLedgerName, "missing", version)}
				overlay := newBulkOverlay()
				needs, perOrder, err := admission.extractPreloadNeeds(context.Background(), batch, overlay)
				require.NoError(t, err)
				require.NoError(t, admission.resolveScriptsAndEnrichNeeds(context.Background(), batch, overlay, needs, perOrder, keyed))

				pointerKey := domain.NumscriptVersionKey{LedgerName: testLedgerName, Name: "missing"}.Bytes()
				contentKey := domain.NumscriptEntryKey{LedgerName: testLedgerName, Name: "missing", Version: version}.Bytes()
				for _, coverage := range []*plan.Coverage{needs, perOrder[0]} {
					require.Equal(t, version == "latest", coverage.Has(dal.SubAttrNumscriptVersion, pointerKey))
					require.Equal(t, version != "latest", coverage.Has(dal.SubAttrNumscriptContent, contentKey))
				}

				createTx := createTxOf(batch[0])
				require.Equal(t, version, createTx.GetNumscriptReference().GetVersion())
				require.Nil(t, createTx.GetScript())
				journal := domain.VerifyPreparationReadsStrictly(batch[0].GetTechnical().GetPreparationReadJournal().GetReads())
				var read domain.PreparationRead
				if version == "latest" {
					read, err = journal.Begin(dal.SubAttrNumscriptVersion, domain.NumscriptVersionKey{LedgerName: testLedgerName, Name: "missing"})
				} else {
					read, err = journal.Begin(dal.SubAttrNumscriptContent, domain.NumscriptEntryKey{LedgerName: testLedgerName, Name: "missing", Version: version})
				}
				require.NoError(t, err)
				require.NoError(t, read.Observe("", false))
				require.NoError(t, journal.Complete())
				require.NotEqual(t, raftcmdpb.PreparationReadJournal_PRELOAD_UNAVAILABLE, batch[0].GetTechnical().GetPreparationReadJournal().GetOutcome())
			})
		}
	}
}

func TestResolveScriptsForgetsMetadataAfterPriorOrderClosesAccount(t *testing.T) {
	t.Parallel()
	store := createTestStore(t)
	admission, _ := createTestAdmission(t, store)
	const account = "ephemeral:cfg"
	key := domain.AccountKey{LedgerName: testLedgerName, Account: account}

	batch := store.OpenWriteSession()
	_, err := admission.attrs.Ledger.Set(batch, (domain.LedgerKey{Name: testLedgerName}).Bytes(), &commonpb.LedgerInfo{
		AccountTypes: map[string]*commonpb.AccountType{
			"ephemeral": {Name: "ephemeral", Pattern: "ephemeral:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL},
		},
	})
	require.NoError(t, err)
	_, err = admission.attrs.AccountIncarnation.Set(batch, key.Bytes(), &commonpb.AccountIncarnation{
		BirthSequence: 1, VolumeCount: 1, LiveVolumeCount: 1, Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL,
	})
	require.NoError(t, err)
	require.NoError(t, batch.Commit())
	writeVolume(t, admission, testLedgerName, account, "USD/2", 5, 0)
	writeAccountMetadata(t, admission, testLedgerName, account, "dest", commonpb.NewStringValue("old-destination"))
	drain := applyOrder(testLedgerName, &raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_CreateTransaction{
		CreateTransaction: &raftcmdpb.CreateTransactionOrder{Postings: []*commonpb.Posting{posting(account, "world", "USD/2", 5)}},
	}})
	script := scriptOrder(testLedgerName, `
vars {
  account $dst = meta(@ephemeral:cfg, "dest")
}
send [USD/2 1] (source = @world destination = $dst)
`)
	orders := []*raftcmdpb.Order{drain, script}
	overlay := newBulkOverlay()
	needs, perOrder, err := admission.extractPreloadNeeds(t.Context(), orders, overlay)
	require.NoError(t, err)
	require.NoError(t, admission.resolveScriptsAndEnrichNeeds(t.Context(), orders, overlay, needs, perOrder, false))

	journal := domain.VerifyPreparationReadsStrictly(script.GetTechnical().GetPreparationReadJournal().GetReads())
	read, err := journal.Begin(dal.SubAttrMetadata, domain.MetadataKey{AccountKey: key, Key: "dest"})
	require.NoError(t, err)
	require.NoError(t, read.Observe("", false))
	require.NoError(t, journal.Complete())
	require.False(t, perOrder[1].Has(dal.SubAttrVolume, domain.NewVolumeKey(testLedgerName, "old-destination", "USD/2", "").Bytes()))
}
