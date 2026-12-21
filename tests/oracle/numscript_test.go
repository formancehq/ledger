//go:build antithesis

package oracle

import (
	"fmt"
	"math/big"
	"math/rand"
	"strings"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/tests/numscriptgen"
	"github.com/formancehq/ledger/v3/tests/oracle/oracletest"
)

func scriptReq(ledger, plain string, vars map[string]string, force bool) *servicepb.Request {
	return createReq(ledger, &servicepb.CreateTransactionPayload{
		Script: &commonpb.Script{Plain: plain, Vars: vars},
		Force:  force,
	})
}

func referenceReq(ledger, name, version string, vars map[string]string) *servicepb.Request {
	return createReq(ledger, &servicepb.CreateTransactionPayload{
		ScriptReference: &servicepb.ScriptReference{Name: name, Version: version, Vars: vars},
	})
}

func createReq(ledger string, ct *servicepb.CreateTransactionPayload) *servicepb.Request {
	return &servicepb.Request{Type: &servicepb.Request_Apply{Apply: &servicepb.LedgerApplyRequest{
		Ledger: ledger,
		Action: &servicepb.LedgerAction{Data: &servicepb.LedgerAction_CreateTransaction{CreateTransaction: ct}},
	}}}
}

func saveReq(ledger, name, version, content string) *servicepb.Request {
	return &servicepb.Request{Type: &servicepb.Request_SaveNumscript{SaveNumscript: &servicepb.SaveNumscriptRequest{
		Ledger: ledger, Name: name, Version: version, Content: content,
	}}}
}

const sendTen = `send [USD 10] (
	source = @a:1
	destination = @b:1
)`

func TestScript_FundsFloorAndForce(t *testing.T) {
	t.Parallel()

	unfunded := NewGlobalState().Apply(bulkOf(scriptReq("L", sendTen, nil, false)))
	require.False(t, unfunded.OK)
	require.Equal(t, domain.ErrReasonInsufficientFunds, unfunded.Reason)

	forced := NewGlobalState().Apply(bulkOf(scriptReq("L", sendTen, nil, true)))
	require.True(t, forced.OK)
	require.Len(t, forced.Orders[0].Postings, 1)

	funded := NewGlobalState().Apply(bulkOf(
		oracletest.TxReqL("L", "world", "a:1", "USD", 10),
		scriptReq("L", sendTen, nil, false),
	))
	require.True(t, funded.OK)

	ls := funded.State.Ledger("L")
	require.Equal(t, "10", dec(ls.vol(VolumeKey{"b:1", "USD", ""}).Input))
	require.True(t, ls.txs.Get(1).scripted)
}

// Under force every balance reads as 2^256, so a balance() origin sent whole
// is one past the widest amount a posting can carry.
func TestScript_ForcedBalanceOverflowsPosting(t *testing.T) {
	t.Parallel()

	res := NewGlobalState().Apply(bulkOf(scriptReq("L", `vars {
	monetary $all = balance(@a:1, USD)
}
send $all (
	source = @a:1
	destination = @b:1
)`, nil, true)))
	require.False(t, res.OK)
	require.Equal(t, domain.ErrReasonNumscriptExecutionError, res.Reason)
}

func TestScript_MetadataMergeCallerWins(t *testing.T) {
	t.Parallel()

	res := NewGlobalState().Apply(bulkOf(createReq("L", &servicepb.CreateTransactionPayload{
		Script: &commonpb.Script{Plain: `send [USD 1] (
	source = @world
	destination = @b:1
)
set_tx_meta("k", "script")
set_tx_meta("only", "script")
set_account_meta(@b:1, "k", "script")`},
		Metadata: map[string]*commonpb.MetadataValue{"k": commonpb.NewStringValue("caller")},
		AccountMetadata: map[string]*commonpb.MetadataMap{
			"b:1": {Values: map[string]*commonpb.MetadataValue{"k": commonpb.NewStringValue("caller")}},
		},
	})))
	require.True(t, res.OK)

	tx := res.State.Ledger("L").txs.Get(0)
	require.Equal(t, "s:caller", MetaValueString(tx.metadata["k"]))
	require.Equal(t, "s:script", MetaValueString(tx.metadata["only"]))
	require.Equal(t, "s:caller", MetaValueString(res.Orders[0].AccountMetadata["b:1"].GetValues()["k"]))
}

func TestScript_EmptyResultRejected(t *testing.T) {
	t.Parallel()

	res := NewGlobalState().Apply(bulkOf(scriptReq("L", `set_tx_meta("k", "v")`, nil, false)))
	require.False(t, res.OK)
	require.Equal(t, domain.ErrReasonValidation, res.Reason)
}

func TestScript_AdmissionRejections(t *testing.T) {
	t.Parallel()

	parse := NewGlobalState().Apply(bulkOf(scriptReq("L", "send [USD 1] (", nil, false)))
	require.Equal(t, domain.ErrReasonNumscriptParseError, parse.Reason)

	missingVar := NewGlobalState().Apply(bulkOf(scriptReq("L", `vars {
	account $dst
}
send [USD 1] (
	source = @world
	destination = $dst
)`, nil, false)))
	require.Equal(t, domain.ErrReasonNumscriptExecutionError, missingVar.Reason)

	unknown := NewGlobalState().Apply(bulkOf(referenceReq("L", "ns", "latest", nil)))
	require.Equal(t, domain.ErrReasonNumscriptNotFound, unknown.Reason)

	both := NewGlobalState().Apply(bulkOf(createReq("L", &servicepb.CreateTransactionPayload{
		Script:          &commonpb.Script{Plain: sendTen},
		ScriptReference: &servicepb.ScriptReference{Name: "ns", Version: "latest"},
	})))
	require.Equal(t, domain.ErrReasonValidation, both.Reason)
}

// A completed missing metadata read produces a VM failure at apply.
func TestScript_MissingMetadataFailsAtApply(t *testing.T) {
	t.Parallel()

	res := NewGlobalState().Apply(bulkOf(scriptReq("L", `vars {
	account $dst = meta(@cfg:1, "dst")
}
send [USD 1] (
	source = @world
	destination = $dst
)`, nil, false)))
	require.False(t, res.OK)
	require.Equal(t, domain.ErrReasonNumscriptExecutionError, res.Reason)
}

func TestScript_LibraryVersions(t *testing.T) {
	t.Parallel()

	saved := NewGlobalState().Apply(bulkOf(
		saveReq("L", "ns", "1.2.0", sendTen),
		saveReq("L", "ns", "1.10.0", `send [EUR 1] (
	source = @world
	destination = @b:1
)`),
		saveReq("L", "ns", "1.3.0", sendTen),
	))
	require.True(t, saved.OK)
	require.Equal(t, "1.10.0", saved.State.Ledger("L").NumscriptLatest("ns"))
	require.Equal(t, "ns", saved.Orders[0].SavedNumscript.GetName())
	require.Empty(t, saved.State.Ledger("L").LogIDs(), "a save takes no ledger-local log id")

	dup := saved.State.Apply(bulkOf(saveReq("L", "ns", "1.2.0", sendTen)))
	require.Equal(t, domain.ErrReasonNumscriptVersionAlreadyExists, dup.Reason)

	badVersion := saved.State.Apply(bulkOf(saveReq("L", "ns", "1.2", sendTen)))
	require.Equal(t, domain.ErrReasonNumscriptInvalidVersion, badVersion.Reason)

	badScript := saved.State.Apply(bulkOf(saveReq("L", "ns", "2.0.0", "send (")))
	require.Equal(t, domain.ErrReasonNumscriptParseError, badScript.Reason)

	latest := saved.State.Apply(bulkOf(referenceReq("L", "ns", "latest", nil)))
	require.True(t, latest.OK)
	require.Equal(t, "EUR", latest.Orders[0].Postings[0].GetAsset())

	exact := saved.State.Apply(bulkOf(referenceReq("L", "ns", "1.3.0", nil)))
	require.Equal(t, domain.ErrReasonInsufficientFunds, exact.Reason)

	unknownVersion := saved.State.Apply(bulkOf(referenceReq("L", "ns", "9.9.9", nil)))
	require.Equal(t, domain.ErrReasonNumscriptNotFound, unknownVersion.Reason)

	selector := saved.State.Apply(bulkOf(referenceReq("L", "ns", "1", nil)))
	require.Equal(t, domain.ErrReasonNumscriptInvalidVersion, selector.Reason)

	// A save earlier in the same bulk is visible to a reference after it.
	sameBulk := NewGlobalState().Apply(bulkOf(
		saveReq("L", "other", "1.0.0", `send [USD 1] (
	source = @world
	destination = @b:1
)`),
		referenceReq("L", "other", "latest", nil),
	))
	require.True(t, sameBulk.OK)
	require.Equal(t, "other", sameBulk.State.Ledger("L").txs.Get(0).template)
}

// TestScript_NumscriptSelect pins the read-side selector table, including that
// a non-canonical spelling of a stored version resolves nothing.
func TestScript_NumscriptSelect(t *testing.T) {
	t.Parallel()

	saved := NewGlobalState().Apply(bulkOf(
		saveReq("L", "ns", "1.2.0", sendTen),
		saveReq("L", "ns", "1.10.0", sendTen),
		saveReq("L", "ns", "1.3.0", sendTen),
	))
	require.True(t, saved.OK)

	lib := saved.State.Ledger("L")

	for selector, want := range map[string]string{
		"":       "1.10.0",
		"latest": "1.10.0",
		"1":      "1.10.0",
		"1.2":    "1.2.0",
		"1.10":   "1.10.0",
		"1.3.0":  "1.3.0",
	} {
		version, content, ok := lib.NumscriptSelect("ns", selector)
		require.True(t, ok, "selector %q", selector)
		require.Equal(t, want, version, "selector %q", selector)
		require.Equal(t, sendTen, content, "selector %q", selector)
	}

	for _, selector := range []string{"1.1", "2", "9.9.9", "01.3.0", "1.03.0", "1.3.00", "01", "1.02", "x", "1.", "1.3.0.0"} {
		_, _, ok := lib.NumscriptSelect("ns", selector)
		require.False(t, ok, "selector %q", selector)
	}

	_, _, ok := lib.NumscriptSelect("missing", "1")
	require.False(t, ok)
}

func TestScript_TemplateLastUsed(t *testing.T) {
	t.Parallel()

	fromWorld := `send [USD 1] (
	source = @world
	destination = @b:1
)`
	stamped := func(data uint64) *servicepb.Request {
		return createReq("L", &servicepb.CreateTransactionPayload{
			ScriptReference: &servicepb.ScriptReference{Name: "w", Version: "latest"},
			Timestamp:       &commonpb.Timestamp{Data: data},
		})
	}

	res := NewGlobalState().Apply(bulkOf(
		saveReq("L", "w", "1.0.0", fromWorld),
		stamped(300),
		scriptReq("L", fromWorld, nil, false),
		referenceReq("L", "w", "latest", nil),
		stamped(100),
	))
	require.True(t, res.OK)

	ls := res.State.Ledger("L")
	latest, exact := ls.TemplateLastUsed("w", 0)
	require.Nil(t, latest)
	require.True(t, exact)

	latest, exact = ls.TemplateLastUsed("w", 1)
	require.Equal(t, uint64(300), latest.GetData())
	require.True(t, exact)

	latest, exact = ls.TemplateLastUsed("w", 3)
	require.Equal(t, uint64(300), latest.GetData())
	require.False(t, exact, "the unstamped create's timestamp is not known yet")

	res.State.LearnTxStamps("L", 3, &commonpb.Timestamp{Data: 500}, nil, nil)
	latest, exact = res.State.Ledger("L").TemplateLastUsed("w", 3)
	require.Equal(t, uint64(500), latest.GetData())
	require.True(t, exact)

	latest, _ = res.State.Ledger("L").TemplateLastUsed("w", 2)
	require.Equal(t, uint64(500), latest.GetData(), "the inline script is not an invocation")
}

func TestScript_FingerprintDistinguishesLibraries(t *testing.T) {
	t.Parallel()

	a := NewGlobalState().Apply(bulkOf(saveReq("L", "ns", "1.0.0", sendTen)))
	b := NewGlobalState().Apply(bulkOf(saveReq("L", "ns", "1.0.1", sendTen)))
	require.NotEqual(t, hashState(a.State), hashState(b.State))
}

// Admission resolves a reference against every save ahead of it in the batch,
// even one the FSM will refuse: a garbled save shadows the library, so the
// reference resolves to text that does not parse instead of to nothing. That
// parse failure is the FSM's to decide, and the FSM refuses the save before it
// reaches the reference.
func TestScript_ReferenceSeesRefusedSameBulkSave(t *testing.T) {
	t.Parallel()

	for _, selector := range []string{"latest", "1.0.0"} {
		garbled := bulkOf(
			saveReq("L", "ns", "1.0.0", "send ("),
			referenceReq("L", "ns", selector, nil),
		)
		verdict := NewGlobalState().Admit(garbled)
		require.Nil(t, verdict.rejection, selector)
		require.Contains(t, verdict.replanned, 1, selector)

		res := NewGlobalState().Apply(garbled)
		require.Equal(t, domain.ErrReasonNumscriptParseError, res.Reason, selector)
		require.Len(t, res.Orders, 1, selector)
	}

	// A missing reference is left to the FSM, which refuses the save first.
	exact := bulkOf(
		saveReq("L", "ns", "1.0", sendTen),
		referenceReq("L", "ns", "1.0.0", nil),
	)
	require.Equal(t, Admission{absent: map[int]bool{1: true}}, NewGlobalState().Admit(exact))
	require.Equal(t, domain.ErrReasonNumscriptInvalidVersion, NewGlobalState().Apply(exact).Reason)

	missing := bulkOf(referenceReq("L", "ns", "1.0.0", nil))
	require.Equal(t, Admission{absent: map[int]bool{0: true}}, NewGlobalState().Admit(missing))
	require.Equal(t, domain.ErrReasonNumscriptNotFound, NewGlobalState().Apply(missing).Reason)
}

// Every generated script, seeded the way the driver seeds it, gets a verdict
// from the oracle without panicking — and enough of them commit for the
// generator to be worth running.
func TestScript_GeneratedScriptsAreTotal(t *testing.T) {
	t.Parallel()

	rng := rand.New(rand.NewSource(1))
	accounts := make([]string, 15)
	for i := range accounts {
		accounts[i] = fmt.Sprintf("t-%d:%d", i%3, i)
	}

	outcomes := map[string]int{}
	for range 2000 {
		gen := numscriptgen.GenerateFor(rng, accounts)

		var seeds []*servicepb.Request
		for k, amount := range gen.Balances {
			if amount.Sign() > 0 {
				seeds = append(seeds, oracletest.TxReqL("L", "world", k.Account, k.Asset, amount.Int64()))
			} else if amount.Sign() < 0 {
				seeds = append(seeds, createReq("L", &servicepb.CreateTransactionPayload{
					Postings: []*commonpb.Posting{commonpb.NewPosting(k.Account, "world", k.Asset, new(big.Int).Neg(amount))},
					Force:    true,
				}))
			}
		}

		for k, v := range gen.Metadata {
			seeds = append(seeds, &servicepb.Request{Type: &servicepb.Request_Apply{Apply: &servicepb.LedgerApplyRequest{
				Ledger: "L",
				Action: &servicepb.LedgerAction{Data: &servicepb.LedgerAction_AddMetadata{AddMetadata: &commonpb.SaveMetadataCommand{
					Target:   &commonpb.Target{Target: &commonpb.Target_Account{Account: &commonpb.TargetAccount{Addr: k.Account}}},
					Metadata: map[string]*commonpb.MetadataValue{k.Key: commonpb.NewStringValue(v)},
				}}},
			}}})
		}

		seeded := NewGlobalState().Apply(bulkOf(seeds...))
		require.True(t, seeded.OK || len(seeds) == 0, seeded.Reason)

		res := seeded.State.Apply(keyedBulk("k", scriptReq("L", gen.Script, gen.Vars, rng.Intn(8) == 0)))
		reason := res.Reason
		if res.OK {
			reason = "OK"
		}

		outcomes[reason]++
	}

	t.Logf("outcomes: %v", outcomes)
	require.Greater(t, outcomes["OK"], 500)
}

// Admission resolves a script against the batch's earlier orders as bare
// effects, whether or not the FSM would accept those orders.
func TestScript_AdmissionSeesEffectsTheFSMRefuses(t *testing.T) {
	t.Parallel()

	readsBalance := scriptReq("L", `vars {
	monetary $m = balance(@a:1, USD)
}
send $m (
	source = @a:1
	destination = @b:1
)`, nil, false)

	// The unfunded debit fails the floor in the FSM, yet admission folds it:
	// a:1 reads a negative balance. The VM leaves the outcome to the FSM.
	bulk := bulkOf(oracletest.TxReqL("L", "a:1", "b:1", "USD", 10), readsBalance)
	var observedBalance *big.Int
	verdict := NewGlobalState().admitScripts(bulk, func(store *scriptStore) {
		var err error
		observedBalance, err = store.GetBalance(t.Context(), "a:1", "", "USD", "")
		require.NoError(t, err)
	})
	require.Nil(t, verdict.rejection)
	require.Equal(t, big.NewInt(-10), observedBalance)
	require.Equal(t, domain.ErrReasonInsufficientFunds, NewGlobalState().Apply(bulk).Reason)

	readsMeta := scriptReq("L", `vars {
	account $dst = meta(@cfg:1, "dst")
}
send [USD 1] (
	source = @world
	destination = $dst
)`, nil, false)

	// The chart refuses the metadata write in the FSM; admission still sees it.
	strict := NewGlobalState().Apply(bulkOf(oracletest.AddTypeReq("users")))
	require.True(t, strict.OK)

	bulk = bulkOf(oracletest.AddAccountMetaReq("cfg:1", "dst", commonpb.NewStringValue("b:1")), readsMeta)
	var observedDestination string
	verdict = strict.State.admitScripts(bulk, func(store *scriptStore) {
		var present bool
		var err error
		observedDestination, present, err = store.GetMetadata(t.Context(), "cfg:1", "", "dst")
		require.NoError(t, err)
		require.True(t, present)
	})
	require.Nil(t, verdict.rejection)
	require.Equal(t, "b:1", observedDestination)
	require.Equal(t, domain.ErrReasonAccountNotMatchingType, strict.State.Apply(bulk).Reason)
}

// Admission's batch effects are exact: a debit the FSM would refuse as a
// volume overflow still leaves the account negative for a later balance().
// The FSM refuses the debit before reaching that script.
func TestScript_AdmissionEffectsDoNotWrap(t *testing.T) {
	t.Parallel()

	var maxAmount uint256.Int
	maxAmount.SetAllOne()
	huge := &commonpb.Posting{Source: "a:1", Destination: "b:1", Amount: commonpb.NewUint256(&maxAmount), Asset: "USD"}
	two := &commonpb.Posting{Source: "a:1", Destination: "b:1", Amount: commonpb.NewUint256FromUint64(2), Asset: "USD"}

	// a:1 holds 10 and has already sent 2^256-1 under force: its output is
	// one short of the counter's ceiling.
	seeded := NewGlobalState().Apply(bulkOf(oracletest.TxReqL("L", "world", "a:1", "USD", 10)))
	require.True(t, seeded.OK)
	seeded = seeded.State.Apply(bulkOf(oracletest.TxReqMulti(true, huge)))
	require.True(t, seeded.OK)

	readsBalance := scriptReq("L", `vars {
	monetary $m = balance(@a:1, USD)
}
send $m (
	source = @world
	destination = @c:1
)`, nil, false)
	bulk := bulkOf(oracletest.TxReqMulti(true, two), readsBalance)

	// The FSM alone refuses the debit: a:1's output cannot take two more.
	require.Equal(t, domain.ErrReasonVolumeOverflow, seeded.State.ApplyAdmitted(bulk, Admission{}).Reason)

	// Admission folds the debit exactly. The FSM reaches the earlier debit
	// first and refuses it before running the dependent script.
	var observedBalance *big.Int
	verdict := seeded.State.admitScripts(bulk, func(store *scriptStore) {
		var err error
		observedBalance, err = store.GetBalance(t.Context(), "a:1", "", "USD", "")
		require.NoError(t, err)
	})
	require.Nil(t, verdict.rejection)
	require.Equal(t, new(big.Int).Sub(big.NewInt(8), maxAmount.ToBig()), observedBalance)
	require.Equal(t, domain.ErrReasonVolumeOverflow, seeded.State.Apply(bulk).Reason)
}

// scriptFixtures is a ledger holding a transaction under reference R and the
// library entry ns0@1.0.0, with the same ledger after a delete.
func scriptFixtures(t *testing.T) (live, deleted GlobalState) {
	t.Helper()

	res := NewGlobalState().Apply(bulkOf(&servicepb.Request{Type: &servicepb.Request_CreateLedger{
		CreateLedger: &servicepb.CreateLedgerRequest{Name: "L"},
	}}))
	require.True(t, res.OK, res.Reason)

	res = res.State.Apply(bulkOf(
		oracletest.TxReqRefL("L", "R", "world", "a", "USD", 10),
		saveReq("L", "ns0", "1.0.0", "send [USD 1] (source = @world destination = @a)"),
	))
	require.True(t, res.OK, res.Reason)
	live = res.State

	res = live.Apply(bulkOf(&servicepb.Request{Type: &servicepb.Request_DeleteLedger{
		DeleteLedger: &servicepb.DeleteLedgerRequest{Name: "L"},
	}}))
	require.True(t, res.OK, res.Reason)

	return live, res.State
}

func withReference(req *servicepb.Request, ref string, skippable bool) *servicepb.Request {
	req.GetApply().GetAction().GetCreateTransaction().Reference = ref
	if skippable {
		req.GetApply().SkippableReasons = []commonpb.ErrorReason{commonpb.ErrorReason_ERROR_REASON_TRANSACTION_REFERENCE_CONFLICT}
	}

	return req
}

const metaReadScript = `vars {
	account $dst = meta(@cfg:1, "dst")
}
send [USD 1] (
	source = @world
	destination = $dst
)`

// A delete can commit between a bulk's admission and its apply. Admission then
// saw the live ledger and the FSM refuses the order on the deleted one — unless
// admission forwarded an order the FSM cannot skip on its reference, which
// fails before the deleted-ledger check.
func TestScript_AdmissionOlderThanApply(t *testing.T) {
	t.Parallel()

	live, deleted := scriptFixtures(t)

	skipped := bulkOf(withReference(scriptReq("L", metaReadScript, nil, false), "R", true))
	require.True(t, live.Apply(skipped).OK)
	require.Equal(t, domain.ErrReasonLedgerDeleted, deleted.ApplyAdmitted(skipped, live.Admit(skipped)).Reason)

	forwarded := bulkOf(scriptReq("L", metaReadScript, nil, false))
	require.Equal(t, domain.ErrReasonNumscriptExecutionError, live.Apply(forwarded).Reason)
	require.Equal(t, domain.ErrReasonLedgerDeleted, deleted.ApplyAdmitted(forwarded, live.Admit(forwarded)).Reason)
}

// A forwarded order fails the batch when the FSM reaches it: an earlier
// order's rejection wins, and a later order is never executed.
func TestScript_ForwardedOrderFailsInSequence(t *testing.T) {
	t.Parallel()

	live, _ := scriptFixtures(t)

	missingRevert := oracletest.RevertReqL("L", 999, false)
	alone := live.Apply(bulkOf(missingRevert))
	require.False(t, alone.OK)
	require.NotEqual(t, domain.ErrReasonPreloadUnavailable, alone.Reason)

	res := live.ApplyAdmitted(bulkOf(missingRevert, scriptReq("L", metaReadScript, nil, false)), Admission{forwarded: map[int]bool{1: true}})
	require.Equal(t, alone.Reason, res.Reason)
	require.Len(t, res.Orders, 1)

	res = live.ApplyAdmitted(bulkOf(scriptReq("L", metaReadScript, nil, false), missingRevert), Admission{forwarded: map[int]bool{0: true}})
	require.Equal(t, domain.ErrReasonPreloadUnavailable, res.Reason)
	require.Len(t, res.Orders, 1)
}

// The FSM checks the deleted ledger before executing a script with missing metadata.
func TestScript_AdmissionOnDeletedLedger(t *testing.T) {
	t.Parallel()

	_, deleted := scriptFixtures(t)

	require.Equal(t, domain.ErrReasonLedgerDeleted,
		deleted.Apply(bulkOf(withReference(scriptReq("L", metaReadScript, nil, false), "R", true))).Reason)
	require.Equal(t, domain.ErrReasonLedgerDeleted,
		deleted.Apply(bulkOf(withReference(scriptReq("L", metaReadScript, nil, false), "R", false))).Reason)
	require.Equal(t, domain.ErrReasonLedgerDeleted, deleted.Apply(bulkOf(referenceReq("L", "ns0", "1.0.0", nil))).Reason)
	require.Equal(t, domain.ErrReasonNumscriptParseError, deleted.Apply(bulkOf(scriptReq("L", "send [USD", nil, false))).Reason)
	require.Equal(t, domain.ErrReasonLedgerDeleted,
		deleted.Apply(bulkOf(scriptReq("L", "send [USD 1] (source = @world destination = @a)", nil, false))).Reason)
}

const unplannableScript = `vars {
	monetary $m
}
send $m (
	source = @world
	destination = @a
)`

const unplannableAfterReadScript = `vars {
	monetary $b = balance(@a, USD)
}
send [USD 1] (
	source = @a with scaling through @pool
	destination = @b
)`

// A keyed create the FSM can skip on its reference forwards its planning failure.
// Admission plans it whatever it predicts and hands a planning failure to the
// FSM, which skips the order or re-plans it to the same failure.
func TestScript_SkippableReferenceLeavesPlanningFailureToFSM(t *testing.T) {
	t.Parallel()

	live, _ := scriptFixtures(t)

	unplannable := func(ref string, skippable bool) *servicepb.Request {
		return withReference(scriptReq("L", unplannableScript, map[string]string{"m": "@world"}, false), ref, skippable)
	}

	refused := live.Admit(bulkOf(unplannable("fresh", false)))
	require.Equal(t, domain.ErrReasonNumscriptCompileError, refused.rejection.Reason())

	// The reference exists: admission still plans the script, and the FSM skips.
	skipped := Bulk{Requests: []*servicepb.Request{unplannable("R", true)}, IdempotencyKey: "k"}
	verdict := live.Admit(skipped)
	require.Nil(t, verdict.rejection)
	require.Contains(t, verdict.replanned, 0)

	committed := live.ApplyAdmitted(skipped, verdict)
	require.True(t, committed.OK, committed.Reason)
	require.NotNil(t, committed.Orders[0].Skipped)

	// The ledger delete purges the reference; the same key still replays.
	deleted := committed.State.Apply(bulkOf(&servicepb.Request{Type: &servicepb.Request_DeleteLedger{
		DeleteLedger: &servicepb.DeleteLedgerRequest{Name: "L"},
	}}))
	require.True(t, deleted.OK, deleted.Reason)
	require.True(t, deleted.State.Apply(skipped).OK)

	skipped.IdempotencyKey = "fresh-key"
	require.Equal(t, domain.ErrReasonLedgerDeleted, deleted.State.Apply(skipped).Reason)

	// The reference is free: the FSM refuses with admission's reason.
	fresh := Bulk{Requests: []*servicepb.Request{unplannable("fresh", true)}, IdempotencyKey: "fresh"}
	verdict = live.Admit(fresh)
	require.Nil(t, verdict.rejection)
	require.Contains(t, verdict.replanned, 0)
	require.Equal(t, refused.rejection.Reason(), live.ApplyAdmitted(fresh, verdict).Reason)
}

func TestScript_EphemeralIdempotencyKeyLeavesPlanningFailureToFSM(t *testing.T) {
	t.Parallel()

	live, _ := scriptFixtures(t)
	unplannable := withReference(scriptReq("L", unplannableScript, map[string]string{"m": "@world"}, false), "R", true)
	bulk := bulkOf(oracletest.TxReqL("L", "unfunded", "a", "USD", 1), unplannable)

	require.Equal(t, domain.ErrReasonNumscriptCompileError, live.Apply(bulk).Reason)

	bulk.HasEphemeralIdempotencyKey = true
	verdict := live.Admit(bulk)
	require.Nil(t, verdict.rejection)
	require.Contains(t, verdict.replanned, 1)
	require.Equal(t, domain.ErrReasonInsufficientFunds, live.ApplyAdmitted(bulk, verdict).Reason)
}

// A library reference's planning failure is never refused at admission: the
// version may have been missing, and NUMSCRIPT_NOT_FOUND frozen under the key,
// on an earlier attempt. The FSM re-plans it to the same failure. The same
// script sent inline is refused.
func TestScript_ReferencePlanningFailureIsLeftToFSM(t *testing.T) {
	t.Parallel()

	live, _ := scriptFixtures(t)
	vars := map[string]string{"m": "@world"}

	inline := live.Admit(bulkOf(scriptReq("L", unplannableScript, vars, false)))
	require.Equal(t, domain.ErrReasonNumscriptCompileError, inline.rejection.Reason())

	saved := live.Apply(bulkOf(saveReq("L", "bad", "1.0.0", unplannableScript)))
	require.True(t, saved.OK, saved.Reason)

	for _, selector := range []string{"1.0.0", "latest"} {
		bulk := bulkOf(referenceReq("L", "bad", selector, vars))

		require.Equal(t, Admission{absent: map[int]bool{0: true}}, live.Admit(bulk), selector)
		require.Equal(t, domain.ErrReasonNumscriptNotFound, live.Apply(bulk).Reason, selector)

		verdict := saved.State.Admit(bulk)
		require.Nil(t, verdict.rejection, selector)
		require.Empty(t, verdict.forwarded, selector)
		require.Contains(t, verdict.replanned, 0, selector)
		require.Equal(t, inline.rejection.Reason(), saved.State.ApplyAdmitted(bulk, verdict).Reason, selector)
	}
}

// A forwarded planning failure holds for the version "latest" resolved to at
// admission. A greater version saved before the bulk applies is outside the
// order's coverage, so the FSM rejects the order as a stale proposal even when
// that version fails the same way over the same inputs.
func TestScript_ReplannedFailureIsStaleWhenLatestAdvances(t *testing.T) {
	t.Parallel()

	live, _ := scriptFixtures(t)
	vars := map[string]string{"m": "@world"}

	first := live.Apply(bulkOf(saveReq("L", "bad", "1.0.0", unplannableScript)))
	require.True(t, first.OK, first.Reason)

	second := first.State.Apply(bulkOf(saveReq("L", "bad", "2.0.0", unplannableScript)))
	require.True(t, second.OK, second.Reason)

	bulk := bulkOf(referenceReq("L", "bad", "latest", vars))
	verdict := first.State.Admit(bulk)
	require.Contains(t, verdict.replanned, 0)
	require.Equal(t, domain.ErrReasonNumscriptCompileError, first.State.ApplyAdmitted(bulk, verdict).Reason)

	readmitted := second.State.Admit(bulk)
	require.NotEqual(t, verdict.Key(), readmitted.Key())

	stale := second.State.ApplyAdmitted(bulk, verdict)
	require.Equal(t, domain.ErrStaleInputsResolution.Reason(), stale.Reason)
	require.Equal(t, hashState(second.State), hashState(stale.State))
	require.Equal(t, domain.ErrReasonNumscriptCompileError, second.State.ApplyAdmitted(bulk, readmitted).Reason)

	exact := bulkOf(referenceReq("L", "bad", "1.0.0", vars))
	require.Equal(t, domain.ErrReasonNumscriptCompileError, second.State.ApplyAdmitted(exact, first.State.Admit(exact)).Reason)
}

func TestScript_PreparedLatestIsStaleWhenVersionAdvances(t *testing.T) {
	t.Parallel()

	live, _ := scriptFixtures(t)
	first := live.Apply(bulkOf(saveReq("L", "prepared", "1.0.0", "send [USD 1] (source = @world destination = @first)")))
	require.True(t, first.OK, first.Reason)

	bulk := bulkOf(referenceReq("L", "prepared", "latest", nil))
	admitted := first.State.Admit(bulk)
	require.Equal(t, "1.0.0", admitted.latestVersions[0])

	second := first.State.Apply(bulkOf(saveReq("L", "prepared", "2.0.0", "send [USD 1] (source = @world destination = @second)")))
	require.True(t, second.OK, second.Reason)
	stale := second.State.ApplyAdmitted(bulk, admitted)
	require.Equal(t, domain.ErrStaleInputsResolution.Reason(), stale.Reason)
	require.Equal(t, hashState(second.State), hashState(stale.State))

	readmitted := second.State.Admit(bulk)
	require.Equal(t, "2.0.0", readmitted.latestVersions[0])
	require.NotEqual(t, admitted.Key(), readmitted.Key())
	applied := second.State.ApplyAdmitted(bulk, readmitted)
	require.True(t, applied.OK, applied.Reason)
}

// A reference admission found missing is bound to its absence. When the script
// is saved before the bulk applies, the FSM rejects the order as stale and
// never runs a script admission did not plan. A re-admitted retry runs it.
func TestScript_MissingReferenceSavedBeforeApplyIsStale(t *testing.T) {
	t.Parallel()

	live, _ := scriptFixtures(t)
	saved := live.Apply(bulkOf(saveReq("L", "late", "1.0.0", "send [USD 1] (source = @world destination = @a)")))
	require.True(t, saved.OK, saved.Reason)

	for _, selector := range []string{"1.0.0", "latest"} {
		bulk := bulkOf(referenceReq("L", "late", selector, nil))

		verdict := live.Admit(bulk)
		require.True(t, verdict.absent[0], selector)
		require.NotEqual(t, verdict.Key(), saved.State.Admit(bulk).Key(), selector)
		require.Equal(t, domain.ErrReasonNumscriptNotFound, live.ApplyAdmitted(bulk, verdict).Reason, selector)

		stale := saved.State.ApplyAdmitted(bulk, verdict)
		require.Equal(t, domain.ErrStaleInputsResolution.Reason(), stale.Reason, selector)
		require.Equal(t, hashState(saved.State), hashState(stale.State), selector)

		require.True(t, saved.State.Apply(bulk).OK, selector)
	}
}

// A forwarded order the FSM can skip on its reference is checked against the
// reference when the FSM reaches it: a reference committed since admission
// skips the order, a free one fails the batch.
func TestScript_ForwardedOrderChecksItsReferenceFirst(t *testing.T) {
	t.Parallel()

	live, _ := scriptFixtures(t)

	bulk := bulkOf(withReference(scriptReq("L", metaReadScript, nil, false), "late", true))
	verdict := Admission{forwarded: map[int]bool{0: true}}
	require.Equal(t, domain.ErrReasonPreloadUnavailable, live.ApplyAdmitted(bulk, verdict).Reason)

	taken := live.Apply(bulkOf(oracletest.TxReqRefL("L", "late", "world", "a", "USD", 1)))
	require.True(t, taken.OK, taken.Reason)

	skipped := taken.State.ApplyAdmitted(bulk, verdict)
	require.True(t, skipped.OK, skipped.Reason)
	require.NotNil(t, skipped.Orders[0].Skipped)

	unskippable := bulkOf(withReference(scriptReq("L", metaReadScript, nil, false), "late", false))
	require.Equal(t, domain.ErrReasonPreloadUnavailable, taken.State.ApplyAdmitted(unskippable, verdict).Reason)
}

// The compiler rejects scaling before the VM observes the wallet.
func TestScript_ReplannedCompileFailureIsIndependentOfBalanceChange(t *testing.T) {
	t.Parallel()

	live, _ := scriptFixtures(t)

	bulk := Bulk{Requests: []*servicepb.Request{withReference(scriptReq("L", unplannableAfterReadScript, nil, false), "fresh", true)}, IdempotencyKey: "scaling"}
	verdict := live.Admit(bulk)
	require.Nil(t, verdict.rejection)
	require.Contains(t, verdict.replanned, 0)
	require.Equal(t, domain.ErrNumscriptScalingUnsupported.Reason(), live.ApplyAdmitted(bulk, verdict).Reason)

	funded := live.Apply(bulkOf(oracletest.TxReqL("L", "world", "a", "USD", 5)))
	require.True(t, funded.OK, funded.Reason)
	require.Equal(t, domain.ErrNumscriptScalingUnsupported.Reason(), funded.State.ApplyAdmitted(bulk, verdict).Reason)
	require.Equal(t, domain.ErrNumscriptScalingUnsupported.Reason(), funded.State.Apply(bulk).Reason)
}

// Inline scaling fails at admission before the balance origin is evaluated.
func TestScript_InlineScalingRejectedBeforeStateRead(t *testing.T) {
	t.Parallel()

	live, _ := scriptFixtures(t)
	want := refuse("NUMSCRIPT_SCALING_UNSUPPORTED", nil)
	for _, force := range []bool{false, true} {
		got := live.Admit(bulkOf(scriptReq("L", unplannableAfterReadScript, nil, force)))
		require.True(t, want.equal(got.rejection), "force=%v: %+v", force, got.rejection)
		require.Empty(t, got.forwarded)
	}
}

func TestDescriptionReason(t *testing.T) {
	t.Parallel()

	for description, want := range map[string]string{
		"":                        "",
		"line one\n\tline two":    "",
		"Répartition":             "",
		strings.Repeat("d", 1024): "",
		strings.Repeat("d", 1025): domain.ErrNumscriptDescriptionTooLong.Reason(),
		"bad\x01description":      domain.ErrNumscriptDescriptionInvalidChar.Reason(),
		"bad\x7fdescription":      domain.ErrNumscriptDescriptionInvalidChar.Reason(),
		"bad\u0085description":    domain.ErrNumscriptDescriptionInvalidChar.Reason(),
		"bad\rdescription":        domain.ErrNumscriptDescriptionInvalidChar.Reason(),
	} {
		require.Equal(t, want, descriptionRejection(description).Reason(), "%q", description)
	}
}
