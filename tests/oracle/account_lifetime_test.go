//go:build antithesis

package oracle

import (
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/tests/oracle/oracletest"
)

func TestNormalAccountLifetimeChangesOnlyOnLaterWrites(t *testing.T) {
	t.Parallel()
	initial := NewGlobalState().Apply(bulkOf(
		oracletest.TxReq("world", "e:funded", "USD", 5),
		oracletest.TxReq("world", "e:metadata", "USD", 0),
		oracletest.AddAccountMetaReq("e:metadata", "owner", commonpb.NewStringValue("old")),
		oracletest.AddAccountMetaReq("e:untouched", "owner", commonpb.NewStringValue("untouched")),
	))
	require.True(t, initial.OK)
	before := initial.State.Fingerprint()
	changed := initial.State.Apply(bulkOf(oracletest.AddTypeReqP("e", commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL)))
	require.True(t, changed.OK)
	unchanged := changed.State.Ledger("L")
	require.True(t, unchanged.volumes.Has(VolumeKey{"e:funded", "USD", ""}))
	require.Equal(t, commonpb.NewStringValue("old"), unchanged.AccountMetadata("e:metadata")["owner"])
	drained := changed.State.Apply(bulkOf(
		oracletest.TxReq("e:funded", "world", "USD", 5),
		oracletest.AddAccountMetaReq("e:metadata", "owner", commonpb.NewStringValue("later")),
		oracletest.TxReq("world", "e:new", "USD", 2),
		oracletest.TxReq("e:new", "world", "USD", 2),
	))
	require.True(t, drained.OK)
	ls := drained.State.Ledger("L")
	require.False(t, ls.volumes.Has(VolumeKey{"e:funded", "USD", ""}))
	require.False(t, ls.volumes.Has(VolumeKey{"e:metadata", "USD", ""}))
	require.False(t, ls.volumes.Has(VolumeKey{"e:new", "USD", ""}))
	require.Empty(t, ls.AccountMetadata("e:metadata"))
	require.Equal(t, commonpb.NewStringValue("untouched"), ls.AccountMetadata("e:untouched")["owner"])
	require.Equal(t, before, initial.State.Fingerprint(), "forks cannot mutate prior lifetime state")
}

func TestAccountLifetimeUsesOrderedChartAndClosesMetadata(t *testing.T) {
	t.Parallel()
	born := NewGlobalState().Apply(bulkOf(
		oracletest.AddAccountMetaReq("e:new", "owner", commonpb.NewStringValue("fresh")),
		oracletest.AddTypeReqP("e", commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL),
	))
	require.True(t, born.OK)
	bornLedger := born.State.Ledger("L")
	require.Equal(t, commonpb.NewStringValue("fresh"), bornLedger.AccountMetadata("e:new")["owner"], "a chart-only order does not retroactively close an earlier metadata write")
	funded := born.State.Apply(bulkOf(
		oracletest.TxReq("world", "e:new", "USD", 5),
		oracletest.AddAccountMetaReq("e:new", "owner", commonpb.NewStringValue("funded")),
	))
	require.True(t, funded.OK)
	drained := funded.State.Apply(bulkOf(oracletest.TxReq("e:new", "world", "USD", 5)))
	require.True(t, drained.OK)
	drainedLedger := drained.State.Ledger("L")
	require.Empty(t, drainedLedger.AccountMetadata("e:new"))
	// A later write uses its current chart even for an existing NORMAL lifetime.
	normal := drained.State.Apply(bulkOf(oracletest.RemoveTypeReq("e"), oracletest.TxReq("world", "e:new", "USD", 2)))
	require.True(t, normal.OK)
	final := normal.State.Apply(bulkOf(oracletest.AddTypeReqP("e", commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL), oracletest.TxReq("e:new", "world", "USD", 2)))
	require.True(t, final.OK)
	require.False(t, final.State.Ledger("L").volumes.Has(VolumeKey{"e:new", "USD", ""}))
}

func TestAccountLifetimeRemovalAppliesFallbackOnLaterWrite(t *testing.T) {
	t.Parallel()
	normal := oracletest.AddTypeReq("normal")
	normal.GetAddAccountType().AccountType.Pattern = "e:{id}"
	fallback := oracletest.AddTypeReqP("fallback", commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL)
	fallback.GetAddAccountType().AccountType.Pattern = "{pool}:{id}"
	var s = NewGlobalState()
	for i, reqs := range [][]*servicepb.Request{
		{normal, fallback},
		{oracletest.TxReq("world", "e:old", "USD", 5)},
		{oracletest.RemoveTypeReq("normal")},
		{oracletest.TxReq("e:old", "world", "USD", 5)},
	} {
		got := s.Apply(bulkOf(reqs...))
		require.True(t, got.OK, got.Reason)
		s = got.State
		if i == 2 {
			require.True(t, s.Ledger("L").volumes.Has(VolumeKey{"e:old", "USD", ""}), "type removal does not scan or purge older accounts")
		}
	}
	require.False(t, s.Ledger("L").volumes.Has(VolumeKey{"e:old", "USD", ""}))
}

func TestAccountLifetimeRecreationIndependentOfBatchBoundaries(t *testing.T) {
	t.Parallel()
	initial := NewGlobalState().Apply(bulkOf(oracletest.AddTypeReqP("e", commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL), oracletest.TxReq("world", "e:one", "USD", 5), oracletest.AddAccountMetaReq("e:one", "owner", commonpb.NewStringValue("old"))))
	require.True(t, initial.OK)
	drain := oracletest.TxReq("e:one", "world", "USD", 5)
	refund := oracletest.TxReq("world", "e:one", "USD", 3)
	grouped := initial.State.Apply(bulkOf(drain, refund))
	require.True(t, grouped.OK)
	first := initial.State.Apply(bulkOf(drain))
	require.True(t, first.OK)
	split := first.State.Apply(bulkOf(refund))
	require.True(t, split.OK)
	// NORMAL account dates advance once per writing bulk, so the world
	// account legitimately differs when the same orders cross batch boundaries.
	groupedLedger := grouped.State.Ledger("L")
	splitLedger := split.State.Ledger("L")
	require.Equal(t, open(1, 2, normal), groupedLedger.Incarnation("world"))
	require.Equal(t, open(1, 3, normal), splitLedger.Incarnation("world"))
	require.Equal(t, open(2, 1, ephemeral), groupedLedger.Incarnation("e:one"))
	require.Equal(t, groupedLedger.Incarnation("e:one"), splitLedger.Incarnation("e:one"))

	// Normalize only the asserted date difference; all other state, including
	// volumes, history, usage and incarnation identity, must remain equal.
	splitLedger.incarnations = splitLedger.incarnations.Set("world", groupedLedger.Incarnation("world"))
	split.State.ledgers["L"] = splitLedger
	require.Equal(t, split.State.Fingerprint(), grouped.State.Fingerprint())
	ls := grouped.State.Ledger("L")
	require.Empty(t, ls.AccountMetadata("e:one"))
}

func TestAccountLifetimeAdmissionDoesNotResolveClosedMetadata(t *testing.T) {
	t.Parallel()
	initial := NewGlobalState().Apply(bulkOf(oracletest.AddTypeReqP("e", commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL), oracletest.TxReq("world", "e:one", "USD", 5), oracletest.AddAccountMetaReq("e:one", "owner", commonpb.NewStringValue("destination"))))
	require.True(t, initial.OK)
	result := initial.State.Apply(bulkOf(oracletest.TxReq("e:one", "world", "USD", 5), oracletest.TxReq("world", "e:one", "USD", 3), scriptReq("L", `vars { account $dest = meta(@e:one, "owner") }
send [USD 1] (source = @e:one destination = $dest)`, nil, false)))
	require.False(t, result.OK)
	require.Equal(t, domain.ErrReasonNumscriptExecutionError, result.Reason)
}

func TestOrdinaryTransientUsesFinalProposalChart(t *testing.T) {
	t.Parallel()
	result := NewGlobalState().Apply(bulkOf(
		oracletest.TxReq("world", "t:one", "USD", 5),
		oracletest.AddTypeReqP("t", commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT),
	))
	require.False(t, result.OK, "the final TRANSIENT chart must reject an ordinary newly funded nonzero cell")
	require.Equal(t, domain.ErrReasonTransientAccountNonZero, result.Reason)
}

func TestAttemptedEphemeralAdditionSelectsEarlierNormalWrites(t *testing.T) {
	t.Parallel()
	base := NewGlobalState().Apply(bulkOf(oracletest.AddTypeReq("n")))
	require.True(t, base.OK)
	skipped := &servicepb.Request{Type: &servicepb.Request_Apply{Apply: &servicepb.LedgerApplyRequest{
		Ledger: "L", SkippableReasons: []commonpb.ErrorReason{commonpb.ErrorReason_ERROR_REASON_ACCOUNT_TYPE_ALREADY_EXISTS},
		Action: &servicepb.LedgerAction{Data: &servicepb.LedgerAction_AddAccountType{AddAccountType: &servicepb.AddAccountTypeRequest{
			AccountType: &commonpb.AccountType{Name: "n", Pattern: "n:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL},
		}}},
	}}}
	result := base.State.Apply(bulkOf(oracletest.TxReq("world", "n:one", "USD", 1), oracletest.TxReq("world", "n:one", "USD", 1), skipped))
	require.True(t, result.OK, result.Reason)
	require.NotNil(t, result.Orders[2].Skipped)
	rows := result.State.Ledger("L").LogRows()
	require.Equal(t, "n:one:USD:,world:USD:", rows[1].NewKeptVolumes)
	require.Equal(t, "world:USD:", rows[2].NewKeptVolumes, "candidate annotations use first-touch transitions even when the proposed type addition skips")
}

func TestMixedBulkCombinesCandidateOrderAndOrdinaryProposalAnnotations(t *testing.T) {
	t.Parallel()
	result := NewGlobalState().Apply(bulkOf(
		oracletest.AddTypeReqP("e", commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL),
		oracletest.TxReq("world", "e:one", "USD", 5),
		oracletest.TxReq("e:one", "world", "USD", 5),
		oracletest.TxReq("world", "e:one", "USD", 3),
	))
	require.True(t, result.OK, result.Reason)
	rows := result.State.Ledger("L").LogRows()
	require.Equal(t, "e:one:USD:,world:USD:", rows[1].NewKeptVolumes)
	require.Equal(t, "e:one:USD:", rows[2].PurgedVolumes)
	require.Equal(t, "world:USD:", rows[2].NewKeptVolumes, "ordinary world remains proposal-new on every touching log")
	require.Equal(t, "e:one:USD:,world:USD:", rows[3].NewKeptVolumes)
}

func TestCandidateTransientToEphemeralCreatesPersistedCell(t *testing.T) {
	t.Parallel()
	result := NewGlobalState().Apply(bulkOf(
		oracletest.AddTypeReqP("e", commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT),
		oracletest.TxReq("world", "e:one", "USD", 5),
		oracletest.RemoveTypeReq("e"),
		oracletest.AddTypeReqP("e", commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL),
		oracletest.TxReq("e:one", "world", "USD", 2),
	))
	require.True(t, result.OK, result.Reason)
	ls := result.State.Ledger("L")
	volume := ls.vol(VolumeKey{Address: "e:one", Asset: "USD"})
	require.Equal(t, "5", volume.Input.Dec())
	require.Equal(t, "2", volume.Output.Dec())
	require.Equal(t, "e:one:USD:,world:USD:", ls.LogRows()[4].NewKeptVolumes, "the former transient overlay is a newly persisted cell")
}

func TestRemovedEphemeralBeforeFirstTouchUsesOrdinaryProposalAnnotations(t *testing.T) {
	t.Parallel()
	initial := NewGlobalState().Apply(bulkOf(oracletest.AddTypeReqP("e", commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL)))
	require.True(t, initial.OK)
	result := initial.State.Apply(bulkOf(
		oracletest.RemoveTypeReq("e"), oracletest.AddTypeReq("e"),
		oracletest.TxReq("world", "e:one", "USD", 1), oracletest.TxReq("world", "e:one", "USD", 1),
	))
	require.True(t, result.OK, result.Reason)
	rows := result.State.Ledger("L").LogRows()
	require.Equal(t, "e:one:USD:,world:USD:", rows[3].NewKeptVolumes)
	require.Equal(t, "e:one:USD:,world:USD:", rows[4].NewKeptVolumes, "the removed initial pattern cannot select a later first write")
}

func TestCandidateTransientDrainExpiresPriorNonzeroExemption(t *testing.T) {
	t.Parallel()
	funded := NewGlobalState().Apply(bulkOf(oracletest.TxReq("world", "e:one", "USD", 5)))
	require.True(t, funded.OK)
	transient := funded.State.Apply(bulkOf(oracletest.AddTypeReqP("e", commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT)))
	require.True(t, transient.OK)
	before := transient.State.Fingerprint()
	result := transient.State.Apply(bulkOf(
		oracletest.TxReq("e:one", "world", "USD", 5),
		oracletest.TxReq("world", "e:one", "USD", 2),
		oracletest.RemoveTypeReq("e"),
		oracletest.AddTypeReqP("e", commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL),
	))
	require.False(t, result.OK, "draining the old persisted row expires its TRANSIENT exemption")
	require.Equal(t, domain.ErrReasonTransientAccountNonZero, result.Reason)
	require.Equal(t, before, result.State.Fingerprint(), "the rejected batch retains the original funded lifetime")
}

// Zero-net postings still touch an account and finalize its lifetime, even
// when an earlier order already left a zero entry in the admission overlay.
func TestAdmissionClosesZeroNetPostingTouches(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"direct", "script", "revert"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			roundTrip := func() *servicepb.Request {
				return oracletest.TxReqMulti(false,
					commonpb.NewColoredPosting("world", "e:one", "USD", "", big.NewInt(1)),
					commonpb.NewColoredPosting("e:one", "world", "USD", "", big.NewInt(1)),
				)
			}
			initial := NewGlobalState().Apply(bulkOf(
				oracletest.AddTypeReq("e"),
				roundTrip(),
				oracletest.AddAccountMetaReq("e:one", "owner", commonpb.NewStringValue("destination")),
			))
			require.True(t, initial.OK, initial.Reason)
			touch := roundTrip()
			switch kind {
			case "script":
				touch = scriptReq("L", `send [USD 1] (source = @world destination = @e:one)
send [USD 1] (source = @e:one destination = @world)`, nil, false)
			case "revert":
				touch = oracletest.RevertReqL("L", 1, true)
			}
			bulk := bulkOf(
				roundTrip(),
				oracletest.RemoveTypeReq("e"),
				oracletest.AddTypeReqP("e", commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL),
				touch,
				scriptReq("L", `vars { account $dest = meta(@e:one, "owner") }
send [USD 1] (source = @world destination = $dest)`, nil, false),
			)
			var present bool
			var inspected int
			admission := initial.State.admitScripts(bulk, func(store *scriptStore) {
				var err error
				_, present, err = store.GetMetadata(t.Context(), "e:one", "", "owner")
				require.NoError(t, err)
				inspected++
			})
			require.Positive(t, inspected)
			require.False(t, present, "the final script must observe closure after the zero-net order")
			result := initial.State.ApplyAdmitted(bulk, admission)
			require.False(t, result.OK)
			require.Equal(t, domain.ErrReasonNumscriptExecutionError, result.Reason)
		})
	}
}
