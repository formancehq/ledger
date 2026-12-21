//go:build antithesis

package oracle

import (
	"math/big"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/tests/oracle/oracletest"
)

func hashState(g GlobalState) Digest {
	return g.Fingerprint()
}

func keyedBulk(key string, reqs ...*servicepb.Request) Bulk {
	return Bulk{Requests: reqs, IdempotencyKey: key}
}

// dec renders a uint256 volume value (Dec has a pointer receiver, so this
// takes an addressable copy for call sites on non-addressable map/return values).
func dec(v uint256.Int) string { return v.Dec() }

func bulkOf(reqs ...*servicepb.Request) Bulk { return Bulk{Requests: reqs} }

// Color splits one (account, asset) into strictly isolated buckets: the
// balance floor is per bucket, so funds under one color cannot pay a posting
// drawing from another.
func TestGlobalState_Apply_ColorSegregatesBalances(t *testing.T) {
	t.Parallel()

	funded := NewGlobalState().Apply(bulkOf(
		oracletest.TxReqColoredL("L", "world", "a:1", "USD", "GRANTS", 10),
	))
	require.True(t, funded.OK)

	ls := funded.State.Ledger("L")
	require.Equal(t, "10", dec(ls.vol(VolumeKey{"a:1", "USD", "GRANTS"}).Input))
	require.False(t, ls.volumes.Has(VolumeKey{"a:1", "USD", ""}),
		"the uncolored bucket is a different cell and was never touched")

	// The account holds 10 under GRANTS, but the uncolored bucket is empty.
	spent := funded.State.Apply(bulkOf(oracletest.TxReqL("L", "a:1", "b:1", "USD", 1)))
	require.False(t, spent.OK)
	require.Equal(t, domain.ErrReasonInsufficientFunds, spent.Reason)

	sameBucket := funded.State.Apply(bulkOf(
		oracletest.TxReqColoredL("L", "a:1", "b:1", "USD", "GRANTS", 10),
	))
	require.True(t, sameBucket.OK)
	moved := sameBucket.State.Ledger("L")
	require.Equal(t, "10", dec(moved.vol(VolumeKey{"b:1", "USD", "GRANTS"}).Input))
}

// A revert moves the funds back into the bucket they came from; sending them
// to the uncolored one would mint value in a bucket the original never touched.
func TestGlobalState_Apply_RevertPreservesColor(t *testing.T) {
	t.Parallel()

	committed := NewGlobalState().Apply(bulkOf(
		oracletest.TxReqColoredL("L", "world", "a:1", "USD", "GRANTS", 10),
	))
	require.True(t, committed.OK)

	reverted := committed.State.Apply(bulkOf(oracletest.RevertReqL("L", 1, true)))
	require.True(t, reverted.OK)

	ls := reverted.State.Ledger("L")
	cell := ls.vol(VolumeKey{"a:1", "USD", "GRANTS"})
	require.Equal(t, "10", dec(cell.Input))
	require.Equal(t, "10", dec(cell.Output))
	require.False(t, ls.volumes.Has(VolumeKey{"a:1", "USD", ""}))
}

func TestGlobalState_Apply_RevertChainedPostings(t *testing.T) {
	t.Parallel()
	created := NewGlobalState().Apply(bulkOf(oracletest.TxReqMulti(false,
		commonpb.NewPosting("world", "A", "USD", big.NewInt(10)),
		commonpb.NewPosting("A", "B", "USD", big.NewInt(10)),
	)))
	require.True(t, created.OK)
	reverted := created.State.Apply(bulkOf(oracletest.RevertReqL("L", 1, false)))
	require.True(t, reverted.OK)
	require.Equal(t, "B", reverted.Orders[0].Revert.postings[0].GetSource())
	require.Equal(t, "A", reverted.Orders[0].Revert.postings[1].GetSource())
	ledger := reverted.State.Ledger("L")
	require.Equal(t, dec(ledger.vol(VolumeKey{"A", "USD", ""}).Input), dec(ledger.vol(VolumeKey{"A", "USD", ""}).Output))
	require.Equal(t, "10", dec(ledger.vol(VolumeKey{"B", "USD", ""}).Output))

	spent := created.State.Apply(bulkOf(oracletest.TxReq("B", "C", "USD", 10)))
	require.True(t, spent.OK)
	rejected := spent.State.Apply(bulkOf(oracletest.RevertReqL("L", 1, false)))
	require.Equal(t, domain.ErrReasonInsufficientFunds, rejected.Reason)
}

// Two bulks differing only in the color of an otherwise identical posting are
// different states, so the fingerprint must separate them — otherwise the
// serialization search would accept one as an explanation for the other.
func TestGlobalState_Fingerprint_DistinguishesColor(t *testing.T) {
	t.Parallel()

	base := NewGlobalState()
	grants := base.Apply(bulkOf(oracletest.TxReqColoredL("L", "world", "a:1", "USD", "GRANTS", 10)))
	gold := base.Apply(bulkOf(oracletest.TxReqColoredL("L", "world", "a:1", "USD", "GOLD", 10)))

	require.True(t, grants.OK)
	require.True(t, gold.OK)
	require.NotEqual(t, hashState(grants.State), hashState(gold.State))
}

func TestGlobalState_Apply_ChartOps(t *testing.T) {
	t.Parallel()

	base := NewGlobalState()

	added := base.Apply(bulkOf(oracletest.AddTypeReq("T")))
	require.True(t, added.OK)
	require.True(t, added.State.Ledger("L").types.Has("T"))
	// Immutability: deriving `added` never touched base.
	require.False(t, base.Ledger("L").types.Has("T"))

	dup := added.State.Apply(bulkOf(oracletest.AddTypeReq("T")))
	require.False(t, dup.OK)
	require.Equal(t, domain.ErrReasonAccountTypeAlreadyExists, dup.Reason)

	removed := added.State.Apply(bulkOf(oracletest.RemoveTypeReq("T")))
	require.True(t, removed.OK)
	require.False(t, removed.State.Ledger("L").types.Has("T"))

	gone := removed.State.Apply(bulkOf(oracletest.RemoveTypeReq("T")))
	require.False(t, gone.OK)
	require.Equal(t, domain.ErrReasonAccountTypeNotFound, gone.Reason)
}

func TestGlobalState_Apply_AccountTypePatternConflict(t *testing.T) {
	t.Parallel()

	first := NewGlobalState().Apply(bulkOf(&servicepb.Request{
		Type: &servicepb.Request_CreateLedger{CreateLedger: &servicepb.CreateLedgerRequest{
			Name: "L",
			AccountTypes: map[string]*commonpb.AccountType{
				"t-21": {Pattern: "t-1:{id}"},
			},
		}},
	}))
	require.True(t, first.OK, first.Reason)

	add := oracletest.AddTypeReq("t-1")
	conflict := first.State.Apply(bulkOf(add))
	require.False(t, conflict.OK)
	require.Equal(t, domain.ErrReasonAccountTypeConflict, conflict.Reason)
	require.Equal(t, first.State.Fingerprint(), conflict.State.Fingerprint())

	replaced := conflict.State.Apply(bulkOf(oracletest.RemoveTypeReq("t-21"), add))
	require.True(t, replaced.OK, replaced.Reason)
	require.True(t, replaced.State.Ledger("L").types.Has("t-1"))
}

func TestGlobalState_Apply_IdempotencyReplay(t *testing.T) {
	t.Parallel()

	// First apply of a keyed bulk commits and assigns id 1.
	first := NewGlobalState().Apply(keyedBulk("k1", oracletest.TxReq("world", "a:1", "USD", 5)))
	require.True(t, first.OK)
	require.Equal(t, uint64(1), first.Orders[0].TxID)
	require.Equal(t, 1, first.State.Ledger("L").txs.Len())

	// Replay: same key, same body -> the recorded outcome, no new transaction.
	replay := first.State.Apply(keyedBulk("k1", oracletest.TxReq("world", "a:1", "USD", 5)))
	require.True(t, replay.OK)
	require.Equal(t, uint64(1), replay.Orders[0].TxID)
	require.Equal(t, 1, replay.State.Ledger("L").txs.Len(), "replay must not append a second transaction")
	replayed := replay.State.Ledger("L")
	require.Equal(t, "5", dec(replayed.vol(VolumeKey{"a:1", "USD", ""}).Input),
		"replay must not move volumes again")

	// A fresh key with the same body applies for real (id 2).
	fresh := first.State.Apply(keyedBulk("k2", oracletest.TxReq("world", "a:1", "USD", 5)))
	require.True(t, fresh.OK)
	require.Equal(t, uint64(2), fresh.Orders[0].TxID)
	require.Equal(t, 2, fresh.State.Ledger("L").txs.Len())
}

func TestGlobalState_Apply_IdempotencyConflict(t *testing.T) {
	t.Parallel()

	first := NewGlobalState().Apply(keyedBulk("k1", oracletest.TxReq("world", "a:1", "USD", 5)))
	require.True(t, first.OK)

	// Same key, different body -> conflict, no state change.
	conflict := first.State.Apply(keyedBulk("k1", oracletest.TxReq("world", "a:1", "USD", 6)))
	require.False(t, conflict.OK)
	require.Equal(t, domain.ErrReasonIdempotencyKeyConflict, conflict.Reason)
	require.Equal(t, 1, conflict.State.Ledger("L").txs.Len())
}

func TestGlobalState_Apply_IdempotencyFailureNotFrozen(t *testing.T) {
	t.Parallel()

	// A keyed bulk that the FSM rejects freezes nothing, so the key stays free:
	// a later bulk reusing it is neither a replay nor a conflict.
	failed := NewGlobalState().Apply(keyedBulk("k1", oracletest.RemoveTypeReq("missing")))
	require.False(t, failed.OK)

	reuse := failed.State.Apply(keyedBulk("k1", oracletest.TxReq("world", "a:1", "USD", 5)))
	require.True(t, reuse.OK, "a key whose first bulk failed must not be frozen")
	require.Equal(t, uint64(1), reuse.Orders[0].TxID)
}

func TestGlobalState_Fingerprint_DistinguishesFrozenKeyAssignments(t *testing.T) {
	t.Parallel()

	// Two keyed bulks with IDENTICAL postings reach the same business state under
	// either order (a's volume, both tx records), so the ledger fingerprints alone
	// can't tell the orders apart. Idempotency makes the key->id assignment observable
	// via replay, so the frozen map must push the two orders to distinct hashes —
	// else candidateBases collapses them and a replay can't resolve to the id the
	// server actually returned.
	ab := NewGlobalState().
		Apply(keyedBulk("ka", oracletest.TxReq("world", "a:1", "USD", 5))).State.
		Apply(keyedBulk("kb", oracletest.TxReq("world", "a:1", "USD", 5))).State

	ba := NewGlobalState().
		Apply(keyedBulk("kb", oracletest.TxReq("world", "a:1", "USD", 5))).State.
		Apply(keyedBulk("ka", oracletest.TxReq("world", "a:1", "USD", 5))).State

	require.NotEqual(t, hashState(ab), hashState(ba),
		"frozen key->id assignment must be part of the state fingerprint")
}

func TestGlobalState_Apply_AtomicRejection(t *testing.T) {
	t.Parallel()

	// Second request fails (remove of a non-existent type) -> the first
	// request's add must roll back.
	res := NewGlobalState().Apply(bulkOf(oracletest.AddTypeReq("A"), oracletest.RemoveTypeReq("missing")))
	require.False(t, res.OK)
	require.Equal(t, domain.ErrReasonAccountTypeNotFound, res.Reason)
	require.Zero(t, res.State.Ledger("L").types.Len())
}

func TestGlobalState_Apply_CrossLedgerAtomicRejection(t *testing.T) {
	t.Parallel()

	// A bulk spanning two ledgers: a fine transaction on A, then a doomed
	// remove on B. The whole bulk fails atomically, so A's transaction must
	// NOT commit — the case a per-ledger model could not represent.
	res := NewGlobalState().Apply(Bulk{Requests: []*servicepb.Request{
		oracletest.TxReqL("A", "world", "x:1", "USD", 5),
		oracletest.RemoveReqL("B", "missing"),
	}})
	require.False(t, res.OK)
	require.Equal(t, domain.ErrReasonAccountTypeNotFound, res.Reason)

	a := res.State.Ledger("A")
	require.False(t, a.volumes.Has(VolumeKey{"x:1", "USD", ""}))
	require.False(t, a.volumes.Has(VolumeKey{"world", "USD", ""}))
}

func TestGlobalState_Apply_CrossLedgerCommit(t *testing.T) {
	t.Parallel()

	// Both requests succeed on distinct ledgers; each ledger gets its own cell.
	res := NewGlobalState().Apply(Bulk{Requests: []*servicepb.Request{
		oracletest.TxReqL("A", "world", "x:1", "USD", 5),
		oracletest.TxReqL("B", "world", "y:1", "USD", 7),
	}})
	require.True(t, res.OK)

	a := res.State.Ledger("A")
	b := res.State.Ledger("B")
	require.Equal(t, "5", dec(a.vol(VolumeKey{"x:1", "USD", ""}).Input))
	require.Equal(t, "7", dec(b.vol(VolumeKey{"y:1", "USD", ""}).Input))
	require.False(t, a.volumes.Has(VolumeKey{"y:1", "USD", ""}))
}

func TestGlobalState_Apply_TxEnforcement(t *testing.T) {
	t.Parallel()

	// Empty chart: enforcement is off, any address is allowed.
	empty := NewGlobalState().Apply(bulkOf(oracletest.TxReq("world", "x:1", "USD", 5)))
	require.True(t, empty.OK)

	// With a type declared, STRICT enforcement rejects an unmatched address...
	withType := NewGlobalState().Apply(bulkOf(oracletest.AddTypeReq("t")))
	require.True(t, withType.OK)

	bad := withType.State.Apply(bulkOf(oracletest.TxReq("world", "x:1", "USD", 5)))
	require.False(t, bad.OK)
	require.Equal(t, domain.ErrReasonAccountNotMatchingType, bad.Reason)

	// ...but a matching address (and world) is fine.
	good := withType.State.Apply(bulkOf(oracletest.TxReq("world", "t:1", "USD", 5)))
	require.True(t, good.OK)
}

func TestGlobalState_Apply_Volumes(t *testing.T) {
	t.Parallel()

	res := NewGlobalState().Apply(bulkOf(oracletest.TxReq("world", "a:1", "USD", 5)))
	require.True(t, res.OK)

	// Per-tx PCV: world out=5, a:1 in=5.
	pcv := res.Orders[0].PCV
	require.Equal(t, "5", dec(pcv[VolumeKey{"world", "USD", ""}].Output))
	require.Equal(t, "0", dec(pcv[VolumeKey{"world", "USD", ""}].Input))
	require.Equal(t, "5", dec(pcv[VolumeKey{"a:1", "USD", ""}].Input))

	// Persisted into the resulting state (no type -> no purge).
	ls := res.State.Ledger("L")
	require.Equal(t, "5", dec(ls.vol(VolumeKey{"a:1", "USD", ""}).Input))
}

func TestGlobalState_Apply_TransientNonZero(t *testing.T) {
	t.Parallel()

	s := NewGlobalState().Apply(bulkOf(oracletest.AddTypeReqP("t", commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT))).State

	// A single inflow leaves t:1 non-zero at end of bulk -> rejected.
	bad := s.Apply(bulkOf(oracletest.TxReq("world", "t:1", "USD", 5)))
	require.False(t, bad.OK)
	require.Equal(t, domain.ErrReasonTransientAccountNonZero, bad.Reason)

	// Balanced within the bulk (in then out) -> commits, and t:1 is purged.
	good := s.Apply(bulkOf(oracletest.TxReq("world", "t:1", "USD", 5), oracletest.TxReq("t:1", "world", "USD", 5)))
	require.True(t, good.OK)
	require.False(t, good.State.Ledger("L").volumes.Has(VolumeKey{"t:1", "USD", ""}))
}

func TestGlobalState_Apply_TransientGrandfather(t *testing.T) {
	t.Parallel()

	// Empty chart: world->g:1 leaves g:1 with a persisted, non-zero balance
	// (g:1 matches no type, so it isn't purged).
	s := NewGlobalState().Apply(bulkOf(oracletest.TxReq("world", "g:1", "USD", 5))).State
	sl := s.Ledger("L")
	require.Equal(t, "5", dec(sl.vol(VolumeKey{"g:1", "USD", ""}).Input))

	// A bulk now declares g as TRANSIENT and touches g:1 again, leaving it
	// non-zero. The pre-existing balance grandfathers it, so the bulk commits
	// rather than failing TRANSIENT_ACCOUNT_NON_ZERO.
	res := s.Apply(bulkOf(
		oracletest.AddTypeReqP("g", commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT),
		oracletest.TxReq("world", "g:1", "USD", 3),
	))
	require.True(t, res.OK)
	rl := res.State.Ledger("L")
	require.Equal(t, "8", dec(rl.vol(VolumeKey{"g:1", "USD", ""}).Input))
}

func TestGlobalState_Apply_TransientBalancedPersistedRowNotGrandfathered(t *testing.T) {
	t.Parallel()

	// g:1 holds a persisted row at zero balance ({5, 5}) when g becomes TRANSIENT.
	s := NewGlobalState().Apply(bulkOf(oracletest.TxReq("world", "g:1", "USD", 5))).State
	s = s.Apply(bulkOf(oracletest.TxReq("g:1", "world", "USD", 5))).State
	s = s.Apply(bulkOf(oracletest.AddTypeReqP("g", commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT))).State
	require.True(t, s.Ledger("L").volumes.Has(VolumeKey{"g:1", "USD", ""}))

	// Only a non-zero pre-bulk balance is grandfathered, so leaving the
	// balanced row non-zero is rejected.
	bad := s.Apply(bulkOf(oracletest.TxReq("world", "g:1", "USD", 5)))
	require.False(t, bad.OK)
	require.Equal(t, domain.ErrReasonTransientAccountNonZero, bad.Reason)

	revert := s.Apply(bulkOf(oracletest.RevertReqL("L", 2, false)))
	require.False(t, revert.OK)
	require.Equal(t, domain.ErrReasonTransientAccountNonZero, revert.Reason)
}

// An account holds an asset while it has a persisted volume cell for it, as
// decided at END of bulk (end-of-bulk chart, final merged volumes) — not per
// order.
func TestGlobalState_Apply_AssetHolders(t *testing.T) {
	t.Parallel()

	// Transient at order time but un-churned within the same bulk: the
	// end-of-bulk chart classifies the cell NORMAL, kept at zero balance.
	churned := NewGlobalState().Apply(bulkOf(
		oracletest.AddTypeReqP("t", commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT),
		oracletest.TxReq("world", "t:1", "USD", 5),
		oracletest.TxReq("t:1", "world", "USD", 5),
		oracletest.RemoveTypeReq("t"),
	))
	require.True(t, churned.OK)
	require.True(t, churned.State.Ledger("L").HoldsAsset("t:1", "USD", 0))

	// Steady-state transient (zero pre-bulk value, transient at end of bulk):
	// never persisted.
	steady := NewGlobalState().Apply(bulkOf(
		oracletest.AddTypeReqP("t", commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT),
		oracletest.TxReq("world", "t:1", "USD", 5),
		oracletest.TxReq("t:1", "world", "USD", 5),
	))
	require.True(t, steady.OK)
	require.False(t, steady.State.Ledger("L").HoldsAsset("t:1", "USD", 0))

	eph := NewGlobalState().Apply(bulkOf(oracletest.AddTypeReqP("e", commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL))).State

	// Ephemeral drained across two orders of one bulk: the purge is decided on
	// the end-of-bulk balance, so the cell is never held even though the first
	// order left it non-zero.
	drained := eph.Apply(bulkOf(
		oracletest.TxReq("world", "e:1", "USD", 5),
		oracletest.TxReq("e:1", "world", "USD", 5),
	))
	require.True(t, drained.OK)
	require.False(t, drained.State.Ledger("L").HoldsAsset("e:1", "USD", 0))

	// Ephemeral left non-zero: held until a later bulk drains it.
	kept := eph.Apply(bulkOf(oracletest.TxReq("world", "e:1", "USD", 5)))
	require.True(t, kept.OK)
	require.True(t, kept.State.Ledger("L").HoldsAsset("e:1", "USD", 0))
	drainedLater := kept.State.Apply(bulkOf(oracletest.TxReq("e:1", "world", "USD", 5)))
	require.True(t, drainedLater.OK)
	require.False(t, drainedLater.State.Ledger("L").HoldsAsset("e:1", "USD", 0))

	// Holding is per (account, asset) cell: a held USD cell survives a later
	// bulk whose EUR wash on the same (now transient) account is never persisted.
	funded := NewGlobalState().Apply(bulkOf(oracletest.TxReq("world", "g:1", "USD", 5)))
	require.True(t, funded.OK)
	require.True(t, funded.State.Ledger("L").HoldsAsset("g:1", "USD", 0))

	washed := funded.State.Apply(bulkOf(
		oracletest.AddTypeReqP("g", commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT),
		oracletest.TxReq("world", "g:1", "EUR", 3),
		oracletest.TxReq("g:1", "world", "EUR", 3),
	))
	require.True(t, washed.OK)
	require.True(t, washed.State.Ledger("L").HoldsAsset("g:1", "USD", 0))
	require.False(t, washed.State.Ledger("L").HoldsAsset("g:1", "EUR", 0))
}

func TestGlobalState_Apply_EphemeralPurge(t *testing.T) {
	t.Parallel()

	s := NewGlobalState().Apply(bulkOf(oracletest.AddTypeReqP("e", commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL))).State

	// Non-zero EPHEMERAL persists; zero-balance EPHEMERAL is purged.
	nonZero := s.Apply(bulkOf(oracletest.TxReq("world", "e:1", "USD", 5)))
	require.True(t, nonZero.OK)
	nl := nonZero.State.Ledger("L")
	require.Equal(t, "5", dec(nl.vol(VolumeKey{"e:1", "USD", ""}).Input))

	zeroed := s.Apply(bulkOf(oracletest.TxReq("world", "e:1", "USD", 5), oracletest.TxReq("e:1", "world", "USD", 5)))
	require.True(t, zeroed.OK)
	require.False(t, zeroed.State.Ledger("L").volumes.Has(VolumeKey{"e:1", "USD", ""}))
}

// MetaValueString must render every MetadataValue wire kind with a distinct,
// type-tagged prefix, so the checker compares stored values exactly across all
// kinds (the server stores them verbatim).
func TestMetaValueString(t *testing.T) {
	t.Parallel()

	cases := map[string]*commonpb.MetadataValue{
		"s:hi":    commonpb.NewStringValue("hi"),
		"i:-42":   commonpb.NewIntValue(-42),
		"u:42":    commonpb.NewUintValue(42),
		"b:true":  commonpb.NewBoolValue(true),
		"n:orig":  commonpb.NewNullValue("orig"),
		"d:-1000": commonpb.NewDatetimeValue(-1000),
	}
	for want, v := range cases {
		require.Equal(t, want, MetaValueString(v))
	}
}

func TestApplyTransaction_BalanceFloor(t *testing.T) {
	t.Parallel()

	// Fund x:1 with 10 from world (world is overdraftable, so this always commits).
	funded := NewGlobalState().Apply(bulkOf(oracletest.TxReq("world", "x:1", "USD", 10)))
	require.True(t, funded.OK)

	// A non-forced debit within balance commits and moves the source's output.
	ok := funded.State.Apply(bulkOf(oracletest.TxReq("x:1", "y:1", "USD", 6)))
	require.True(t, ok.OK)
	okLedger := ok.State.Ledger("L")
	require.Equal(t, "6", dec(okLedger.vol(VolumeKey{"x:1", "USD", ""}).Output))

	// Exactly the balance is allowed (input >= output+amount, equality passes).
	require.True(t, funded.State.Apply(bulkOf(oracletest.TxReq("x:1", "y:1", "USD", 10))).OK)

	// One over the balance is rejected with INSUFFICIENT_FUNDS; nothing commits.
	over := funded.State.Apply(bulkOf(oracletest.TxReq("x:1", "y:1", "USD", 11)))
	require.False(t, over.OK)
	require.Equal(t, domain.ErrReasonInsufficientFunds, over.Reason)
	overLedger := over.State.Ledger("L")
	require.Equal(t, "0", dec(overLedger.vol(VolumeKey{"x:1", "USD", ""}).Output))

	// Force skips the floor: an over-balance forced debit commits.
	require.True(t, funded.State.Apply(bulkOf(oracletest.TxReqForce("x:1", "y:1", "USD", 1000, true))).OK)

	// world is never floored, regardless of the amount.
	require.True(t, NewGlobalState().Apply(bulkOf(oracletest.TxReq("world", "z:1", "USD", 1_000_000))).OK)
}

func TestApplyTransaction_BalanceFloor_RunningVolumes(t *testing.T) {
	t.Parallel()

	// Within one bulk a later transaction may spend what an earlier one funded:
	// the floor reads the running volumes, not the drained base.
	chain := NewGlobalState().Apply(bulkOf(
		oracletest.TxReq("world", "a:1", "USD", 10),
		oracletest.TxReq("a:1", "b:1", "USD", 10),
	))
	require.True(t, chain.OK)

	// The same debit without the funding leg is rejected.
	bare := NewGlobalState().Apply(bulkOf(oracletest.TxReq("a:1", "b:1", "USD", 10)))
	require.False(t, bare.OK)
	require.Equal(t, domain.ErrReasonInsufficientFunds, bare.Reason)
}

func TestApplyRevert_ForceSkipsFloor(t *testing.T) {
	t.Parallel()

	// tx1 funds x:1 with 10; x:1 then spends 6 (balance 4). Reverting tx1 debits
	// x:1 by 10 — more than it now holds — but reverts set force, so it commits.
	base := NewGlobalState().Apply(bulkOf(oracletest.TxReq("world", "x:1", "USD", 10)))
	require.True(t, base.OK)
	spent := base.State.Apply(bulkOf(oracletest.TxReq("x:1", "y:1", "USD", 6)))
	require.True(t, spent.OK)

	require.True(t, spent.State.Apply(bulkOf(oracletest.RevertReqL("L", 1, true))).OK)

	// Without force, the same revert would hit the floor.
	unforced := spent.State.Apply(bulkOf(oracletest.RevertReqL("L", 1, false)))
	require.False(t, unforced.OK)
	require.Equal(t, domain.ErrReasonInsufficientFunds, unforced.Reason)
}

func TestApplyTransaction_FloorBeforeChart(t *testing.T) {
	t.Parallel()

	// A ledger with one account type, so the chart is enforced. "acct:{id}"
	// matches acct:* but not x:1 / y:1.
	typed := NewGlobalState().Apply(bulkOf(oracletest.AddTypeReq("acct")))
	require.True(t, typed.OK)

	// A non-forced debit from an unfunded, chart-unmatched account: the server
	// checks the balance while producing postings, BEFORE validating account
	// types, so it reports INSUFFICIENT_FUNDS — not ACCOUNT_NOT_MATCHING_TYPE.
	underfunded := typed.State.Apply(bulkOf(oracletest.TxReq("x:1", "y:1", "USD", 5)))
	require.False(t, underfunded.OK)
	require.Equal(t, domain.ErrReasonInsufficientFunds, underfunded.Reason)

	// Funded from world (overdraftable, balance never fails) but the destination
	// is chart-unmatched: now the type check is the deciding rejection.
	unmatchedDest := typed.State.Apply(bulkOf(oracletest.TxReq("world", "y:1", "USD", 5)))
	require.False(t, unmatchedDest.OK)
	require.Equal(t, domain.ErrReasonAccountNotMatchingType, unmatchedDest.Reason)
}

func TestApplyTransaction_MultiPosting(t *testing.T) {
	t.Parallel()

	// Fund-then-spend in one transaction: world funds a:1, then a:1 pays b:1
	// within the same tx. The per-posting floor reads the running volumes, so the
	// second posting spends what the first funded; PCV covers every touched cell.
	ok := NewGlobalState().Apply(bulkOf(oracletest.TxReqMulti(false,
		commonpb.NewPosting("world", "a:1", "USD", big.NewInt(10)),
		commonpb.NewPosting("a:1", "b:1", "USD", big.NewInt(10)),
	)))
	require.True(t, ok.OK)
	ls := ok.State.Ledger("L")
	require.Equal(t, "10", dec(ls.vol(VolumeKey{"a:1", "USD", ""}).Input))
	require.Equal(t, "10", dec(ls.vol(VolumeKey{"a:1", "USD", ""}).Output))
	require.Equal(t, "10", dec(ls.vol(VolumeKey{"b:1", "USD", ""}).Input))

	// A later posting that exceeds a:1's running balance rejects the whole tx;
	// the atomic bulk commits nothing.
	over := NewGlobalState().Apply(bulkOf(oracletest.TxReqMulti(false,
		commonpb.NewPosting("world", "a:1", "USD", big.NewInt(10)),
		commonpb.NewPosting("a:1", "b:1", "USD", big.NewInt(15)),
	)))
	require.False(t, over.OK)
	require.Equal(t, domain.ErrReasonInsufficientFunds, over.Reason)
	require.False(t, over.State.Ledger("L").volumes.Has(VolumeKey{"a:1", "USD", ""}))
}

func TestApplyTransaction_Timestamp(t *testing.T) {
	t.Parallel()

	// A user-supplied timestamp is stored verbatim on the transaction record.
	req := oracletest.TxReq("world", "x:1", "USD", 5)
	req.GetApply().GetAction().GetCreateTransaction().Timestamp = &commonpb.Timestamp{Data: 12345}
	res := NewGlobalState().Apply(bulkOf(req))
	require.True(t, res.OK)
	require.Equal(t, uint64(12345), res.State.Ledger("L").Txs().Get(0).Timestamp().GetData())

	// It survives a later metadata write — the reconstruction preserves it. (A
	// lost timestamp would read back as nil, which reads skip, so only a unit
	// test catches it.)
	withMeta := res.State.Apply(bulkOf(oracletest.AddTxMetaReq(1, map[string]*commonpb.MetadataValue{"k": commonpb.NewStringValue("v")})))
	require.True(t, withMeta.OK)
	require.Equal(t, uint64(12345), withMeta.State.Ledger("L").Txs().Get(0).Timestamp().GetData())

	// A transaction with no user timestamp records nil (server stamps its own
	// unpredictable date), so the read-back check is skipped for it.
	noTs := NewGlobalState().Apply(bulkOf(oracletest.TxReq("world", "y:1", "USD", 5)))
	require.True(t, noTs.OK)
	require.Nil(t, noTs.State.Ledger("L").Txs().Get(0).Timestamp())
}

func TestApplyRevert_AtEffectiveDate(t *testing.T) {
	t.Parallel()

	// Original transaction with a user timestamp.
	create := oracletest.TxReq("world", "x:1", "USD", 10)
	create.GetApply().GetAction().GetCreateTransaction().Timestamp = &commonpb.Timestamp{Data: 777}
	base := NewGlobalState().Apply(bulkOf(create))
	require.True(t, base.OK)

	// at_effective_date: the revert transaction (id 2) inherits the original's
	// timestamp, so the model records it and reads verify it.
	atEff := oracletest.RevertReqL("L", 1, true)
	atEff.GetApply().GetAction().GetRevertTransaction().AtEffectiveDate = true
	r1 := base.State.Apply(bulkOf(atEff))
	require.True(t, r1.OK)
	require.Equal(t, uint64(777), r1.State.Ledger("L").Txs().Get(1).Timestamp().GetData())

	// Plain revert: the revert transaction is server-dated → nil in the model.
	r2 := base.State.Apply(bulkOf(oracletest.RevertReqL("L", 1, true)))
	require.True(t, r2.OK)
	require.Nil(t, r2.State.Ledger("L").Txs().Get(1).Timestamp())

	// at_effective_date on an original that had no user timestamp: the server
	// inherits its (unpredictable) command date, so the model still records nil.
	base2 := NewGlobalState().Apply(bulkOf(oracletest.TxReq("world", "z:1", "USD", 10)))
	require.True(t, base2.OK)
	atEff2 := oracletest.RevertReqL("L", 1, true)
	atEff2.GetApply().GetAction().GetRevertTransaction().AtEffectiveDate = true
	r3 := base2.State.Apply(bulkOf(atEff2))
	require.True(t, r3.OK)
	require.Nil(t, r3.State.Ledger("L").Txs().Get(1).Timestamp())
}

func TestApplyTransaction_EmptyRejected(t *testing.T) {
	t.Parallel()

	// No postings and no script: admission rejects it as empty (VALIDATION).
	res := NewGlobalState().Apply(bulkOf(oracletest.TxReqMulti(false)))
	require.False(t, res.OK)
	require.Equal(t, domain.ErrReasonValidation, res.Reason)
}

func TestApplyTransaction_DuplicateReference(t *testing.T) {
	t.Parallel()

	first := NewGlobalState().Apply(bulkOf(oracletest.TxReqRefL("L", "r1", "world", "a:1", "USD", 5)))
	require.True(t, first.OK)

	dup := first.State.Apply(bulkOf(oracletest.TxReqRefL("L", "r1", "world", "a:2", "USD", 7)))
	require.False(t, dup.OK)
	require.Equal(t, domain.ErrReasonTransactionReferenceConflict, dup.Reason)
}

// A duplicate reference is reported even when the same transaction would also
// fail the balance floor: the FSM checks reference uniqueness before produce().
func TestApplyTransaction_ReferenceConflictBeatsFloor(t *testing.T) {
	t.Parallel()

	seeded := NewGlobalState().Apply(bulkOf(oracletest.TxReqRefL("L", "r1", "world", "a:1", "USD", 5)))
	require.True(t, seeded.OK)

	// Reuses ref "r1" and overdraws a:1 (holds 5, non-forced) — the reference
	// conflict wins over INSUFFICIENT_FUNDS.
	res := seeded.State.Apply(bulkOf(oracletest.TxReqRefL("L", "r1", "a:1", "b:1", "USD", 100)))
	require.False(t, res.OK)
	require.Equal(t, domain.ErrReasonTransactionReferenceConflict, res.Reason)
}

func TestApplyTransaction_VolumeOverflow_SourceOutput(t *testing.T) {
	t.Parallel()

	// Two 2^255 sends from world to the same account: the second overflows world's
	// running Output (2^255 + 2^255 = 2^256).
	half := new(big.Int).Lsh(big.NewInt(1), 255)
	res := NewGlobalState().Apply(bulkOf(oracletest.TxReqMulti(false,
		commonpb.NewPosting("world", "d:1", "USD", half),
		commonpb.NewPosting("world", "d:1", "USD", half),
	)))
	require.False(t, res.OK)
	require.Equal(t, domain.ErrReasonVolumeOverflow, res.Reason)
}

func TestApplyTransaction_VolumeOverflow_DestInput(t *testing.T) {
	t.Parallel()

	// Two 2^255 credits into d:1 from distinct sources (forced, so the floor is
	// skipped and neither source Output overflows): d:1's Input overflows.
	half := new(big.Int).Lsh(big.NewInt(1), 255)
	res := NewGlobalState().Apply(bulkOf(oracletest.TxReqMulti(true,
		commonpb.NewPosting("world", "d:1", "USD", half),
		commonpb.NewPosting("a:1", "d:1", "USD", half),
	)))
	require.False(t, res.OK)
	require.Equal(t, domain.ErrReasonVolumeOverflow, res.Reason)
}

// A bulk mixing an empty create with an FSM-rejecting order reports VALIDATION:
// admission validates the whole batch's structure before the FSM, so the empty
// order rejects everything ahead of the floor/chart reason the sequential FSM
// pass would otherwise reach.
func TestApplyTransaction_EmptyBeatsFsmRejection(t *testing.T) {
	t.Parallel()

	res := NewGlobalState().Apply(Bulk{Requests: []*servicepb.Request{
		oracletest.TxReq("a:1", "b:1", "USD", 100), // unfunded non-world debit → INSUFFICIENT_FUNDS at the FSM
		oracletest.TxReqMulti(false),               // empty → VALIDATION at admission
	}})
	require.False(t, res.OK)
	require.Equal(t, domain.ErrReasonValidation, res.Reason)
}

func TestHasAccount_MetadataOnlyMembership(t *testing.T) {
	t.Parallel()

	// a:1 holds volumes; m:1 holds ONLY metadata (no volume cell). Both are in
	// the merged V+M universe; z:9 is in neither. The metadata-only account is
	// the regression case: a volumes-map miss must fall through to the
	// metadata scan.
	s := NewGlobalState().Apply(bulkOf(
		oracletest.TxReq("world", "a:1", "USD", 5),
		oracletest.AddAccountMetaReq("m:1", "k", commonpb.NewStringValue("v")),
	)).State

	ls := s.Ledger("L")
	require.True(t, ls.HasAccount("a:1"))
	require.True(t, ls.HasAccount("world"))
	require.True(t, ls.HasAccount("m:1"))
	require.False(t, ls.HasAccount("z:9"))
}

// The three volume annotations must land on exactly the logs whose
// order touched the cell, split into the same classes partitionVolumes and
// splitPurged produce.
func TestGlobalState_Apply_VolumeAnnotations(t *testing.T) {
	t.Parallel()

	base := NewGlobalState().Apply(bulkOf(
		oracletest.AddTypeReqP("e", commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL),
		oracletest.AddTypeReqP("t", commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT),
		oracletest.AddTypeReqP("n", commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL),
		oracletest.TxReq("world", "e:1", "USD", 7),
	))
	require.True(t, base.OK)

	got := base.State.Apply(bulkOf(
		oracletest.TxReq("e:1", "world", "USD", 7), // drains a funded ephemeral
		oracletest.TxReqMulti(false, // three first writes in one order
			commonpb.NewPosting("world", "n:3", "USD", big.NewInt(1)),
			commonpb.NewPosting("world", "n:1", "USD", big.NewInt(1)),
			commonpb.NewPosting("world", "n:2", "USD", big.NewInt(1)),
		),
		oracletest.TxReq("world", "e:2", "USD", 4), // creates...
		oracletest.TxReq("e:2", "world", "USD", 4), // ...and drains it in the same bulk
		oracletest.TxReq("world", "t:1", "USD", 2), // steady-state transient:
		oracletest.TxReq("t:1", "world", "USD", 2), // never persisted, never annotated
		oracletest.TxReqMulti(false,
			commonpb.NewPosting("world", "e:3", "USD", big.NewInt(2)),
			commonpb.NewPosting("e:3", "world", "USD", big.NewInt(2)),
		), // born and zeroed inside one order: pure ephemeral
	))
	require.True(t, got.OK)

	type ann struct{ purged, newKept, ephemeral string }

	have := map[uint64]ann{}
	for _, row := range got.State.Ledger("L").LogRows() {
		have[row.ID] = ann{row.PurgedVolumes, row.NewKeptVolumes, row.EphemeralVolumes}
	}

	require.Equal(t, map[uint64]ann{
		1:  {},                                      // added_account_type: no cells
		2:  {},                                      //
		3:  {},                                      //
		4:  {newKept: "e:1:USD:,world:USD:"},        // both cells born here, both survive
		5:  {purged: "e:1:USD:"},                    // drained a cell that held 7
		6:  {newKept: "n:1:USD:,n:2:USD:,n:3:USD:"}, // sorted, and world was already recorded
		7:  {newKept: "e:2:USD:"},                   // born in this order,
		8:  {purged: "e:2:USD:"},                    // drained by this later order
		9:  {},                                      // transient, absent before the bulk
		10: {},                                      //
		11: {ephemeral: "e:3:USD:"},
	}, have)
}

// A persisted {0, 0} row remains an existing cell in later bulks. Numeric zero
// is not an absence marker, so only the first write belongs to NewKeptVolumes.
func TestGlobalState_Apply_PersistedZeroVolumeIsNotNewAgain(t *testing.T) {
	t.Parallel()

	first := NewGlobalState().Apply(bulkOf(
		oracletest.TxReq("world", "a:zero", "USD", 0),
	))
	require.True(t, first.OK)

	second := first.State.Apply(bulkOf(
		oracletest.TxReq("world", "a:zero", "USD", 1),
	))
	require.True(t, second.OK)

	logs := second.State.Ledger("L").LogRows()
	require.Len(t, logs, 2)
	require.Equal(t, "a:zero:USD:,world:USD:", logs[0].NewKeptVolumes)
	require.Empty(t, logs[1].NewKeptVolumes)
}

// The volume annotations are part of a state's identity: the same transactions
// grouped into different bulks leave identical volumes and identical logs, yet
// the FSM annotates them differently. A fingerprint that collapsed the two
// would let the checker substitute one candidate base for the other.
func TestGlobalState_Fingerprint_DistinguishesVolumeAnnotations(t *testing.T) {
	t.Parallel()

	one := NewGlobalState().
		Apply(bulkOf(oracletest.TxReq("world", "a:1", "USD", 5))).State.
		Apply(bulkOf(oracletest.TxReq("world", "a:2", "USD", 5)))
	require.True(t, one.OK)

	together := NewGlobalState().Apply(bulkOf(
		oracletest.TxReq("world", "a:1", "USD", 5),
		oracletest.TxReq("world", "a:2", "USD", 5),
	))
	require.True(t, together.OK)

	// Everything else about the two ledgers agrees.
	require.Equal(t, one.State.Ledger("L").LogKinds(), together.State.Ledger("L").LogKinds())
	require.Equal(t, one.State.Ledger("L").volumes.Fingerprint(), together.State.Ledger("L").volumes.Fingerprint())

	// world is born inside the second bulk, so its second order is annotated
	// too; across two bulks it is already old by then.
	require.Equal(t, "a:2:USD:", one.State.Ledger("L").LogRows()[1].NewKeptVolumes)
	require.Equal(t, "a:2:USD:,world:USD:", together.State.Ledger("L").LogRows()[1].NewKeptVolumes)

	require.NotEqual(t, hashState(one.State), hashState(together.State))
}

// A second creation of a live index is rejected (EN-2009).
func TestGlobalState_Apply_CreateIndexRejectsDuplicates(t *testing.T) {
	t.Parallel()

	id := indexes.TxBuiltinID(commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_TIMESTAMP)

	first := NewGlobalState().Apply(bulkOf(oracletest.CreateIndexReq(id)))
	require.True(t, first.OK)

	dup := first.State.Apply(bulkOf(oracletest.CreateIndexReq(id)))
	require.False(t, dup.OK)
	require.Equal(t, domain.ErrReasonIndexAlreadyExists, dup.Reason)

	// Dropping frees the name again.
	dropped := first.State.Apply(bulkOf(oracletest.DropIndexReq(id)))
	require.True(t, dropped.OK)
	require.True(t, dropped.State.Apply(bulkOf(oracletest.CreateIndexReq(id))).OK)

	// The schema check still owns a first creation over an undeclared field.
	metaID := indexes.MetadataID(commonpb.TargetType_TARGET_TYPE_ACCOUNT, "undeclared")
	require.Equal(t, domain.ErrReasonMetadataFieldNotInSchema,
		NewGlobalState().Apply(bulkOf(oracletest.CreateIndexReq(metaID))).Reason)

	// A metadata index is duplicable exactly like a builtin one, and dropping
	// its declaration takes the index with it, so the name frees up again.
	declared := NewGlobalState().Apply(bulkOf(
		oracletest.SetFieldTypeReq(commonpb.TargetType_TARGET_TYPE_ACCOUNT, "undeclared", commonpb.MetadataType_METADATA_TYPE_STRING),
		oracletest.CreateIndexReq(metaID),
	))
	require.True(t, declared.OK)
	require.Equal(t, domain.ErrReasonIndexAlreadyExists,
		declared.State.Apply(bulkOf(oracletest.CreateIndexReq(metaID))).Reason)

	removed := declared.State.Apply(bulkOf(
		oracletest.RemoveFieldTypeReq(commonpb.TargetType_TARGET_TYPE_ACCOUNT, "undeclared"),
	))
	require.True(t, removed.OK)
	require.Equal(t, domain.ErrReasonMetadataFieldNotInSchema,
		removed.State.Apply(bulkOf(oracletest.CreateIndexReq(metaID))).Reason,
		"the index died with its declaration, so this is a fresh creation again")
}

// TestApplyRevert_TargetCreatedInSameBatch pins the prediction for a batch that
// reverts a transaction it also creates. Admission resolves a revert's original
// postings from the local store only, and the bulk overlay does not carry
// transactions the batch itself creates, so it cannot declare the volume
// coverage apply needs. The server rejects the whole batch permanently: the
// rejection un-creates the target, so an identical retry reproduces the same
// observation and a retryable answer would never converge.
func TestApplyRevert_TargetCreatedInSameBatch(t *testing.T) {
	t.Parallel()

	sameBatch := NewGlobalState().Apply(bulkOf(
		oracletest.TxReq("world", "x:1", "USD", 10),
		oracletest.RevertReqL("L", 1, true),
	))

	require.False(t, sameBatch.OK)
	require.Equal(t, domain.ErrReasonRevertTargetCreatedInBatch, sameBatch.Reason)

	// The same revert in a later batch is ordinary and still commits.
	created := NewGlobalState().Apply(bulkOf(oracletest.TxReq("world", "x:1", "USD", 10)))
	require.True(t, created.OK)
	require.True(t, created.State.Apply(bulkOf(oracletest.RevertReqL("L", 1, true))).OK)
}

// pqReq builds a CreatePreparedQuery request on ledger "L".
func pqReq(name string, target commonpb.QueryTarget, filter *commonpb.QueryFilter) *servicepb.Request {
	return &servicepb.Request{
		Type: &servicepb.Request_CreatePreparedQuery{
			CreatePreparedQuery: &servicepb.CreatePreparedQueryRequest{
				Ledger: "L",
				Query:  &commonpb.PreparedQuery{Name: name, Target: target, Filter: filter},
			},
		},
	}
}

// pqUpdateReq builds an UpdatePreparedQuery request on ledger "L".
func pqUpdateReq(name string, filter *commonpb.QueryFilter) *servicepb.Request {
	return &servicepb.Request{
		Type: &servicepb.Request_UpdatePreparedQuery{
			UpdatePreparedQuery: &servicepb.UpdatePreparedQueryRequest{
				Ledger: "L",
				Name:   name,
				Target: commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS.Enum(),
				Filter: filter,
			},
		},
	}
}

// pqDeleteReq builds a DeletePreparedQuery request on ledger "L".
func pqDeleteReq(name string) *servicepb.Request {
	return &servicepb.Request{
		Type: &servicepb.Request_DeletePreparedQuery{
			DeletePreparedQuery: &servicepb.DeletePreparedQueryRequest{Ledger: "L", Name: name},
		},
	}
}

// pqFilter builds an address-prefix filter, valid on every executable target
// this test needs it for.
func pqFilter(prefix string) *commonpb.QueryFilter {
	return &commonpb.QueryFilter{
		Filter: &commonpb.QueryFilter_Address{
			Address: &commonpb.AddressMatch{
				Match: &commonpb.AddressMatch_HardcodedPrefix{HardcodedPrefix: prefix},
			},
		},
	}
}

func TestGlobalState_Apply_PreparedQueryLifecycle(t *testing.T) {
	t.Parallel()

	base := NewGlobalState()

	created := base.Apply(bulkOf(pqReq("q", commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, pqFilter("a:"))))
	require.True(t, created.OK)

	stored, ok := created.State.Ledger("L").PreparedQuery("q")
	require.True(t, ok)
	require.Equal(t, commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, stored.GetTarget())
	require.Equal(t, "a:", stored.GetFilter().GetAddress().GetHardcodedPrefix())
	// Immutability: deriving `created` never touched base.
	require.False(t, base.Ledger("L").PreparedQueries().Has("q"))

	dup := created.State.Apply(bulkOf(pqReq("q", commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS, pqFilter("b:"))))
	require.False(t, dup.OK)
	require.Equal(t, domain.ErrReasonPreparedQueryAlreadyExists, dup.Reason)

	updated := created.State.Apply(bulkOf(pqUpdateReq("q", pqFilter("b:"))))
	require.True(t, updated.OK)

	after, ok := updated.State.Ledger("L").PreparedQuery("q")
	require.True(t, ok)
	require.Equal(t, "b:", after.GetFilter().GetAddress().GetHardcodedPrefix())
	// The target is fixed at creation: an update carries no target field, and
	// the FSM validates the new filter against the stored one.
	require.Equal(t, commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, after.GetTarget())

	missingUpdate := base.Apply(bulkOf(pqUpdateReq("nope", pqFilter("c:"))))
	require.False(t, missingUpdate.OK)
	require.Equal(t, domain.ErrReasonPreparedQueryNotFound, missingUpdate.Reason)

	deleted := updated.State.Apply(bulkOf(pqDeleteReq("q")))
	require.True(t, deleted.OK)
	require.False(t, deleted.State.Ledger("L").PreparedQueries().Has("q"))

	// Unlike DropIndex, deleting an absent query is not a no-op.
	gone := deleted.State.Apply(bulkOf(pqDeleteReq("q")))
	require.False(t, gone.OK)
	require.Equal(t, domain.ErrReasonPreparedQueryNotFound, gone.Reason)
}

// TestGlobalState_Apply_PreparedQueryAppendsNoLog pins the load-bearing
// consequence of prepared-query orders returning a TOP-LEVEL LogPayload arm:
// they consume no ledger-local log id. If logKindFor ever named a kind for
// them, every subsequent log's id would shift past the server's and the log
// query validation would report findings against a correct server.
func TestGlobalState_Apply_PreparedQueryAppendsNoLog(t *testing.T) {
	t.Parallel()

	seeded := NewGlobalState().Apply(bulkOf(oracletest.TxReq("world", "a:1", "USD", 5)))
	require.True(t, seeded.OK)
	require.Equal(t, []uint64{1}, seeded.State.Ledger("L").LogIDs())

	after := seeded.State.
		Apply(bulkOf(pqReq("q", commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, pqFilter("a:")))).State.
		Apply(bulkOf(pqUpdateReq("q", pqFilter("b:")))).State.
		Apply(bulkOf(pqDeleteReq("q"))).State

	require.Equal(t, []uint64{1}, after.Ledger("L").LogIDs())

	// The next real order still takes id 2 — no phantom id was consumed.
	next := after.Apply(bulkOf(oracletest.TxReq("world", "a:2", "USD", 5)))
	require.True(t, next.OK)
	require.Equal(t, []uint64{1, 2}, next.State.Ledger("L").LogIDs())
}

// TestLedgerState_Fingerprint_DistinguishesPreparedQueryFilters pins the
// registry as part of the state's identity: two bases differing only in a
// stored filter predict different execution windows, so candidate-base dedup
// must not collapse them.
func TestLedgerState_Fingerprint_DistinguishesPreparedQueryFilters(t *testing.T) {
	t.Parallel()

	created := NewGlobalState().Apply(bulkOf(pqReq("q", commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, pqFilter("a:")))).State
	rewritten := created.Apply(bulkOf(pqUpdateReq("q", pqFilter("b:")))).State

	require.NotEqual(t, hashState(created), hashState(rewritten))
}

// TestGlobalState_Apply_PreparedQueryValidation pins the model's validation
// gates to the FSM's: each case is a payload processCreatePreparedQuery /
// processUpdatePreparedQuery rejects before it reaches the registry.
func TestGlobalState_Apply_PreparedQueryValidation(t *testing.T) {
	t.Parallel()

	// An accounts-only condition is invalid on a LOGS target.
	logsWithAddress := pqReq("bad-target-cond", commonpb.QueryTarget_QUERY_TARGET_LOGS, pqFilter("a:"))

	seeded := NewGlobalState().Apply(bulkOf(pqReq("q", commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, pqFilter("a:"))))
	require.True(t, seeded.OK)

	for _, tc := range []struct {
		name   string
		base   GlobalState
		req    *servicepb.Request
		reason string
	}{
		{"empty name", NewGlobalState(), pqReq("", commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, pqFilter("a:")), domain.ErrReasonValidation},
		{"non-printable name", NewGlobalState(), pqReq("a\x01b", commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, pqFilter("a:")), domain.ErrReasonValidation},
		{"non-executable target", NewGlobalState(), pqReq("audit", commonpb.QueryTarget_QUERY_TARGET_AUDIT, nil), domain.ErrReasonValidation},
		// A target-invalid condition surfaces the filter compiler's own reason,
		// not the generic validation one — the model reports whatever
		// ValidateFilterForTarget reports, so the two cannot drift.
		{"condition invalid for target", NewGlobalState(), logsWithAddress, domain.ErrReasonFilterCompilation},
		{"delete with empty name", seeded.State, pqDeleteReq(""), domain.ErrReasonValidation},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			res := tc.base.Apply(bulkOf(tc.req))
			require.False(t, res.OK)
			require.Equal(t, tc.reason, res.Reason)
		})
	}
}

// TestGlobalState_Apply_PreparedQueryNilFilter pins the match-all contract on
// both create and update.
func TestGlobalState_Apply_PreparedQueryNilFilter(t *testing.T) {
	t.Parallel()

	created := NewGlobalState().Apply(bulkOf(pqReq("universe", commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, nil)))
	require.True(t, created.OK)

	stored, ok := created.State.Ledger("L").PreparedQuery("universe")
	require.True(t, ok)
	require.Nil(t, stored.GetFilter())

	filtered := created.State.Apply(bulkOf(pqUpdateReq("universe", pqFilter("a:"))))
	require.True(t, filtered.OK)

	cleared := filtered.State.Apply(bulkOf(pqUpdateReq("universe", nil)))
	require.True(t, cleared.OK)

	stored, ok = cleared.State.Ledger("L").PreparedQuery("universe")
	require.True(t, ok)
	require.Nil(t, stored.GetFilter())
	require.NotNil(t, cleared.Orders[0].PreparedQueryLog.GetUpdatedPreparedQuery().GetPreviousFilter())
	require.Nil(t, cleared.Orders[0].PreparedQueryLog.GetUpdatedPreparedQuery().GetNewFilter())
}

// TestGlobalState_Apply_PreparedQueryNoAliasing pins that committed state never
// aliases the submitted request: mutating the proto after apply must not reach
// the registry.
func TestGlobalState_Apply_PreparedQueryNoAliasing(t *testing.T) {
	t.Parallel()

	req := pqReq("q", commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, pqFilter("a:"))

	created := NewGlobalState().Apply(bulkOf(req))
	require.True(t, created.OK)

	submitted := req.GetType().(*servicepb.Request_CreatePreparedQuery).CreatePreparedQuery.GetQuery()
	submitted.GetFilter().GetAddress().Match = &commonpb.AddressMatch_HardcodedPrefix{HardcodedPrefix: "mutated:"}

	stored, ok := created.State.Ledger("L").PreparedQuery("q")
	require.True(t, ok)
	require.Equal(t, "a:", stored.GetFilter().GetAddress().GetHardcodedPrefix())
}

func TestGlobalState_MalformedPreparedQueryRefusedAtAdmission(t *testing.T) {
	t.Parallel()

	seeded := NewGlobalState().Apply(keyedBulk("k", oracletest.TxReq("world", "a:1", "USD", 1)))
	require.True(t, seeded.OK, seeded.Reason)

	// Admission refuses the malformed filter before the FSM's idempotency
	// lookup, so the reused key never gets to report a conflict.
	malformed := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Address{Address: &commonpb.AddressMatch{}}}
	got := seeded.State.Apply(keyedBulk("k", pqReq("q", commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, malformed)))
	require.False(t, got.OK)
	require.Equal(t, domain.ErrReasonFilterCompilation, got.Reason)
}

// TestPreparedQueryAdmissionReasonMirrorsAdmissionShapeGate pins that the
// oracle predicts the admission-only filter shape refusals on create and
// update (an empty param name, a nil logId range), while the payload check it
// shares with the FSM mirror keeps accepting them.
func TestPreparedQueryAdmissionReasonMirrorsAdmissionShapeGate(t *testing.T) {
	t.Parallel()

	emptyParam := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Reference{Reference: &commonpb.ReferenceCondition{
		Cond: &commonpb.StringCondition{Value: &commonpb.StringCondition_Param{Param: ""}},
	}}}
	nilLogID := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_LogId{LogId: &commonpb.LogIdCondition{}}}

	cases := map[string]struct {
		filter *commonpb.QueryFilter
		target commonpb.QueryTarget
	}{
		"empty param": {emptyParam, commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS},
		"nil logId":   {nilLogID, commonpb.QueryTarget_QUERY_TARGET_LOGS},
	}

	for name, tc := range cases {
		want := domain.ValidateFilterAdmissionShape(tc.filter)
		require.NotNil(t, want, name)

		require.Equal(t, want.Reason(), preparedQueryAdmissionRejection(pqReq("q", tc.target, tc.filter)).Reason(), "create %s", name)
		require.Equal(t, want.Reason(), preparedQueryAdmissionRejection(pqUpdateReq("q", tc.filter)).Reason(), "update %s", name)
		require.Nil(t, preparedQueryPayloadRejection(&commonpb.PreparedQuery{Name: "q", Target: tc.target, Filter: tc.filter}),
			"the FSM mirror must not refuse %s", name)
	}
}

// Historical mappings survive a cell purge; only steady TRANSIENT cells lack
// mappings. Current asset membership deliberately keeps its separate exclusions.
func TestGlobalState_Apply_HistoricalAddressExclusions(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		persistence commonpb.AccountTypePersistence
		preexisting bool
		wantIndexed bool
		metadata    bool
	}{
		{"ephemeral-wash-absent", commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL, false, true, false},
		{"ephemeral-drain-absent", commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL, true, true, false},
		{"ephemeral-wash", commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL, false, true, true},
		{"ephemeral-drain", commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL, true, true, true},
		{"steady-transient-wash", commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT, false, false, true},
		{"grandfathered-transient-drain", commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT, true, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			gs := NewGlobalState()
			if tc.preexisting {
				res := gs.Apply(bulkOf(oracletest.TxReq("world", "a:1", "USD", 5)))
				require.True(t, res.OK)
				gs = res.State
			}
			setupReqs := []*servicepb.Request{oracletest.AddTypeReqP("a", tc.persistence)}
			if tc.metadata {
				setupReqs = append(setupReqs, oracletest.AddAccountMetaReq("a:1", "resident", &commonpb.MetadataValue{Type: &commonpb.MetadataValue_BoolValue{BoolValue: true}}))
			}
			setup := gs.Apply(bulkOf(setupReqs...))
			require.True(t, setup.OK)
			firstNew := setup.State.Ledger("L").Txs().Len()
			reqs := []*servicepb.Request{}
			if !tc.preexisting {
				reqs = append(reqs, oracletest.TxReq("world", "a:1", "USD", 5))
			}
			reqs = append(reqs, oracletest.TxReq("a:1", "world", "USD", 5))
			res := setup.State.Apply(bulkOf(reqs...))
			require.True(t, res.OK)
			ls := res.State.Ledger("L")
			retainedMetadata := tc.metadata && tc.persistence == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT
			require.Equal(t, retainedMetadata, ls.HasAccount("a:1"), "only transient metadata survives the final drain")
			require.False(t, ls.volumes.Has(VolumeKey{Address: "a:1", Asset: "USD"}))
			require.Equal(t, retainedMetadata, len(ls.AccountMetadata("a:1")) != 0)
			for i := firstNew; i < ls.Txs().Len(); i++ {
				bits := ls.Txs().Get(i).IndexedAddrs()["a:1"]
				want := uint8(0)
				if tc.wantIndexed {
					want = AddrIndexedSource
					if !tc.preexisting && i == firstNew {
						want = AddrIndexedDestination
					}
				}
				require.Equal(t, want, bits, "transaction %d", i+1)
			}
			require.False(t, ls.HoldsAsset("a:1", "USD", 0), "a cell purged under the final chart is no longer held")
		})
	}
}

func TestGlobalState_MixedEphemeralAnnotationsSortAccountPrefixesAsTuples(t *testing.T) {
	t.Parallel()
	ephemeralType := oracletest.AddTypeReqP("ephemeral", commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL)
	ephemeralType.GetAddAccountType().AccountType.Pattern = "e:1"
	normalType := oracletest.AddTypeReqP("normal", commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL)
	normalType.GetAddAccountType().AccountType.Pattern = "e:{id}"
	initial := NewGlobalState().Apply(bulkOf(ephemeralType, normalType))
	require.True(t, initial.OK, initial.Reason)
	result := initial.State.Apply(bulkOf(oracletest.TxReqMulti(false,
		commonpb.NewPosting("world", "e:1", "USD", big.NewInt(1)),
		commonpb.NewPosting("world", "e:10", "USD", big.NewInt(1)),
	)))
	require.True(t, result.OK, result.Reason)
	rows := result.State.Ledger("L").LogRows()
	require.Equal(t, "e:1:USD:,e:10:USD:,world:USD:", rows[len(rows)-1].NewKeptVolumes)
}
