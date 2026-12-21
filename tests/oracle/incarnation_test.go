//go:build antithesis

package oracle

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/tests/oracle/oracletest"
)

const (
	normal    = commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL
	ephemeral = commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL
	transient = commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT
)

func deleteAccountMetaReq(addr, key string) *servicepb.Request {
	return &servicepb.Request{
		Type: &servicepb.Request_Apply{
			Apply: &servicepb.LedgerApplyRequest{
				Ledger: "L",
				Action: &servicepb.LedgerAction{
					Data: &servicepb.LedgerAction_DeleteMetadata{
						DeleteMetadata: &commonpb.DeleteMetadataCommand{
							Target: &commonpb.Target{Target: &commonpb.Target_Account{Account: &commonpb.TargetAccount{Addr: addr}}},
							Key:    key,
						},
					},
				},
			},
		},
	}
}

func mustApply(t *testing.T, g GlobalState, reqs ...*servicepb.Request) GlobalState {
	t.Helper()

	res := g.Apply(bulkOf(reqs...))
	require.True(t, res.OK, res.Reason)

	return res.State
}

func open(epoch, writes uint64, p commonpb.AccountTypePersistence) Incarnation {
	return Incarnation{Epoch: epoch, Writes: writes, Open: true, Persistence: p}
}

func TestIncarnation_NormalCountsWritingBulks(t *testing.T) {
	t.Parallel()

	g := mustApply(t, NewGlobalState(), oracletest.TxReq("world", "a:1", "USD", 5), oracletest.TxReq("world", "a:1", "USD", 5))
	require.Equal(t, open(1, 1, normal), g.Ledger("L").Incarnation("a:1"), "two writes in one bulk share a date")

	g = mustApply(t, g, oracletest.AddAccountMetaReq("a:1", "k", commonpb.NewStringValue("v")))
	g = mustApply(t, g, oracletest.AddAccountMetaReq("a:1", "k", commonpb.NewStringValue("v")))
	require.Equal(t, open(1, 3, normal), g.Ledger("L").Incarnation("a:1"), "an identical metadata value is still a write")

	g = mustApply(t, g, deleteAccountMetaReq("a:1", "k"))
	require.Equal(t, open(1, 4, normal), g.Ledger("L").Incarnation("a:1"))

	require.Equal(t, Incarnation{}, g.Ledger("L").Incarnation("a:2"))
}

func TestIncarnation_SkippedAndRejectedOrdersDoNotWrite(t *testing.T) {
	t.Parallel()

	g := mustApply(t, NewGlobalState(), oracletest.TxReq("world", "a:1", "USD", 5))

	res := g.Apply(bulkOf(oracletest.AddAccountMetaReq("a:1", "k", commonpb.NewStringValue("v")), oracletest.TxReq("a:1", "world", "USD", 50)))
	require.False(t, res.OK)
	require.Equal(t, open(1, 1, normal), res.State.Ledger("L").Incarnation("a:1"))
}

func TestIncarnation_EphemeralClosesAndReopens(t *testing.T) {
	t.Parallel()

	g := mustApply(t, NewGlobalState(), oracletest.AddTypeReqP("e", ephemeral))
	g = mustApply(t, g, oracletest.TxReq("world", "e:1", "USD", 5))
	g = mustApply(t, g, oracletest.AddAccountMetaReq("e:1", "k", commonpb.NewStringValue("v")))
	require.Equal(t, open(1, 2, ephemeral), g.Ledger("L").Incarnation("e:1"), "a live balance keeps it open")

	g = mustApply(t, g, oracletest.TxReq("e:1", "world", "USD", 5))
	closed := g.Ledger("L").Incarnation("e:1")
	require.False(t, closed.Open, "the last balance was drained")
	require.Equal(t, uint64(1), closed.Epoch)

	g = mustApply(t, g, oracletest.TxReq("world", "e:1", "USD", 5))
	require.Equal(t, open(closed.Epoch+1, 1, ephemeral), g.Ledger("L").Incarnation("e:1"), "funding reopens it")
}

// A metadata-only write to an EPHEMERAL account at zero balance opens and
// closes a lifetime in the same bulk, so its dates are never served.
func TestIncarnation_EphemeralMetadataAtZeroNeverStaysOpen(t *testing.T) {
	t.Parallel()

	g := mustApply(t, NewGlobalState(), oracletest.AddTypeReqP("e", ephemeral))
	g = mustApply(t, g, oracletest.AddAccountMetaReq("e:1", "k", commonpb.NewStringValue("v")))
	first := g.Ledger("L").Incarnation("e:1")
	require.False(t, first.Open)

	g = mustApply(t, g, oracletest.AddAccountMetaReq("e:1", "k", commonpb.NewStringValue("w")))
	second := g.Ledger("L").Incarnation("e:1")
	require.False(t, second.Open)
	require.Greater(t, second.Epoch, first.Epoch)
}

func TestIncarnation_EphemeralFundedAndDrainedInOneBulkNeverOpens(t *testing.T) {
	t.Parallel()

	g := mustApply(t, NewGlobalState(), oracletest.AddTypeReqP("e", ephemeral))
	g = mustApply(t, g, oracletest.TxReq("world", "e:1", "USD", 5), oracletest.TxReq("e:1", "world", "USD", 5))

	inc := g.Ledger("L").Incarnation("e:1")
	require.False(t, inc.Open)

	g = mustApply(t, g, oracletest.TxReq("world", "e:1", "USD", 5))
	require.True(t, g.Ledger("L").Incarnation("e:1").Open)
	require.Greater(t, g.Ledger("L").Incarnation("e:1").Epoch, inc.Epoch)
}

func TestIncarnation_TransientNeverOpens(t *testing.T) {
	t.Parallel()

	g := mustApply(t, NewGlobalState(), oracletest.AddTypeReqP("t", transient))
	g = mustApply(t, g, oracletest.TxReq("world", "t:1", "USD", 5), oracletest.TxReq("t:1", "world", "USD", 5))
	require.Equal(t, Incarnation{}, g.Ledger("L").Incarnation("t:1"))
}

func TestIncarnation_TypeChangesFollowEndOfBulkChart(t *testing.T) {
	t.Parallel()

	// Opened NORMAL, retyped EPHEMERAL: the next drain closes it.
	g := mustApply(t, NewGlobalState(), oracletest.TxReq("world", "x:1", "USD", 5))
	require.Equal(t, open(1, 1, normal), g.Ledger("L").Incarnation("x:1"))
	g = mustApply(t, g, oracletest.AddTypeReqP("x", ephemeral))
	require.Equal(t, open(1, 1, normal), g.Ledger("L").Incarnation("x:1"), "a chart change is not a write")
	g = mustApply(t, g, oracletest.TxReq("x:1", "world", "USD", 5))
	require.False(t, g.Ledger("L").Incarnation("x:1").Open)

	// A type added later in the same bulk governs the bulk's writes.
	g = mustApply(t, NewGlobalState(), oracletest.TxReq("world", "y:1", "USD", 5), oracletest.TxReq("y:1", "world", "USD", 5), oracletest.AddTypeReqP("y", ephemeral))
	require.False(t, g.Ledger("L").Incarnation("y:1").Open)
}

func TestIncarnation_GrandfatheredTransientKeepsItsLifetime(t *testing.T) {
	t.Parallel()

	g := mustApply(t, NewGlobalState(), oracletest.TxReq("world", "t:1", "USD", 10))
	g = mustApply(t, g, oracletest.AddTypeReqP("t", transient))
	g = mustApply(t, g, oracletest.TxReq("t:1", "world", "USD", 10))

	require.Equal(t, open(1, 2, transient), g.Ledger("L").Incarnation("t:1"), "TRANSIENT never closes a lifetime")
}

func TestIncarnation_FingerprintDistinguishesWrites(t *testing.T) {
	t.Parallel()

	g := mustApply(t, NewGlobalState(), oracletest.AddAccountMetaReq("a:1", "k", commonpb.NewStringValue("v")))
	again := mustApply(t, g, oracletest.AddAccountMetaReq("a:1", "k", commonpb.NewStringValue("v")))

	require.NotEqual(t, g.Ledger("L").Fingerprint(), again.Ledger("L").Fingerprint())
}

// Closed ephemeral accounts ride on the order that closed them.
func TestIncarnation_PurgedAccountsOnClosingOrder(t *testing.T) {
	t.Parallel()

	g := mustApply(t, NewGlobalState(), oracletest.AddTypeReqP("e", ephemeral), oracletest.AddTypeReqP("a", normal))
	g = mustApply(t, g, oracletest.TxReq("world", "e:2", "USD", 5), oracletest.TxReq("world", "e:1", "USD", 5))
	require.Empty(t, purgedAccounts(g), "live balances close nothing")

	g = mustApply(t, g,
		oracletest.TxReq("e:2", "world", "USD", 5),
		oracletest.TxReq("e:1", "world", "USD", 5),
		oracletest.AddAccountMetaReq("a:1", "k", commonpb.NewStringValue("v")),
	)
	rows := g.Ledger("L").LogRows()
	last := rows[len(rows)-1]
	require.Empty(t, last.PurgedAccounts)
	require.Equal(t, "e:2", rows[len(rows)-3].PurgedAccounts)
	require.Equal(t, "e:1", rows[len(rows)-2].PurgedAccounts)
	require.Equal(t, []string{"e:2", "e:1"}, purgedAccounts(g))

	g = mustApply(t, g, oracletest.AddAccountMetaReq("e:3", "k", commonpb.NewStringValue("v")))
	require.Equal(t, []string{"e:2", "e:1", "e:3"}, purgedAccounts(g), "a metadata-only birth closes too")

	g = mustApply(t, g, oracletest.AddAccountMetaReq("a:1", "k", commonpb.NewStringValue("w")))
	require.Equal(t, []string{"e:2", "e:1", "e:3"}, purgedAccounts(g), "a NORMAL write closes nothing")
}

func purgedAccounts(g GlobalState) []string {
	var out []string
	for _, row := range g.Ledger("L").LogRows() {
		if row.PurgedAccounts != "" {
			out = append(out, row.PurgedAccounts)
		}
	}

	return out
}

func TestUsage_EvictedAndTransientCounters(t *testing.T) {
	t.Parallel()

	g := mustApply(t, NewGlobalState(), oracletest.AddTypeReqP("e", ephemeral), oracletest.AddTypeReqP("t", transient))
	g = mustApply(t, g, oracletest.TxReq("world", "e:1", "USD", 5), oracletest.TxReq("e:1", "world", "USD", 5))
	require.Equal(t, uint64(1), g.Ledger("L").EphemeralEvicted(), "created and zeroed in one bulk")

	g = mustApply(t, g, oracletest.TxReq("world", "e:2", "USD", 5), oracletest.TxReq("world", "e:2", "EUR", 5))
	g = mustApply(t, g, oracletest.TxReq("e:2", "world", "USD", 5), oracletest.TxReq("e:2", "world", "EUR", 5))
	require.Equal(t, uint64(3), g.Ledger("L").EphemeralEvicted(), "two drained cells")

	g = mustApply(t, g, oracletest.TxReq("world", "t:1", "USD", 5), oracletest.TxReq("t:1", "world", "USD", 5))
	require.Equal(t, uint64(1), g.Ledger("L").TransientUsed())
	require.Equal(t, uint64(3), g.Ledger("L").EphemeralEvicted())
}

func TestIncarnation_EphemeralCanChangePersistenceWithinBulk(t *testing.T) {
	t.Parallel()
	for _, persistence := range []commonpb.AccountTypePersistence{normal, transient} {
		for _, reopen := range []bool{false, true} {
			name := persistence.String() + "/retained"
			if reopen {
				name = persistence.String() + "/reopened"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				g := mustApply(t, NewGlobalState(), oracletest.AddTypeReqP("e", ephemeral), oracletest.TxReq("world", "e:one", "USD", 5))
				first := oracletest.AddAccountMetaReq("e:one", "owner", commonpb.NewStringValue("old"))
				if reopen {
					first = oracletest.TxReq("e:one", "world", "USD", 5)
				}
				reqs := []*servicepb.Request{first, oracletest.RemoveTypeReq("e"), oracletest.AddTypeReqP("e", persistence)}
				if reopen {
					reqs = append(reqs, oracletest.TxReq("world", "e:one", "USD", 5))
				}
				if !reopen || persistence == transient {
					reqs = append(reqs, oracletest.TxReq("e:one", "world", "USD", 5))
				}
				g = mustApply(t, g, reqs...)
				inc := g.Ledger("L").Incarnation("e:one")
				if reopen && persistence == transient {
					require.False(t, inc.Open)
				} else {
					require.True(t, inc.Open)
					require.Equal(t, persistence, inc.Persistence)
				}
			})
		}
	}
}

func TestIncarnation_FormerEphemeralAnnotatesOnlyFirstNormalRefund(t *testing.T) {
	t.Parallel()
	g := mustApply(t, NewGlobalState(), oracletest.AddTypeReqP("e", ephemeral), oracletest.TxReq("world", "e:seed", "USD", 1))
	g = mustApply(t, g,
		oracletest.TxReq("world", "e:one", "USD", 5),
		oracletest.TxReq("e:one", "world", "USD", 5),
		oracletest.RemoveTypeReq("e"), oracletest.AddTypeReqP("e", normal),
		oracletest.TxReq("world", "e:one", "USD", 3),
		oracletest.TxReq("world", "e:one", "USD", 2),
	)
	rows := g.Ledger("L").LogRows()
	require.Equal(t, "e:one:USD:", rows[len(rows)-2].NewKeptVolumes)
	require.Empty(t, rows[len(rows)-1].NewKeptVolumes, "the first NORMAL refund already created the new lifetime's cell")
}

func TestIncarnation_ManagedNormalZeroUsesFinalEphemeralChart(t *testing.T) {
	t.Parallel()
	g := mustApply(t, NewGlobalState(), oracletest.AddTypeReqP("e", ephemeral), oracletest.TxReq("world", "e:one", "USD", 5))
	g = mustApply(t, g,
		oracletest.AddAccountMetaReq("e:one", "owner", commonpb.NewStringValue("old")),
		oracletest.RemoveTypeReq("e"), oracletest.AddTypeReqP("e", normal),
		oracletest.TxReq("e:one", "world", "USD", 5),
		oracletest.RemoveTypeReq("e"), oracletest.AddTypeReqP("e", ephemeral),
	)
	ledger := g.Ledger("L")
	require.False(t, ledger.Incarnation("e:one").Open)
	require.Empty(t, ledger.AccountMetadata("e:one"))
	require.False(t, ledger.volumes.Has(VolumeKey{Address: "e:one", Asset: "USD"}))
	rows := ledger.LogRows()
	require.Equal(t, "e:one", rows[len(rows)-1].PurgedAccounts)
}
