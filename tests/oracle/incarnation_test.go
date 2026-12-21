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

func open(writes uint64, p commonpb.AccountTypePersistence) Incarnation {
	return Incarnation{Writes: writes, Open: true, Persistence: p}
}

func TestIncarnation_NormalCountsWritingBulks(t *testing.T) {
	t.Parallel()

	g := mustApply(t, NewGlobalState(), oracletest.TxReq("world", "a:1", "USD", 5), oracletest.TxReq("world", "a:1", "USD", 5))
	require.Equal(t, open(1, normal), g.Ledger("L").Incarnation("a:1"), "two writes in one bulk share a date")

	g = mustApply(t, g, oracletest.AddAccountMetaReq("a:1", "k", commonpb.NewStringValue("v")))
	g = mustApply(t, g, oracletest.AddAccountMetaReq("a:1", "k", commonpb.NewStringValue("v")))
	require.Equal(t, open(3, normal), g.Ledger("L").Incarnation("a:1"), "an identical metadata value is still a write")

	g = mustApply(t, g, deleteAccountMetaReq("a:1", "k"))
	require.Equal(t, open(4, normal), g.Ledger("L").Incarnation("a:1"))

	require.Equal(t, Incarnation{}, g.Ledger("L").Incarnation("a:2"))
}

func TestIncarnation_SkippedAndRejectedOrdersDoNotWrite(t *testing.T) {
	t.Parallel()

	g := mustApply(t, NewGlobalState(), oracletest.TxReq("world", "a:1", "USD", 5))

	res := g.Apply(bulkOf(oracletest.AddAccountMetaReq("a:1", "k", commonpb.NewStringValue("v")), oracletest.TxReq("a:1", "world", "USD", 50)))
	require.False(t, res.OK)
	require.Equal(t, open(1, normal), res.State.Ledger("L").Incarnation("a:1"))
}

func TestIncarnation_TransientNeverOpens(t *testing.T) {
	t.Parallel()

	g := mustApply(t, NewGlobalState(), oracletest.AddTypeReqP("t", transient))
	g = mustApply(t, g, oracletest.TxReq("world", "t:1", "USD", 5), oracletest.TxReq("t:1", "world", "USD", 5))
	require.Equal(t, Incarnation{}, g.Ledger("L").Incarnation("t:1"))
}

func TestIncarnation_GrandfatheredTransientKeepsItsLifetime(t *testing.T) {
	t.Parallel()

	g := mustApply(t, NewGlobalState(), oracletest.TxReq("world", "t:1", "USD", 10))
	g = mustApply(t, g, oracletest.AddTypeReqP("t", transient))
	g = mustApply(t, g, oracletest.TxReq("t:1", "world", "USD", 10))

	require.Equal(t, open(2, transient), g.Ledger("L").Incarnation("t:1"), "TRANSIENT never closes a lifetime")
}

func TestIncarnation_FingerprintDistinguishesWrites(t *testing.T) {
	t.Parallel()

	g := mustApply(t, NewGlobalState(), oracletest.AddAccountMetaReq("a:1", "k", commonpb.NewStringValue("v")))
	again := mustApply(t, g, oracletest.AddAccountMetaReq("a:1", "k", commonpb.NewStringValue("v")))

	require.NotEqual(t, g.Ledger("L").Fingerprint(), again.Ledger("L").Fingerprint())
}
