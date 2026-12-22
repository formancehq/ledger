//go:build antithesis

package oracle

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/tests/oracle/oracletest"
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

func writtenIncarnation(writes uint64) Incarnation {
	return Incarnation{Writes: writes}
}

func TestIncarnation_NormalCountsWritingBulks(t *testing.T) {
	t.Parallel()

	g := mustApply(t, NewGlobalState(), oracletest.TxReq("world", "a:1", "USD", 5), oracletest.TxReq("world", "a:1", "USD", 5))
	require.Equal(t, writtenIncarnation(1), g.Ledger("L").Incarnation("a:1"), "two writes in one bulk share a date")

	g = mustApply(t, g, oracletest.AddAccountMetaReq("a:1", "k", commonpb.NewStringValue("v")))
	g = mustApply(t, g, oracletest.AddAccountMetaReq("a:1", "k", commonpb.NewStringValue("v")))
	require.Equal(t, writtenIncarnation(3), g.Ledger("L").Incarnation("a:1"), "an identical metadata value is still a write")

	g = mustApply(t, g, deleteAccountMetaReq("a:1", "k"))
	require.Equal(t, writtenIncarnation(4), g.Ledger("L").Incarnation("a:1"))

	require.Equal(t, Incarnation{}, g.Ledger("L").Incarnation("a:2"))
}

func TestIncarnation_SkippedAndRejectedOrdersDoNotWrite(t *testing.T) {
	t.Parallel()

	g := mustApply(t, NewGlobalState(), oracletest.TxReq("world", "a:1", "USD", 5))

	res := g.Apply(bulkOf(oracletest.AddAccountMetaReq("a:1", "k", commonpb.NewStringValue("v")), oracletest.TxReq("a:1", "world", "USD", 50)))
	require.False(t, res.OK)
	require.Equal(t, writtenIncarnation(1), res.State.Ledger("L").Incarnation("a:1"))
}

func TestIncarnation_FingerprintDistinguishesWrites(t *testing.T) {
	t.Parallel()

	g := mustApply(t, NewGlobalState(), oracletest.AddAccountMetaReq("a:1", "k", commonpb.NewStringValue("v")))
	again := mustApply(t, g, oracletest.AddAccountMetaReq("a:1", "k", commonpb.NewStringValue("v")))

	require.NotEqual(t, g.Ledger("L").Fingerprint(), again.Ledger("L").Fingerprint())
}
