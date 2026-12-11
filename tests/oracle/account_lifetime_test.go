//go:build antithesis

package oracle

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/tests/oracle/oracletest"
)

func TestNormalAccountLifetimeSurvivesEphemeralChart(t *testing.T) {
	t.Parallel()
	initial := NewGlobalState().Apply(bulkOf(
		oracletest.TxReq("world", "e:funded", "USD", 5),
		oracletest.AddAccountMetaReq("e:metadata", "owner", commonpb.NewStringValue("old")),
	))
	require.True(t, initial.OK)
	before := initial.State.Fingerprint()
	changed := initial.State.Apply(bulkOf(oracletest.AddTypeReqP("e", commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL)))
	require.True(t, changed.OK)
	drained := changed.State.Apply(bulkOf(
		oracletest.TxReq("e:funded", "world", "USD", 5),
		oracletest.TxReq("world", "e:metadata", "USD", 3),
		oracletest.TxReq("e:metadata", "world", "USD", 3),
		oracletest.TxReq("world", "e:new", "USD", 2),
		oracletest.TxReq("e:new", "world", "USD", 2),
	))
	require.True(t, drained.OK)
	ls := drained.State.Ledger("L")
	require.True(t, ls.volumes.Has(VolumeKey{"e:funded", "USD", ""}))
	require.True(t, ls.volumes.Has(VolumeKey{"e:metadata", "USD", ""}))
	require.False(t, ls.volumes.Has(VolumeKey{"e:new", "USD", ""}))
	require.Equal(t, commonpb.NewStringValue("old"), ls.AccountMetadata("e:metadata")["owner"])
	require.Equal(t, before, initial.State.Fingerprint(), "forks cannot mutate prior lifetime state")
}

func TestAccountLifetimeUsesFinalChartAndClosesMetadata(t *testing.T) {
	t.Parallel()
	born := NewGlobalState().Apply(bulkOf(
		oracletest.AddAccountMetaReq("e:new", "owner", commonpb.NewStringValue("fresh")),
		oracletest.AddTypeReqP("e", commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL),
	))
	require.True(t, born.OK)
	bornLedger := born.State.Ledger("L")
	require.Empty(t, bornLedger.AccountMetadata("e:new"))
	funded := born.State.Apply(bulkOf(
		oracletest.TxReq("world", "e:new", "USD", 5),
		oracletest.AddAccountMetaReq("e:new", "owner", commonpb.NewStringValue("funded")),
	))
	require.True(t, funded.OK)
	drained := funded.State.Apply(bulkOf(oracletest.TxReq("e:new", "world", "USD", 5)))
	require.True(t, drained.OK)
	drainedLedger := drained.State.Ledger("L")
	require.Empty(t, drainedLedger.AccountMetadata("e:new"))
	// A later NORMAL lifetime at the same address must not inherit EPHEMERAL cleanup.
	normal := drained.State.Apply(bulkOf(oracletest.RemoveTypeReq("e"), oracletest.TxReq("world", "e:new", "USD", 2)))
	require.True(t, normal.OK)
	final := normal.State.Apply(bulkOf(oracletest.AddTypeReqP("e", commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL), oracletest.TxReq("e:new", "world", "USD", 2)))
	require.True(t, final.OK)
	require.True(t, final.State.Ledger("L").volumes.Has(VolumeKey{"e:new", "USD", ""}))
}

func TestAccountLifetimeRemovalPreservesNormalFallback(t *testing.T) {
	t.Parallel()
	normal := oracletest.AddTypeReq("normal")
	normal.GetAddAccountType().AccountType.Pattern = "e:{id}"
	fallback := oracletest.AddTypeReqP("fallback", commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL)
	fallback.GetAddAccountType().AccountType.Pattern = "{pool}:{id}"
	var s = NewGlobalState()
	for _, reqs := range [][]*servicepb.Request{
		{normal, fallback},
		{oracletest.TxReq("world", "e:old", "USD", 5)},
		{oracletest.RemoveTypeReq("normal")},
		{oracletest.TxReq("e:old", "world", "USD", 5)},
	} {
		got := s.Apply(bulkOf(reqs...))
		require.True(t, got.OK, got.Reason)
		s = got.State
	}
	require.True(t, s.Ledger("L").volumes.Has(VolumeKey{"e:old", "USD", ""}))
}
