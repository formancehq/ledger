//go:build antithesis

package oracle

import (
	"testing"

	"github.com/stretchr/testify/require"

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
	// A later write uses the final chart even for an existing NORMAL lifetime.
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

func TestEphemeralLifetimeDoesNotDependOnBulkGrouping(t *testing.T) {
	t.Parallel()
	for _, grouped := range []bool{false, true} {
		t.Run(map[bool]string{false: "split", true: "grouped"}[grouped], func(t *testing.T) {
			t.Parallel()
			initial := NewGlobalState().Apply(bulkOf(oracletest.AddTypeReqP("e", commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL), oracletest.TxReq("world", "e:one", "USD", 5), oracletest.AddAccountMetaReq("e:one", "owner", commonpb.NewStringValue("old"))))
			require.True(t, initial.OK, initial.Reason)
			drain, refund := oracletest.TxReq("e:one", "world", "USD", 5), oracletest.TxReq("world", "e:one", "USD", 3)
			result := initial.State.Apply(bulkOf(drain, refund))
			if !grouped {
				result = initial.State.Apply(bulkOf(drain))
				require.True(t, result.OK, result.Reason)
				result = result.State.Apply(bulkOf(refund))
			}
			require.True(t, result.OK, result.Reason)
			account := result.State.Ledger("L")
			require.Empty(t, account.AccountMetadata("e:one"))
			volume := account.vol(VolumeKey{Address: "e:one", Asset: "USD"})
			require.Equal(t, uint64(3), volume.Input.Uint64())
			require.True(t, volume.Output.IsZero())
		})
	}
}

func TestAccountTypeChangeDoesNotClosePendingNormalWritesBeforeRefund(t *testing.T) {
	t.Parallel()
	result := NewGlobalState().Apply(bulkOf(
		oracletest.TxReq("world", "e:one", "USD", 0),
		oracletest.AddAccountMetaReq("e:one", "owner", commonpb.NewStringValue("pending")),
		oracletest.AddTypeReqP("e", commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL),
		oracletest.TxReq("world", "e:one", "USD", 3),
	))
	require.True(t, result.OK, result.Reason)
	ledger := result.State.Ledger("L")
	require.Equal(t, commonpb.NewStringValue("pending"), ledger.AccountMetadata("e:one")["owner"])
	require.True(t, ledger.Incarnation("e:one").Open)
}
