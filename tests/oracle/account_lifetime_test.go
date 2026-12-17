//go:build antithesis

package oracle

import (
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
		deleteLifetimeMetadata("e:metadata", "owner"),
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

func TestAccountLifetimeUsesOperationChartAndClosesMetadata(t *testing.T) {
	t.Parallel()
	born := NewGlobalState().Apply(bulkOf(
		oracletest.AddAccountMetaReq("e:new", "owner", commonpb.NewStringValue("fresh")),
		oracletest.AddTypeReqP("e", commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL),
	))
	require.True(t, born.OK)
	bornLedger := born.State.Ledger("L")
	require.Equal(t, commonpb.NewStringValue("fresh"), bornLedger.AccountMetadata("e:new")["owner"])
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

func deleteLifetimeMetadata(address, key string) *servicepb.Request {
	return &servicepb.Request{Type: &servicepb.Request_Apply{Apply: &servicepb.LedgerApplyRequest{
		Ledger: "L", Action: &servicepb.LedgerAction{Data: &servicepb.LedgerAction_DeleteMetadata{DeleteMetadata: &commonpb.DeleteMetadataCommand{
			Target: &commonpb.Target{Target: &commonpb.Target_Account{Account: &commonpb.TargetAccount{Addr: address}}}, Key: key,
		}}},
	}}}
}

// Proposal boundaries change rollback scope, but never let a later operation
// fund an earlier metadata save or revive a closed account's metadata.
func TestAccountLifetimeOperationBoundaries(t *testing.T) {
	t.Parallel()
	fund := func() *servicepb.Request { return oracletest.TxReq("world", "e:a", "USD", 5) }
	drain := func() *servicepb.Request { return oracletest.TxReq("e:a", "world", "USD", 5) }
	meta := func() *servicepb.Request {
		return oracletest.AddAccountMetaReq("e:a", "owner", commonpb.NewStringValue("old"))
	}
	for _, tc := range []struct {
		name       string
		funded     bool
		operations []*servicepb.Request
		failure    int
		balance    int64
		metadata   bool
	}{
		{"metadata then fund", false, []*servicepb.Request{meta(), fund()}, 0, 0, false},
		{"fund then metadata", false, []*servicepb.Request{fund(), meta()}, -1, 5, true},
		{"drain then metadata", true, []*servicepb.Request{drain(), meta()}, 1, 0, false},
		{"metadata then drain", true, []*servicepb.Request{meta(), drain()}, -1, 0, false},
		{"drain then refund", true, []*servicepb.Request{drain(), fund()}, -1, 5, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			initial := NewGlobalState().Apply(bulkOf(oracletest.AddTypeReqP("e", commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL)))
			require.True(t, initial.OK)
			if tc.funded {
				initial = initial.State.Apply(bulkOf(fund(), meta()))
				require.True(t, initial.OK)
			}
			before := initial.State.Fingerprint()
			combined := initial.State.Apply(bulkOf(tc.operations...))
			require.Equal(t, tc.failure < 0, combined.OK)
			if tc.failure >= 0 {
				require.Equal(t, domain.ErrReasonEphemeralAccountUnfunded, combined.Reason)
				require.Len(t, combined.Orders, tc.failure+1)
				require.Equal(t, before, combined.State.Fingerprint(), "whole proposal rolls back")
			}
			split := initial.State
			for i, operation := range tc.operations {
				prior := split.Fingerprint()
				got := split.Apply(bulkOf(operation))
				if i == tc.failure {
					require.False(t, got.OK)
					require.Equal(t, domain.ErrReasonEphemeralAccountUnfunded, got.Reason)
					require.Equal(t, prior, got.State.Fingerprint(), "only failing proposal rolls back")

					return
				}
				require.True(t, got.OK, got.Reason)
				split = got.State
			}
			for _, state := range []GlobalState{combined.State, split} {
				ls := state.Ledger("L")
				require.Equal(t, tc.metadata, len(ls.AccountMetadata("e:a")) != 0)
				require.Equal(t, tc.balance != 0, ls.volumes.Has(VolumeKey{"e:a", "USD", ""}))
				if tc.balance != 0 {
					volume := ls.vol(VolumeKey{"e:a", "USD", ""})
					require.Equal(t, uint64(5), volume.Input.Uint64(), "refund starts fresh volume history")
					require.Zero(t, volume.Output.Sign())
				}
			}
		})
	}
}

func TestAccountLifetimeTransactionFundsOwnMetadata(t *testing.T) {
	t.Parallel()
	req := oracletest.TxReq("world", "e:a", "USD", 5)
	req.GetApply().GetAction().GetCreateTransaction().AccountMetadata = map[string]*commonpb.MetadataMap{
		"e:a": {Values: map[string]*commonpb.MetadataValue{"owner": commonpb.NewStringValue("new")}},
	}
	got := NewGlobalState().Apply(bulkOf(oracletest.AddTypeReqP("e", commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL), req))
	require.True(t, got.OK, got.Reason)
	ls := got.State.Ledger("L")
	require.Equal(t, commonpb.NewStringValue("new"), ls.AccountMetadata("e:a")["owner"])
}

func TestAccountLifetimeLaterTypeDoesNotReclassifyPriorOperation(t *testing.T) {
	t.Parallel()
	for _, metadata := range []bool{false, true} {
		t.Run(map[bool]string{false: "zero volume", true: "metadata"}[metadata], func(t *testing.T) {
			t.Parallel()
			write := oracletest.TxReq("world", "e:a", "USD", 0)
			if metadata {
				write = oracletest.AddAccountMetaReq("e:a", "owner", commonpb.NewStringValue("normal"))
			}
			change := oracletest.AddTypeReqP("e", commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL)
			combined := NewGlobalState().Apply(bulkOf(write, change))
			require.True(t, combined.OK, combined.Reason)
			first := NewGlobalState().Apply(bulkOf(write))
			require.True(t, first.OK, first.Reason)
			split := first.State.Apply(bulkOf(change))
			require.True(t, split.OK, split.Reason)
			for _, state := range []GlobalState{combined.State, split.State} {
				ls := state.Ledger("L")
				if metadata {
					require.Equal(t, commonpb.NewStringValue("normal"), ls.AccountMetadata("e:a")["owner"])
				} else {
					require.True(t, ls.volumes.Has(VolumeKey{"e:a", "USD", ""}))
				}
			}
		})
	}
}
