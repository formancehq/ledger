//go:build antithesis

package oracle

import (
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

func policyBulk(p ClusterPolicy) Bulk { return Bulk{Policy: &p} }

func tightLimits() MetadataLimits {
	return MetadataLimits{MaxEntries: 2, MaxKeyBytes: 4, MaxValueBytes: 6, MaxEntityBytes: 16, MaxCommandBytes: 24}
}

func saveAccountMetaReq(addr string, md map[string]*commonpb.MetadataValue) *servicepb.Request {
	return &servicepb.Request{Type: &servicepb.Request_Apply{Apply: &servicepb.LedgerApplyRequest{
		Ledger: "L",
		Action: &servicepb.LedgerAction{Data: &servicepb.LedgerAction_AddMetadata{AddMetadata: &commonpb.SaveMetadataCommand{
			Target:   &commonpb.Target{Target: &commonpb.Target_Account{Account: &commonpb.TargetAccount{Addr: addr}}},
			Metadata: md,
		}}},
	}}}
}

func strMeta(kv ...string) map[string]*commonpb.MetadataValue {
	m := map[string]*commonpb.MetadataValue{}
	for i := 1; i < len(kv); i += 2 {
		m[kv[i-1]] = commonpb.NewStringValue(kv[i])
	}

	return m
}

func requireLimitFailure(t *testing.T, res ApplyResult, code string, facts map[string]string) {
	t.Helper()
	require.False(t, res.OK)
	require.Equal(t, domain.ErrReasonMetadataLimitExceeded, res.Reason)
	require.Equal(t, commonpb.MustFailureDetails(code, facts).String(), res.Details.String())
}

func TestGlobalState_PolicyRevisionRule(t *testing.T) {
	t.Parallel()

	base := NewGlobalState().WithPolicy(ClusterPolicy{Revision: 2, QueryCheckpointLimit: 5})
	newer := base.Apply(policyBulk(ClusterPolicy{Revision: 3, QueryCheckpointLimit: 1}))
	require.True(t, newer.OK)
	require.Empty(t, newer.Orders)
	require.Equal(t, uint64(1), newer.State.QueryCheckpointLimit())
	require.NotEqual(t, base.Fingerprint(), newer.State.Fingerprint())

	for _, stale := range []uint64{1, 2} {
		res := base.Apply(policyBulk(ClusterPolicy{Revision: stale, QueryCheckpointLimit: 1}))
		require.True(t, res.OK)
		require.Equal(t, base.Fingerprint(), res.State.Fingerprint(), "revision %d", stale)
	}

	// A superseded revision committing late changes nothing.
	late := newer.State.Apply(policyBulk(ClusterPolicy{Revision: 2, QueryCheckpointLimit: 9}))
	require.Equal(t, newer.State.Fingerprint(), late.State.Fingerprint())

	first := newer.State.Apply(bulkOf(createCheckpointRequest()))
	require.True(t, first.OK)
	limited := first.State.Apply(bulkOf(createCheckpointRequest()))
	require.Equal(t, domain.ErrReasonCheckpointLimitReached, limited.Reason)
}

func TestGlobalState_MetadataLimitsBindAtApply(t *testing.T) {
	t.Parallel()

	g := NewGlobalState().WithPolicy(ClusterPolicy{Revision: 1, Metadata: tightLimits()})

	requireLimitFailure(t, g.Apply(bulkOf(saveAccountMetaReq("a:1", strMeta("k1", "v", "k2", "v", "k3", "v")))),
		"METADATA_LIMIT_EXCEEDED", map[string]string{"dimension": "entries", "limit": "2", "actual": "3"})
	requireLimitFailure(t, g.Apply(bulkOf(saveAccountMetaReq("a:1", strMeta("k1", "vvvvvvv")))),
		"METADATA_KEY_LIMIT_EXCEEDED", map[string]string{"dimension": "value", "limit": "6", "actual": "7", "key": "k1"})
	requireLimitFailure(t, g.Apply(bulkOf(deleteAccountMetaReq("a:1", "kkkkk"))),
		"METADATA_KEY_LIMIT_EXCEEDED", map[string]string{"dimension": "key", "limit": "4", "actual": "5", "key": "kkkkk"})

	// Each save fits its entity; together they exceed the command.
	requireLimitFailure(t, g.Apply(bulkOf(
		saveAccountMetaReq("a:1", strMeta("k1", "vvvvvv", "k2", "vvvvvv")),
		saveAccountMetaReq("a:2", strMeta("k3", "vvvvvv", "k4", "v")),
	)), "METADATA_LIMIT_EXCEEDED", map[string]string{"dimension": "command", "limit": "24", "actual": "27"})

	require.True(t, g.Apply(bulkOf(saveAccountMetaReq("a:1", strMeta("k1", "v")))).OK)

	// The same writes commit once a looser policy is applied.
	loose := g.Apply(policyBulk(ClusterPolicy{Revision: 2, Metadata: MetadataLimits{MaxEntries: 8, MaxKeyBytes: 8, MaxValueBytes: 8, MaxEntityBytes: 64, MaxCommandBytes: 64}})).State
	require.True(t, loose.Apply(bulkOf(saveAccountMetaReq("a:1", strMeta("k1", "v", "k2", "v", "k3", "v")))).OK)
}

func TestGlobalState_MetadataLimitsCountScriptOutput(t *testing.T) {
	t.Parallel()

	g := NewGlobalState().WithPolicy(ClusterPolicy{Revision: 1, Metadata: tightLimits()})
	script := func(extra string) *servicepb.Request {
		return createReq("L", &servicepb.CreateTransactionPayload{
			Script: &commonpb.Script{Plain: `send [USD 1] (
	source = @world
	destination = @b:1
)
` + extra},
			Metadata: strMeta("k1", "v"),
		})
	}

	require.True(t, g.Apply(bulkOf(script(`set_tx_meta("k2", "v")`))).OK)
	requireLimitFailure(t, g.Apply(bulkOf(script(`set_tx_meta("k2", "v")
set_tx_meta("k3", "v")`))), "METADATA_LIMIT_EXCEEDED", map[string]string{"dimension": "entries", "limit": "2", "actual": "3"})
	requireLimitFailure(t, g.Apply(bulkOf(script(`set_account_meta(@b:1, "k1", "vvvvvvv")`))),
		"ACCOUNT_METADATA_KEY_LIMIT_EXCEEDED", map[string]string{"dimension": "value", "limit": "6", "actual": "7", "key": "k1", "account": "b:1"})

	// The output replaces the transaction's input in the command total, so a
	// later order is bounded by what the script stored.
	requireLimitFailure(t, g.Apply(bulkOf(
		script(`set_account_meta(@b:1, "k2", "vvvvvv")`),
		saveAccountMetaReq("a:1", strMeta("k1", "vvvvvv", "k2", "vvvvvv")),
	)), "METADATA_LIMIT_EXCEEDED", map[string]string{"dimension": "command", "limit": "24", "actual": "27"})
}

// The oracle's entity bound must reach the server validator's verdict,
// details included, on any map.
func TestMetadataLimits_EntityRejectionMatchesServer(t *testing.T) {
	t.Parallel()

	rng := rand.New(rand.NewPCG(1, 2))
	values := func() *commonpb.MetadataValue {
		switch rng.IntN(6) {
		case 0:
			return commonpb.NewIntValue(1)
		case 1:
			return commonpb.NewUintValue(1)
		case 2:
			return commonpb.NewBoolValue(true)
		case 3:
			return commonpb.NewNullValue(string(make([]byte, rng.IntN(12))))
		case 4:
			return commonpb.NewDatetimeValue(1)
		default:
			return commonpb.NewStringValue(string(make([]byte, rng.IntN(12))))
		}
	}

	for i := range 5000 {
		limits := MetadataLimits{
			MaxEntries: uint64(1 + rng.IntN(4)), MaxKeyBytes: uint64(1 + rng.IntN(6)),
			MaxValueBytes: uint64(1 + rng.IntN(10)), MaxEntityBytes: uint64(1 + rng.IntN(40)),
		}
		m := map[string]*commonpb.MetadataValue{}
		for range rng.IntN(5) {
			m[fmt.Sprintf("k%0*d", rng.IntN(5), rng.IntN(20))] = values()
		}
		account := ""
		if rng.IntN(2) == 0 {
			account = "a:1"
		}

		server := domain.MetadataLimits{
			MaxEntriesPerEntity: limits.MaxEntries, MaxKeyBytes: limits.MaxKeyBytes,
			MaxValueBytes: limits.MaxValueBytes, MaxTotalBytesPerEntity: limits.MaxEntityBytes,
			MaxTotalBytesPerCommand: 1 << 20,
		}.ValidateMap(m)
		if server != nil && account != "" {
			server = &domain.ErrAccountValidation{Account: account, Cause: server.(domain.SerializableError)}
		}

		got := limits.entityRejection(m, account)
		if server == nil {
			require.Nil(t, got, "case %d", i)

			continue
		}
		require.NotNil(t, got, "case %d: server refused with %v", i, server)
		require.Equal(t, refuseValidator(server).details.String(), got.details.String(), "case %d", i)
	}
}
