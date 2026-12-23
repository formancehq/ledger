package filterexpr

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// A prepared-query filter must either be rejected when it is saved, or survive
// the JSON encoding that the read endpoints use. A filter that is accepted but
// cannot be encoded breaks every response that contains it.
func requireRejectedOrRoundTrips(t *testing.T, filter *commonpb.QueryFilter, target commonpb.QueryTarget) {
	t.Helper()

	if err := domain.ValidateFilterForTarget(filter, target); err != nil {
		t.Logf("rejected: %v", err)

		return
	}
	if err := domain.ValidateFilterAdmissionShape(filter, target); err != nil {
		t.Logf("rejected: %v", err)

		return
	}

	encoded, err := json.Marshal(filter)
	require.NoError(t, err, "accepted on save, but cannot be encoded")

	decoded, err := commonpb.DecodeQueryFilterJSON(encoded, target)
	require.NoError(t, err, "encoded as %s, which cannot be read back", encoded)
	require.True(t, proto.Equal(filter, decoded),
		"meaning changed: encoded as %s, which reads back as %s", encoded, Format(decoded))
}

func TestPreparedQueryFilterRoundTrip_Text(t *testing.T) {
	t.Parallel()

	const (
		accounts     = commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS
		transactions = commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS
		logs         = commonpb.QueryTarget_QUERY_TARGET_LOGS
	)

	cases := map[commonpb.QueryTarget][]string{
		accounts: {
			// prefixes
			`address ^= "users:"`,
			`address ^= "users"`,
			`address ^= ""`,
			`address ^= $prefix`,
			`not address ^= "users"`,
			`address == "a" or (metadata[x] exists and address ^= $prefix)`,
			// exact addresses
			`address == "users"`,
			`address == $address`,
			`address == "users:"`,
			`address == ""`,
			`address in ("users:", "a")`,
			`address in ($a, "b")`,
			// metadata
			`metadata[x] exists`,
			`not metadata[x] exists`,
			`metadata[""] exists`,
			`metadata["a]b"] == "1"`,
			`metadata["a b"] == $p`,
			`metadata[x] ^= "a"`,
			`metadata[x] == ""`,
			`metadata[x] == "5"`,
			`metadata[x] == 5`,
			`metadata[x] == -5`,
			`metadata[x] != 5`,
			`metadata[x] == true`,
			`metadata[x] == "true"`,
			`metadata[x] != $p`,
			`metadata[x] > 5`,
			`metadata[x] > $p`,
			`metadata[x] between 1 and 5`,
			`metadata[x] between 5 and 1`,
			`metadata[x] between $a and $b`,
			`metadata[x] between 1 and $b`,
			`metadata[x] in (1, 2)`,
			`metadata[x] in ("a", $p)`,
			`metadata[x] > 1 and metadata[x] > 5`,
			`metadata[x] > 9223372036854775808`,
			// assets
			`has asset USD`,
			`has asset USD/0`,
			`has asset USD/2`,
			`has asset USD/255`,
		},
		transactions: {
			`source ^= "users"`,
			`source ^= $prefix`,
			`destination ^= "users"`,
			`destination ^= $prefix`,
			`source == "users:"`,
			`id == 5`,
			`id == $p`,
			`id > 5 and id < 9`,
			`id in (1, 2)`,
			`id between $a and $b`,
			`timestamp > "2026-01-01T00:00:00Z"`,
			`timestamp between $a and $b`,
			`insertedAt > $p`,
			`revertedAt > $p`,
			`revertedAt exists`,
			`reverted == true`,
			`reverted == $p`,
			`reference == "a"`,
			`reference == $p`,
			`reference ^= "a"`,
		},
		logs: {
			`id > 5`,
			`id == $p`,
			`date > $p`,
			`date > "2026-01-01"`,
			`ledger == "main"`,
			`ledger == $p`,
		},
	}

	for target, expressions := range cases {
		for _, expression := range expressions {
			t.Run(target.String()+"/"+expression, func(t *testing.T) {
				t.Parallel()

				filter, err := Parse(expression, target)
				if err != nil {
					t.Logf("rejected: %v", err)

					return
				}
				requireRejectedOrRoundTrips(t, filter, target)
			})
		}
	}
}

// Shapes that the text and JSON forms cannot express, but that a gRPC client or
// POST /v3/_/apply can send.
func TestPreparedQueryFilterRoundTrip_Proto(t *testing.T) {
	t.Parallel()

	const (
		accounts     = commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS
		transactions = commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS
	)

	includeNull, err := Parse(`metadata[x] exists`, accounts)
	require.NoError(t, err)
	includeNull.GetField().GetExistsCond().IncludeNull = true

	unboundedMetadata, err := Parse(`metadata[x] > 5`, accounts)
	require.NoError(t, err)
	require.NotNil(t, unboundedMetadata.GetField().GetIntCond())
	unboundedMetadata.GetField().GetIntCond().Min = nil

	for name, tc := range map[string]struct {
		filter *commonpb.QueryFilter
		target commonpb.QueryTarget
	}{
		"empty filter":       {&commonpb.QueryFilter{}, accounts},
		"and with no filter": {&commonpb.QueryFilter{Filter: &commonpb.QueryFilter_And{And: &commonpb.AndFilter{}}}, accounts},
		"or with no filter":  {&commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Or{Or: &commonpb.OrFilter{}}}, accounts},
		"and with an empty filter": {&commonpb.QueryFilter{Filter: &commonpb.QueryFilter_And{
			And: &commonpb.AndFilter{Filters: []*commonpb.QueryFilter{{}}},
		}}, accounts},
		"not with no filter":       {&commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Not{Not: &commonpb.NotFilter{}}}, accounts},
		"exists with include_null": {includeNull, accounts},
		"metadata range, no bound": {unboundedMetadata, accounts},
		"revertedAt range, no bound": {&commonpb.QueryFilter{Filter: &commonpb.QueryFilter_BuiltinUint{BuiltinUint: &commonpb.BuiltinUintCondition{
			Field: commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_REVERTED_AT,
			Cond:  &commonpb.UintCondition{},
		}}}, transactions},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			requireRejectedOrRoundTrips(t, tc.filter, tc.target)
		})
	}
}
