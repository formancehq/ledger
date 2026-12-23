package admission

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/pkg/filterexpr"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func TestValidateOrder_PreparedQueryJSONRoundTrip(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		expression string
		target     commonpb.QueryTarget
		wantError  string
	}{
		{`address ^= "users"`, commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, "filter cannot be represented as JSON"},
		{`address ^= ""`, commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, "filter cannot be represented as JSON"},
		{`address ^= $prefix`, commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, "filter cannot be represented as JSON"},
		{`not address ^= "users"`, commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, "filter cannot be represented as JSON"},
		{`source ^= "users"`, commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS, "filter cannot be represented as JSON"},
		{`destination ^= $prefix`, commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS, "filter cannot be represented as JSON"},
		{`metadata[""] exists`, commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, "filter JSON cannot be read back"},
		{`address == "users:"`, commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, "filter JSON does not preserve the filter"},
		{`source in ("users:", "bank")`, commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS, "filter JSON does not preserve the filter"},
		{`address ^= "users:"`, commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, ""},
		{`address == $address`, commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, ""},
		{`id between $lo and $hi`, commonpb.QueryTarget_QUERY_TARGET_LOGS, ""},
		{`id == 9007199254740993`, commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS, ""},
		{`metadata[k] == "gold" or address == "bank"`, commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, ""},
	} {
		t.Run(tc.expression, func(t *testing.T) {
			t.Parallel()
			filter, err := filterexpr.Parse(tc.expression, tc.target)
			require.NoError(t, err)
			for _, update := range []bool{false, true} {
				assertPreparedQueryJSONAdmission(t, filter, tc.target, update, tc.wantError)
			}
		})
	}
}

func TestValidateOrder_PreparedQueryProtoJSONShapes(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		filter    *commonpb.QueryFilter
		wantError string
	}{
		"match all": {nil, ""},
		"empty and": {&commonpb.QueryFilter{Filter: &commonpb.QueryFilter_And{And: &commonpb.AndFilter{}}}, "filter JSON cannot be read back"},
		"empty or":  {&commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Or{Or: &commonpb.OrFilter{}}}, "filter JSON cannot be read back"},
		"empty not": {&commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Not{Not: &commonpb.NotFilter{}}}, "filter cannot be represented as JSON"},
		"include null": {&commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Field{Field: &commonpb.FieldCondition{
			Field: &commonpb.FieldRef{Metadata: "k"}, Condition: &commonpb.FieldCondition_ExistsCond{ExistsCond: &commonpb.ExistsCondition{IncludeNull: true}},
		}}}, "filter cannot be represented as JSON"},
		"unbounded range": {&commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Field{Field: &commonpb.FieldCondition{
			Field: &commonpb.FieldRef{Metadata: "k"}, Condition: &commonpb.FieldCondition_IntCond{IntCond: &commonpb.IntCondition{}},
		}}}, "filter cannot be represented as JSON"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			for _, update := range []bool{false, true} {
				assertPreparedQueryJSONAdmission(t, tc.filter, commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, update, tc.wantError)
			}
		})
	}
}

func assertPreparedQueryJSONAdmission(t *testing.T, filter *commonpb.QueryFilter, target commonpb.QueryTarget, update bool, wantError string) {
	t.Helper()
	original := proto.Clone(filter)
	order := &raftcmdpb.LedgerScopedOrder{Ledger: "main"}
	if update {
		order.Payload = &raftcmdpb.LedgerScopedOrder_UpdatePreparedQuery{UpdatePreparedQuery: &raftcmdpb.UpdatePreparedQueryOrder{
			Name: "q", Target: target, Filter: filter,
		}}
	} else {
		order.Payload = &raftcmdpb.LedgerScopedOrder_CreatePreparedQuery{CreatePreparedQuery: &raftcmdpb.CreatePreparedQueryOrder{
			Query: &commonpb.PreparedQuery{Name: "q", Target: target, Filter: filter},
		}}
	}
	err := validateOrder(&raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: order}})
	require.True(t, proto.Equal(original, filter), "validation must not mutate the definition")
	if wantError != "" {
		require.ErrorContains(t, err, wantError, "update=%t", update)
		var compilation *domain.ErrFilterCompilation
		require.ErrorAs(t, err, &compilation)
		require.Equal(t, domain.KindValidation, compilation.Kind())

		return
	}
	require.NoError(t, err, "update=%t", update)
	if filter != nil {
		encoded, err := json.Marshal(filter)
		require.NoError(t, err)
		decoded, err := commonpb.DecodeQueryFilterJSON(encoded, target)
		require.NoError(t, err)
		require.True(t, proto.Equal(filter, decoded), "accepted definition must survive public JSON")
	}
}
