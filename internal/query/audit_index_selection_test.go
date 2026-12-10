package query

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

func TestAuditIndexSelectionChecksEveryFilterBranch(t *testing.T) {
	t.Parallel()
	disabled := readstore.AuditFieldBit(readstore.AuditFieldIdempotencyKey)
	key := auditString(commonpb.AuditField_AUDIT_FIELD_IDEMPOTENCY_KEY, "operator/create")
	outcome := auditString(commonpb.AuditField_AUDIT_FIELD_OUTCOME, "success")
	for _, filter := range []*commonpb.QueryFilter{
		key,
		{Filter: &commonpb.QueryFilter_And{And: &commonpb.AndFilter{Filters: []*commonpb.QueryFilter{outcome, key}}}},
		{Filter: &commonpb.QueryFilter_Or{Or: &commonpb.OrFilter{Filters: []*commonpb.QueryFilter{outcome, key}}}},
	} {
		require.ErrorIs(t, ValidateAuditIndexSelection(filter, disabled), domain.ErrAuditDisabled)
		require.NoError(t, ValidateAuditIndexSelection(filter, 0))
	}
	require.NoError(t, ValidateAuditIndexSelection(nil, 255))
}

func TestAuditSelectionPreservesGrammarErrorPriority(t *testing.T) {
	t.Parallel()
	empty := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Audit{Audit: &commonpb.AuditCondition{
		Field:     commonpb.AuditField_AUDIT_FIELD_LOG_SEQUENCE,
		Condition: &commonpb.AuditCondition_StringPrefix{StringPrefix: "invalid"},
	}}}
	require.Equal(t, codes.InvalidArgument, status.Code(ValidateAuditIndexSelection(empty, 255)))
}
