package accounttype

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

func TestValidateAdditionPreservesErrorPrecedenceAndChart(t *testing.T) {
	t.Parallel()
	existing := &commonpb.AccountType{Name: "pool", Pattern: "pool:{id}"}
	chart := map[string]*commonpb.AccountType{"pool": existing}
	malformed := &commonpb.AccountType{Name: "pool", Pattern: "pool:{"}
	require.IsType(t, &domain.ErrInvalidPattern{}, ValidateAddition(chart, malformed))
	duplicate := &commonpb.AccountType{Name: "pool", Pattern: "pool:{id}", Persistence: commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL}
	require.IsType(t, &domain.ErrAccountTypeAlreadyExists{}, ValidateAddition(chart, duplicate))
	require.Same(t, existing, chart["pool"])
	require.IsType(t, &domain.ErrAccountTypeConflict{}, ValidateAddition(chart, &commonpb.AccountType{Name: "conflict", Pattern: "pool:{other}"}))
	require.NoError(t, ValidateAddition(chart, &commonpb.AccountType{Name: "other", Pattern: "other:{id}"}))
	require.Len(t, chart, 1)
}
