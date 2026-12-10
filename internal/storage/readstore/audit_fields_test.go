package readstore

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseAuditDisabledFields(t *testing.T) {
	t.Parallel()
	mask, err := ParseAuditDisabledFields(nil)
	require.NoError(t, err)
	require.Zero(t, mask)
	for field := AuditFieldOutcome; field <= AuditFieldIdempotencyKey; field++ {
		mask, err = ParseAuditDisabledFields([]string{AuditFieldName(field), AuditFieldName(field)})
		require.NoError(t, err)
		require.Equal(t, AuditFieldBit(field), mask)
	}
	for _, name := range []string{"seq", "sequence", "typo", ""} {
		_, err := ParseAuditDisabledFields([]string{name})
		require.ErrorContains(t, err, "unknown audit secondary index field")
	}
}
