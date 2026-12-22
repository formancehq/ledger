package indexes

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestIndexPublicNamesRoundTripWithoutChangingCanonicalIdentity(t *testing.T) {
	t.Parallel()

	tests := map[string]string{
		"transaction:timestamp":             "tx_builtin:TX_BUILTIN_INDEX_TIMESTAMP",
		"transaction:reference":             "tx_builtin:TX_BUILTIN_INDEX_REFERENCE",
		"account:asset":                     "account_builtin:ACCT_BUILTIN_INDEX_ASSET",
		"log:date":                          "log_builtin:LOG_BUILTIN_INDEX_DATE",
		"audit:timestamp":                   "audit:timestamp",
		"account:metadata:external:id":      "metadata:TARGET_TYPE_ACCOUNT:external:id",
		"transaction:metadata:form/clé:%2F": "metadata:TARGET_TYPE_TRANSACTION:form/clé:%2F",
	}
	for name, canonical := range tests {
		id, err := ParseName(name)
		require.NoError(t, err, name)
		require.Equal(t, name, Name(id))
		require.Equal(t, canonical, Canonical(id))
		legacy, err := ParseName(canonical)
		require.NoError(t, err, canonical)
		require.True(t, Equal(id, legacy))
	}
}

func TestParseNameRejectsUnknownNamesAndMissingMetadataKeys(t *testing.T) {
	t.Parallel()

	for _, name := range []string{"account:timestamp", "transaction:timestamp:extra", "transaction:metadata", "account:metadata:", "audit:seq"} {
		_, err := ParseName(name)
		require.ErrorIs(t, err, ErrInvalidCanonical, name)
	}
}
