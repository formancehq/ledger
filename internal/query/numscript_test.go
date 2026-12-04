package query_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/query"
)

// TestReadNumscript_SelectorResolution pins the documented version-resolution
// table: a full semver is an exact key lookup, a partial selects the highest
// matching stored version, and a selector that is not in canonical form
// resolves nothing even when it parses to the value of a stored version.
func TestReadNumscript_SelectorResolution(t *testing.T) {
	t.Parallel()

	const (
		ledgerName = "ledger0"
		name       = "ns0"
	)

	store := newTestStore(t)
	attrs := attributes.New()

	batch := store.OpenWriteSession()
	for _, v := range []string{"1.0.0", "1.2.0", "1.2.3"} {
		_, err := attrs.NumscriptContent.Set(batch, domain.NumscriptEntryKey{LedgerName: ledgerName, Name: name, Version: v}.Bytes(),
			&commonpb.NumscriptInfo{Name: name, Version: v, Content: "send [USD 1] (source = @world destination = @a)"})
		require.NoError(t, err)
	}
	_, err := attrs.NumscriptVersion.Set(batch, domain.NumscriptVersionKey{LedgerName: ledgerName, Name: name}.Bytes(),
		&commonpb.NumscriptVersionValue{Version: "1.2.3"})
	require.NoError(t, err)
	require.NoError(t, batch.Commit())

	read := func(t *testing.T, selector string) *commonpb.NumscriptInfo {
		t.Helper()

		handle, err := store.NewReadHandle()
		require.NoError(t, err)
		t.Cleanup(func() { _ = handle.Close() })

		info, err := query.ReadNumscript(attrs.NumscriptVersion, attrs.NumscriptContent, handle, ledgerName, name, selector)
		require.NoError(t, err)

		return info
	}

	for selector, want := range map[string]string{
		"":       "1.2.3",
		"latest": "1.2.3",
		"1.0.0":  "1.0.0",
		"1.2.0":  "1.2.0",
		"1.2":    "1.2.3",
		"1.0":    "1.0.0",
		"1":      "1.2.3",
	} {
		t.Run("resolves "+selector, func(t *testing.T) {
			t.Parallel()

			info := read(t, selector)
			require.NotNil(t, info)
			require.Equal(t, want, info.GetVersion())
		})
	}

	for _, selector := range []string{
		"1.1.0",
		"2",
		"01.0.0",
		"1.00.0",
		"1.0.00",
		"01.2.3",
		"01",
		"1.02",
		"01.2",
		"+1.0.0",
	} {
		t.Run("does not resolve "+selector, func(t *testing.T) {
			t.Parallel()

			require.Nil(t, read(t, selector))
		})
	}
}
