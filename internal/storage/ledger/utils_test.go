package ledger

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/formancehq/go-libs/v5/pkg/query"
)

func TestCanPushAddressFilterToLateral(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		builder  query.Builder
		expected bool
	}{
		{
			name:     "nil builder",
			builder:  nil,
			expected: true,
		},
		{
			name:     "simple $match on address",
			builder:  query.Match("address", "users:"),
			expected: true,
		},
		{
			name:     "simple $match on account alias",
			builder:  query.Match("account", "users:"),
			expected: true,
		},
		{
			name:     "$and with address and metadata",
			builder:  query.And(query.Match("address", "users:"), query.Match("metadata[category]", "premium")),
			expected: true,
		},
		{
			name:     "$not with address - unsafe",
			builder:  query.Not(query.Match("address", "users:")),
			expected: false,
		},
		{
			name:     "$not with metadata only - safe",
			builder:  query.Not(query.Match("metadata[x]", "y")),
			expected: true,
		},
		{
			name:     "$or with two addresses - safe (all branches have address)",
			builder:  query.Or(query.Match("address", "users:"), query.Match("address", "world")),
			expected: true,
		},
		{
			name:     "$or single item - safe (no-op wrapper)",
			builder:  query.Or(query.Match("address", "users:")),
			expected: true,
		},
		{
			name:     "$or with address and balance - unsafe (mixed)",
			builder:  query.Or(query.Match("address", "users:"), query.Lte("balance[USD]", 0)),
			expected: false,
		},
		{
			name:     "$and with address and $not on metadata - safe (production case)",
			builder:  query.And(query.And(query.Or(query.Match("account", "xxx:")), query.Not(query.Match("metadata[wallet_transaction_method]", "hold_settlement")))),
			expected: true,
		},
		{
			name:     "$and with address and $not on address - unsafe",
			builder:  query.And(query.Match("address", "users:"), query.Not(query.Match("address", "world"))),
			expected: false,
		},
		{
			name:     "nested $not on metadata inside $and - safe",
			builder:  query.And(query.Match("address", "users:"), query.Not(query.Match("metadata[x]", "y"))),
			expected: true,
		},
		{
			name:     "nested $or on metadata inside $and - safe (no address in $or)",
			builder:  query.And(query.Match("address", "users:"), query.Or(query.Match("metadata[x]", "y"), query.Match("metadata[z]", "w"))),
			expected: true,
		},
		{
			name:     "$not wrapping $or with address - unsafe",
			builder:  query.Not(query.Or(query.Match("address", "a:"), query.Match("address", "b:"))),
			expected: false,
		},
		{
			name:     "$not wrapping $and with address - unsafe",
			builder:  query.Not(query.And(query.Match("address", "a:"), query.Match("metadata[x]", "y"))),
			expected: false,
		},
		{
			name:     "$not wrapping $or without address - safe",
			builder:  query.Not(query.Or(query.Match("metadata[x]", "y"), query.Match("metadata[z]", "w"))),
			expected: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			result := canPushAddressFilterToLateral(tc.builder)
			assert.Equal(t, tc.expected, result)
		})
	}
}

func TestBuildAddressFilterForLateral(t *testing.T) {
	t.Parallel()

	t.Run("single exact address", func(t *testing.T) {
		t.Parallel()
		result, args := buildAddressFilterForLateral([]string{"world"})
		assert.Equal(t, "address = ?", result)
		assert.Equal(t, []any{"world"}, args)
	})

	t.Run("single partial address", func(t *testing.T) {
		t.Parallel()
		result, args := buildAddressFilterForLateral([]string{"users:"})
		assert.Contains(t, result, "address_array @@")
		assert.Equal(t, []any{`$[0] == "users"`}, args)
	})

	t.Run("single partial address with fixed segment", func(t *testing.T) {
		t.Parallel()
		result, args := buildAddressFilterForLateral([]string{"system:cashier:"})
		assert.Equal(t, `jsonb_array_length(address_array) = 3 and address_array @@ (?)::jsonpath and address_array @@ (?)::jsonpath`, result)
		assert.Equal(t, []any{`$[0] == "system"`, `$[1] == "cashier"`}, args)
	})

	t.Run("multiple addresses joined with OR", func(t *testing.T) {
		t.Parallel()
		result, args := buildAddressFilterForLateral([]string{"world", "users:"})
		assert.Equal(t, "(address = ?) OR (jsonb_array_length(address_array) = 2 and address_array @@ (?)::jsonpath)", result)
		assert.Equal(t, []any{"world", `$[0] == "users"`}, args)
	})
}

func TestCollectAddressFilters(t *testing.T) {
	t.Parallel()

	t.Run("no address filter", func(t *testing.T) {
		t.Parallel()
		mock := &mockUseFilter{filters: map[string][]any{}}
		addresses, needSegments := collectAddressFilters(mock)
		assert.Empty(t, addresses)
		assert.False(t, needSegments)
	})

	t.Run("single exact address", func(t *testing.T) {
		t.Parallel()
		mock := &mockUseFilter{filters: map[string][]any{
			"address": {"world"},
		}}
		addresses, needSegments := collectAddressFilters(mock)
		require.Len(t, addresses, 1)
		assert.Equal(t, "world", addresses[0])
		assert.False(t, needSegments)
	})

	t.Run("single partial address", func(t *testing.T) {
		t.Parallel()
		mock := &mockUseFilter{filters: map[string][]any{
			"address": {"users:"},
		}}
		addresses, needSegments := collectAddressFilters(mock)
		require.Len(t, addresses, 1)
		assert.Equal(t, "users:", addresses[0])
		assert.True(t, needSegments)
	})

	t.Run("mixed exact and partial addresses", func(t *testing.T) {
		t.Parallel()
		mock := &mockUseFilter{filters: map[string][]any{
			"address": {"world", "users:"},
		}}
		addresses, needSegments := collectAddressFilters(mock)
		require.Len(t, addresses, 2)
		assert.Equal(t, "world", addresses[0])
		assert.Equal(t, "users:", addresses[1])
		assert.True(t, needSegments)
	})
}

// assertCodeAuthoredSQL checks that a predicate holds one `?` per bound
// argument and none of the user-controlled value (STRIX-244).
func assertCodeAuthoredSQL(t *testing.T, sql string, args []any, userValue string) {
	t.Helper()
	assert.Equal(t, len(args), strings.Count(sql, "?"), "one placeholder per argument in %q", sql)
	assert.NotContains(t, sql, "'", "no string literal may be written into the SQL text")
	if userValue != "" {
		assert.NotContains(t, sql, userValue)
	}
}

func TestJSONPathSegmentEquals(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		input    string
		expected string
	}{
		{"plain segment", "foo", `$[1] == "foo"`},
		{"double quote", `fo"o`, `$[1] == "fo\"o"`},
		{"backslash", `fo\o`, `$[1] == "fo\\o"`},
		{"backslash then double quote", `\""`, `$[1] == "\\\"\""`},
		{"single quote is not SQL-escaped (value is bound)", "fo'o", `$[1] == "fo'o"`},
		{"html characters are kept", "<a&b>", `$[1] == "<a&b>"`},
		{"control character", "a\nb", `$[1] == "a\nb"`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.expected, jsonPathSegmentEquals(1, tc.input))
		})
	}
}

func TestFilterAccountAddress_NormalCases(t *testing.T) {
	t.Parallel()

	t.Run("exact address produces equality condition", func(t *testing.T) {
		t.Parallel()
		result, args := filterAccountAddress("world", "address")
		assert.Equal(t, "address = ?", result)
		assert.Equal(t, []any{"world"}, args)
	})

	t.Run("two-segment exact address", func(t *testing.T) {
		t.Parallel()
		result, args := filterAccountAddress("users:alice", "address")
		assert.Equal(t, "address = ?", result)
		assert.Equal(t, []any{"users:alice"}, args)
	})

	t.Run("partial address with trailing colon matches one level deeper", func(t *testing.T) {
		t.Parallel()
		// "users:" means exactly 2 segments with "users" at position 0
		result, args := filterAccountAddress("users:", "address")
		assert.Equal(t, `jsonb_array_length(address_array) = 2 and address_array @@ (?)::jsonpath`, result)
		assert.Equal(t, []any{`$[0] == "users"`}, args)
	})

	t.Run("partial address with two fixed segments", func(t *testing.T) {
		t.Parallel()
		result, args := filterAccountAddress("users:alice:", "address")
		assert.Contains(t, result, "jsonb_array_length(address_array) = 3")
		assert.Equal(t, []any{`$[0] == "users"`, `$[1] == "alice"`}, args)
	})

	t.Run("wildcard suffix matches the whole subtree", func(t *testing.T) {
		t.Parallel()
		// "users:..." means "users" at position 0 with any number of segments
		result, args := filterAccountAddress("users:...", "address")
		assert.Equal(t, `address_array @@ (?)::jsonpath`, result)
		assert.Equal(t, []any{`$[0] == "users"`}, args)
		assert.NotContains(t, result, "jsonb_array_length")
	})

	t.Run("only empty segments has no bound value", func(t *testing.T) {
		t.Parallel()
		result, args := filterAccountAddress("::", "address")
		assert.Equal(t, `jsonb_array_length(address_array) = 3`, result)
		assert.Empty(t, args)
	})

	t.Run("key prefix is applied correctly", func(t *testing.T) {
		t.Parallel()
		result, args := filterAccountAddress("world", "destination")
		assert.Equal(t, "destination = ?", result)
		assert.Equal(t, []any{"world"}, args)
	})
}

func TestFilterAccountAddressOnTransactions_NormalCases(t *testing.T) {
	t.Parallel()

	t.Run("exact address source only", func(t *testing.T) {
		t.Parallel()
		result, args := filterAccountAddressOnTransactions("world", true, false)
		assert.Equal(t, `sources @> ?`, result)
		assert.Equal(t, []any{`["world"]`}, args)
	})

	t.Run("exact address destination only", func(t *testing.T) {
		t.Parallel()
		result, args := filterAccountAddressOnTransactions("world", false, true)
		assert.Equal(t, `destinations @> ?`, result)
		assert.Equal(t, []any{`["world"]`}, args)
	})

	t.Run("exact address source and destination joined with or", func(t *testing.T) {
		t.Parallel()
		result, args := filterAccountAddressOnTransactions("world", true, true)
		assert.Equal(t, `sources @> ? or destinations @> ?`, result)
		assert.Equal(t, []any{`["world"]`, `["world"]`}, args)
	})

	t.Run("partial address uses array containment", func(t *testing.T) {
		t.Parallel()
		result, args := filterAccountAddressOnTransactions("users:", true, false)
		assert.Equal(t, "sources_arrays @> ?", result)
		assert.Equal(t, []any{`[{"0":"users","2":null}]`}, args)
	})
}

// TestFilterAccountAddress_SQLInjection checks that hostile address values never
// reach the SQL text: they are only returned as bound arguments (STRIX-244).
func TestFilterAccountAddress_SQLInjection(t *testing.T) {
	t.Parallel()

	payloads := []string{
		"it's:me",
		"doesnt_exist' OR '1'='1",
		"x?0", "x?", "x?1", `x\?`, "x?TableAlias",
		`users:"admin":`, `users:\foo:`, "users:it's:", "users:?0:", "users:x?1:...",
		"a--b", "a/*b*/", "a;b", "a(b)",
	}
	for _, payload := range payloads {
		t.Run(payload, func(t *testing.T) {
			t.Parallel()
			result, args := filterAccountAddress(payload, "address")
			assertCodeAuthoredSQL(t, result, args, payload)
			assert.NotContains(t, result, "--")
			assert.NotContains(t, result, "/*")
			assert.NotContains(t, result, ";")
		})
	}

	t.Run("exact address value is bound verbatim", func(t *testing.T) {
		t.Parallel()
		_, args := filterAccountAddress("doesnt_exist' OR '1'='1", "address")
		assert.Equal(t, []any{"doesnt_exist' OR '1'='1"}, args)
	})
}

func TestFilterAccountAddressOnTransactions_SQLInjection(t *testing.T) {
	t.Parallel()

	payloads := []string{
		"it's", "world' OR '1'='1", "users:it's:", "users:x' OR '1'='1:",
		"x?0", "x?", "users:?1:", "users:...", "a--b;c/*d*/",
	}
	for _, payload := range payloads {
		for _, sides := range [][2]bool{{true, false}, {false, true}, {true, true}} {
			t.Run(fmt.Sprintf("%s/%v", payload, sides), func(t *testing.T) {
				t.Parallel()
				result, args := filterAccountAddressOnTransactions(payload, sides[0], sides[1])
				assertCodeAuthoredSQL(t, result, args, payload)
			})
		}
	}
}

// mockUseFilter implements the interface expected by collectAddressFilters.
// It simulates RepositoryHandlerBuildContext.UseFilter behavior:
// iterates all values for the given key and calls each matcher.
type mockUseFilter struct {
	filters map[string][]any
}

func (m *mockUseFilter) UseFilter(key string, matchers ...func(any) bool) bool {
	values, ok := m.filters[key]
	if !ok {
		return false
	}
	if len(matchers) == 0 {
		return true
	}
	for _, value := range values {
		allMatch := true
		for _, matcher := range matchers {
			if !matcher(value) {
				allMatch = false
				break
			}
		}
		if allMatch {
			return true
		}
	}
	return false
}
