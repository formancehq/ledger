package ledger

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/uptrace/bun"

	"github.com/formancehq/go-libs/v5/pkg/query"
)

func isPartialAddress(address string) bool {
	src := strings.Split(address, ":")

	for index, segment := range src {
		if segment == "" {
			return true
		}
		if segment == "..." && index == len(src)-1 {
			return true
		}
	}

	return false
}

// jsonPathSegmentEquals returns the jsonpath predicate `$[index] == "segment"`.
//
// The result is meant to be BOUND as a query argument (never concatenated into
// SQL text). The segment is encoded as a JSON string literal, which is a valid
// jsonpath string literal (same escape grammar: \", \\, \n, \uXXXX, ...), so no
// segment content can terminate the jsonpath string or alter the predicate.
func jsonPathSegmentEquals(index int, segment string) string {
	var buf strings.Builder
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(segment); err != nil {
		// Encoding a Go string never fails.
		panic(err)
	}
	return fmt.Sprintf("$[%d] == %s", index, strings.TrimSuffix(buf.String(), "\n"))
}

// filterAccountAddress builds the predicate matching an account address filter
// value (exact or partial) against the column `key` (and `<key>_array` for
// partial addresses).
//
// The returned SQL text is entirely code-authored: it only contains column
// names, operators, `?` placeholders and integers computed by this function.
// Every user-controlled value (the exact address, or the jsonpath built from a
// segment) is returned in args and bound by the query builder. Partial-address
// segments are bound as a jsonpath value and cast with ::jsonpath, so the
// predicate stays `<key>_array @@ <jsonpath constant>` and keeps using the GIN
// index on `<key>_array`.
func filterAccountAddress(address, key string) (string, []any) {
	parts := make([]string, 0)
	args := make([]any, 0)

	if isPartialAddress(address) {
		src := strings.Split(address, ":")
		if src[len(src)-1] != "..." {
			parts = append(parts, fmt.Sprintf("jsonb_array_length(%s_array) = %d", key, len(src)))
		}

		for i, segment := range src {
			if len(segment) == 0 || segment == "..." {
				continue
			}
			parts = append(parts, fmt.Sprintf("%s_array @@ (?)::jsonpath", key))
			args = append(args, jsonPathSegmentEquals(i, segment))
		}
	} else {
		parts = append(parts, fmt.Sprintf("%s = ?", key))
		args = append(args, address)
	}

	if len(parts) == 0 {
		return "1 = 1", nil
	}

	return strings.Join(parts, " and "), args
}

// metadataOrEmpty projects an account's metadata for a filter to test, standing in
// an empty object where the join found none. An account can legitimately have no
// metadata row — none was ever written, or none as of the requested point in time —
// and metadata a filter cannot find has to read as absent rather than as unknown:
// on a NULL, a containment test is NULL instead of false and its negation is NULL
// instead of true, so every such account would be dropped from the result rather
// than selected by it.
const metadataOrEmpty = `coalesce(accounts_metadata.metadata, '{}'::jsonb) as metadata`

// collectAddressFilters visits all address filter values (without short-circuiting)
// and returns the collected addresses and whether any partial address was found.
func collectAddressFilters(q interface {
	UseFilter(string, ...func(any) bool) bool
}) ([]string, bool) {
	var addresses []string
	var needSegments bool
	q.UseFilter("address", func(value any) bool {
		switch v := value.(type) {
		case string:
			addresses = append(addresses, v)
			if isPartialAddress(v) {
				needSegments = true
			}
		default:
			// $in operator passes arrays — these are always exact addresses,
			// not partial, so we skip them (no GIN index optimization possible).
		}
		return false
	})
	return addresses, needSegments
}

// applyLateralAddressFilter conditionally pushes the address filter into a
// LATERAL join subquery when canPush is true and there are addresses to filter.
func applyLateralAddressFilter(subQuery *bun.SelectQuery, addresses []string, canPush bool) *bun.SelectQuery {
	if len(addresses) > 0 && canPush {
		// The text is code-authored; every address value is bound in args.
		where, args := buildAddressFilterForLateral(addresses)
		subQuery = subQuery.Where(where, args...)
	}
	return subQuery
}

// canPushAddressFilterToLateral checks whether it is safe to push the address
// filter into the LATERAL join by inspecting the query builder's JSON AST.
//
// The optimization is UNSAFE when:
//   - An address filter is inside a $not (at any depth): the lateral keeps
//     matching rows, but the outer WHERE negates them → 0 results.
//   - An address filter is inside a $or that also has branches without address
//     filters: the lateral excludes rows matching the non-address branch → missing results.
//
// The optimization is SAFE when:
//   - $not only wraps non-address filters (e.g. metadata)
//   - $or wraps a single item (no-op wrapper)
//   - $or branches all contain address filters
//   - Pure $and at any depth
func canPushAddressFilterToLateral(builder query.Builder) bool {
	if builder == nil {
		return true
	}
	data, err := json.Marshal(builder)
	if err != nil {
		return false
	}
	var node map[string]any
	if err := json.Unmarshal(data, &node); err != nil {
		return false
	}
	return isNodeSafeForLateral(node, false)
}

// isAddressKey returns true if the key refers to an address/account field.
func isAddressKey(key string) bool {
	return key == "address" || key == "account"
}

// isLeafOperator returns true for query leaf operators ($match, $gt, etc).
// Must match leaf operators in go-libs/v3/query/expression.go (mapMapToExpression).
func isLeafOperator(op string) bool {
	switch op {
	case "$match", "$gt", "$gte", "$lt", "$lte", "$like", "$exists", "$in":
		return true
	}
	return false
}

// nodeContainsAddressFilter checks whether a JSON AST subtree contains
// any filter on an address/account field.
func nodeContainsAddressFilter(node map[string]any) bool {
	for op, value := range node {
		switch {
		case isLeafOperator(op):
			if m, ok := value.(map[string]any); ok {
				for key := range m {
					if isAddressKey(key) {
						return true
					}
				}
			}
		case op == "$not":
			if child, ok := value.(map[string]any); ok {
				if nodeContainsAddressFilter(child) {
					return true
				}
			}
		case op == "$and" || op == "$or":
			if items, ok := value.([]any); ok {
				for _, item := range items {
					if child, ok := item.(map[string]any); ok {
						if nodeContainsAddressFilter(child) {
							return true
						}
					}
				}
			}
		}
	}
	return false
}

// isNodeSafeForLateral walks the JSON AST and checks whether pushing the
// address filter into the LATERAL join would produce correct results.
// insideNot tracks whether we are inside a $not ancestor.
func isNodeSafeForLateral(node map[string]any, insideNot bool) bool {
	for op, value := range node {
		switch {
		case isLeafOperator(op):
			// Address filter inside $not → unsafe
			if insideNot {
				if m, ok := value.(map[string]any); ok {
					for key := range m {
						if isAddressKey(key) {
							return false
						}
					}
				}
			}

		case op == "$not":
			if child, ok := value.(map[string]any); ok {
				if !isNodeSafeForLateral(child, true) {
					return false
				}
			}

		case op == "$and":
			if items, ok := value.([]any); ok {
				for _, item := range items {
					if child, ok := item.(map[string]any); ok {
						if !isNodeSafeForLateral(child, insideNot) {
							return false
						}
					}
				}
			}

		case op == "$or":
			items, ok := value.([]any)
			if !ok {
				continue
			}

			if insideNot {
				// NOT(A OR B) = NOT A AND NOT B — if any branch contains
				// an address filter, that becomes a negated address → unsafe.
				// nodeContainsAddressFilter already checks the full subtree,
				// so no further recursion is needed.
				for _, item := range items {
					if child, ok := item.(map[string]any); ok {
						if nodeContainsAddressFilter(child) {
							return false
						}
					}
				}
				continue
			}

			if len(items) > 1 {
				// $or with multiple branches: unsafe if it mixes branches
				// that contain address filters with branches that don't.
				hasAddr := false
				hasNonAddr := false
				for _, item := range items {
					if child, ok := item.(map[string]any); ok {
						if nodeContainsAddressFilter(child) {
							hasAddr = true
						} else {
							hasNonAddr = true
						}
					}
				}
				if hasAddr && hasNonAddr {
					return false
				}
			}

			// Recurse into children for nested issues
			for _, item := range items {
				if child, ok := item.(map[string]any); ok {
					if !isNodeSafeForLateral(child, insideNot) {
						return false
					}
				}
			}
		}
	}
	return true
}

// buildAddressFilterForLateral builds an OR condition of all address filters
// to push into a LATERAL join, allowing Postgres to use the GIN index on address_array.
// It returns code-authored SQL text with `?` placeholders and the bound args, in
// placeholder order.
func buildAddressFilterForLateral(addresses []string) (string, []any) {
	if len(addresses) == 1 {
		return filterAccountAddress(addresses[0], "address")
	}
	conditions := make([]string, len(addresses))
	args := make([]any, 0)
	for i, addr := range addresses {
		condition, conditionArgs := filterAccountAddress(addr, "address")
		conditions[i] = "(" + condition + ")"
		args = append(args, conditionArgs...)
	}
	return strings.Join(conditions, " OR "), args
}

func explodeAddress(address string) map[string]any {
	parts := strings.Split(address, ":")
	ret := make(map[string]any, len(parts)+1)
	for i, part := range parts {
		ret[fmt.Sprint(i)] = part
	}
	ret[fmt.Sprint(len(parts))] = nil

	return ret
}
