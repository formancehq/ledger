package oracle

import (
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/formancehq/ledger/v3/internal/domain/accounttype"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// A segment type constrains the value an account type's pattern variable
// binds. The predicates follow the SegmentType contract in common.proto:
// a custom regex matching the whole segment, an RFC 4122 UUID (8-4-4-4-12 hex,
// case-insensitive as RFC 4122 reads it), a decimal uint64, or hex-encoded
// bytes of even length.

// segmentPredicate is the constraint one SegmentType places on a bound value,
// nil when it places none.
func segmentPredicate(st *commonpb.SegmentType) func(string) bool {
	switch c := st.GetConstraint().(type) {
	case *commonpb.SegmentType_Regex:
		re, err := regexp.Compile("^(?:" + c.Regex + ")$")
		if err != nil {
			return nil
		}

		return re.MatchString
	case *commonpb.SegmentType_Uuid:
		return isUUID
	case *commonpb.SegmentType_Uint64:
		return isDecimalDigits
	case *commonpb.SegmentType_Bytes:
		return isEvenHex
	default:
		return nil
	}
}

func isHex(r rune) bool {
	return strings.ContainsRune("0123456789abcdefABCDEF", r)
}

func isUUID(s string) bool {
	groups := strings.Split(s, "-")
	if len(groups) != 5 {
		return false
	}

	for i, want := range []int{8, 4, 4, 4, 12} {
		if len(groups[i]) != want || strings.IndexFunc(groups[i], func(r rune) bool { return !isHex(r) }) >= 0 {
			return false
		}
	}

	return true
}

// isDecimalDigits accepts any non-empty run of ASCII digits, with no range
// check: the server treats "uint64" as the digit syntax only.
func isDecimalDigits(s string) bool {
	return s != "" && strings.IndexFunc(s, func(r rune) bool { return r < '0' || r > '9' }) < 0
}

func isEvenHex(s string) bool {
	return s != "" && len(s)%2 == 0 && strings.IndexFunc(s, func(r rune) bool { return !isHex(r) }) < 0
}

// constrainChart installs the model's segment predicates on a compiled chart,
// replacing whatever matcher compilation attached.
func (s *LedgerState) constrainChart(compiled []accounttype.CompiledType) {
	for i := range compiled {
		t, ok := s.types.Get(compiled[i].Original.GetName())
		if !ok {
			continue
		}

		for j := range compiled[i].Segments {
			seg := &compiled[i].Segments[j]
			seg.Matcher = nil
			if seg.Kind != accounttype.SegmentVariable {
				continue
			}
			if st, constrained := t.SegmentTypes[seg.Value]; constrained {
				seg.Matcher = segmentPredicate(st)
			}
		}
	}
}

// RenderSegmentTypes names a type's constraints variable-sorted, for
// fingerprints and diagnostics. Names and regexes are quoted, so no
// constraint text can read as a separator.
func RenderSegmentTypes(types map[string]*commonpb.SegmentType) string {
	parts := make([]string, 0, len(types))
	for _, name := range slices.Sorted(maps.Keys(types)) {
		parts = append(parts, strconv.Quote(name)+"="+segmentTypeString(types[name]))
	}

	return strings.Join(parts, ",")
}

func segmentTypeString(st *commonpb.SegmentType) string {
	switch c := st.GetConstraint().(type) {
	case *commonpb.SegmentType_Regex:
		return "regex:" + strconv.Quote(c.Regex)
	case *commonpb.SegmentType_Uuid:
		return "uuid"
	case *commonpb.SegmentType_Uint64:
		return "uint64"
	case *commonpb.SegmentType_Bytes:
		return "bytes"
	default:
		return "none"
	}
}

// SegmentTypesEqual reports whether two constraint maps declare the same
// constraint for the same variables.
func SegmentTypesEqual(a, b map[string]*commonpb.SegmentType) bool {
	return maps.EqualFunc(a, b, func(x, y *commonpb.SegmentType) bool { return x.EqualVT(y) })
}
