//go:build antithesis

package oracle

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

func TestSegmentPredicates(t *testing.T) {
	t.Parallel()

	uuid := &commonpb.SegmentType{Constraint: &commonpb.SegmentType_Uuid{Uuid: &commonpb.UUIDConstraint{}}}
	digits := &commonpb.SegmentType{Constraint: &commonpb.SegmentType_Uint64{Uint64: &commonpb.Uint64Constraint{}}}
	hex := &commonpb.SegmentType{Constraint: &commonpb.SegmentType_Bytes{Bytes: &commonpb.BytesConstraint{}}}
	even := &commonpb.SegmentType{Constraint: &commonpb.SegmentType_Regex{Regex: "[0-9]*[02468]"}}

	for _, tc := range []struct {
		st    *commonpb.SegmentType
		value string
		want  bool
	}{
		{uuid, "123e4567-e89b-12d3-a456-426614174000", true},
		{uuid, "123E4567-E89B-12D3-A456-426614174000", true},
		{uuid, "123e4567e89b12d3a456426614174000", false},
		{digits, "42", true},
		{digits, "99999999999999999999999", true},
		{digits, "4a", false},
		{hex, "ab", true},
		{hex, "AB12", true},
		{hex, "abc", false},
		{even, "12", true},
		{even, "x12", false},
		{even, "13", false},
	} {
		require.Equal(t, tc.want, segmentPredicate(tc.st)(tc.value), "%s %q", segmentTypeString(tc.st), tc.value)
	}
	require.Nil(t, segmentPredicate(&commonpb.SegmentType{}))
}

// An address the constrained type refuses falls through to a looser type.
func TestSegmentTypes_ConstraintSelectsTheType(t *testing.T) {
	t.Parallel()

	add := func(name, pattern string, p commonpb.AccountTypePersistence, st map[string]*commonpb.SegmentType) *servicepb.Request {
		return &servicepb.Request{Type: &servicepb.Request_AddAccountType{AddAccountType: &servicepb.AddAccountTypeLedgerRequest{
			Ledger:      "L",
			AccountType: &commonpb.AccountType{Name: name, Pattern: pattern, Persistence: p, SegmentTypes: st},
		}}}
	}
	digits := map[string]*commonpb.SegmentType{"id": {Constraint: &commonpb.SegmentType_Uint64{Uint64: &commonpb.Uint64Constraint{}}}}

	g := mustApply(t, NewGlobalState(),
		add("num", "u:{id}", ephemeral, digits),
		add("any", "{a}:{b}", normal, nil),
	)
	ls := g.Ledger("L")
	require.Equal(t, "num", ls.MatchAddress("u:42").Name)
	require.Equal(t, "any", ls.MatchAddress("u:ab").Name)

	res := g.Apply(bulkOf(add("bad", "v:{id}", normal, map[string]*commonpb.SegmentType{"nope": digits["id"]})))
	require.False(t, res.OK)
}

// Constraint text that looks like a separator neither collides nor compares
// equal with a different map.
func TestSegmentTypes_RenderingIsUnambiguous(t *testing.T) {
	t.Parallel()

	digits := &commonpb.SegmentType{Constraint: &commonpb.SegmentType_Uint64{Uint64: &commonpb.Uint64Constraint{}}}
	one := map[string]*commonpb.SegmentType{"id": {Constraint: &commonpb.SegmentType_Regex{Regex: "a,x=uint64"}}}
	two := map[string]*commonpb.SegmentType{"id": {Constraint: &commonpb.SegmentType_Regex{Regex: "a"}}, "x": digits}

	require.NotEqual(t, RenderSegmentTypes(one), RenderSegmentTypes(two))
	require.False(t, SegmentTypesEqual(one, two))
	require.True(t, SegmentTypesEqual(two, map[string]*commonpb.SegmentType{"x": digits.CloneVT(), "id": two["id"].CloneVT()}))
}
