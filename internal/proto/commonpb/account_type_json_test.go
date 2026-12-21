package commonpb

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSegmentTypeJSONRoundTrip(t *testing.T) {
	t.Parallel()

	cases := []*SegmentType{
		{Constraint: &SegmentType_Regex{Regex: "[a-z]+"}},
		{Constraint: &SegmentType_Uuid{Uuid: &UUIDConstraint{}}},
		{Constraint: &SegmentType_Uint64{Uint64: &Uint64Constraint{}}},
		{Constraint: &SegmentType_Bytes{Bytes: &BytesConstraint{}}},
	}

	for _, st := range cases {
		j := SegmentTypeToJSON(st)
		require.NotNil(t, j)

		back, err := SegmentTypeFromJSON(j)
		require.NoError(t, err)
		require.IsType(t, st.GetConstraint(), back.GetConstraint())
	}
}

func TestSegmentTypeFromJSON_Errors(t *testing.T) {
	t.Parallel()

	_, err := SegmentTypeFromJSON(&SegmentTypeJSON{Type: "regex"})
	require.Error(t, err, "regex without value must fail")

	_, err = SegmentTypeFromJSON(&SegmentTypeJSON{Type: "unknown"})
	require.Error(t, err)

	got, err := SegmentTypeFromJSON(nil)
	require.NoError(t, err)
	require.Nil(t, got)
}
