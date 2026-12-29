package query

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

func TestLedgerSignedBoundsOnUnsignedMetadata(t *testing.T) {
	t.Parallel()
	values := []uint64{0, 1, math.MaxInt64 - 1, math.MaxInt64, math.MaxInt64 + 1, math.MaxUint64}
	for _, test := range []struct {
		name      string
		condition *commonpb.IntCondition
		matches   []bool
	}{
		{"negative upper", &commonpb.IntCondition{Max: new(int64(-1))}, []bool{false, false, false, false, false, false}},
		{"negative lower", &commonpb.IntCondition{Min: new(int64(-1))}, []bool{true, true, true, true, true, true}},
		{"exclusive lower", &commonpb.IntCondition{Min: new(int64(0)), MinExclusive: true}, []bool{false, true, true, true, true, true}},
		{"inclusive upper", &commonpb.IntCondition{Max: new(int64(1))}, []bool{true, true, false, false, false, false}},
		{"exclusive upper", &commonpb.IntCondition{Max: new(int64(1)), MaxExclusive: true}, []bool{true, false, false, false, false, false}},
		{"signed maximum lower", &commonpb.IntCondition{Min: new(int64(math.MaxInt64))}, []bool{false, false, false, true, true, true}},
		{"beyond signed maximum", &commonpb.IntCondition{Min: new(int64(math.MaxInt64)), MinExclusive: true}, []bool{false, false, false, false, true, true}},
		{"signed maximum upper", &commonpb.IntCondition{Max: new(int64(math.MaxInt64))}, []bool{true, true, true, true, false, false}},
		{"signed maximum exclusive upper", &commonpb.IntCondition{Max: new(int64(math.MaxInt64)), MaxExclusive: true}, []bool{true, true, true, false, false, false}},
		{"empty interval", &commonpb.IntCondition{Min: new(int64(1)), Max: new(int64(0))}, []bool{false, false, false, false, false, false}},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			predicate, err := CompileLedgerFilter(&commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Field{Field: &commonpb.FieldCondition{
				Field:     &commonpb.FieldRef{Metadata: "n"},
				Condition: &commonpb.FieldCondition_IntCond{IntCond: test.condition},
			}}})
			require.NoError(t, err)
			for i, value := range values {
				info := &commonpb.LedgerInfo{Metadata: map[string]*commonpb.MetadataValue{"n": commonpb.NewUintValue(value)}}
				require.Equal(t, test.matches[i], predicate(info), "value=%d", value)
			}
		})
	}
}
