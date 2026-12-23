package domain_test

import (
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

func BenchmarkPreparedQueryJSONAdmission(b *testing.B) {
	for _, width := range []int{1, 16, 128} {
		b.Run(strconv.Itoa(width), func(b *testing.B) {
			filters := make([]*commonpb.QueryFilter, width)
			for i := range filters {
				filters[i] = &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Address{Address: &commonpb.AddressMatch{
					Match: &commonpb.AddressMatch_HardcodedExact{HardcodedExact: "users:" + strconv.Itoa(i)},
				}}}
			}
			filter := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_And{And: &commonpb.AndFilter{Filters: filters}}}
			encoded, err := filter.MarshalJSON()
			if err != nil {
				b.Fatal(err)
			}
			b.SetBytes(int64(len(encoded)))
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if err := domain.ValidateFilterAdmissionShape(filter, commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// Keep this test serial: Benchmark measures process-wide allocation bytes.
func TestPreparedQueryJSONAdmissionNestedLiteralMemory(t *testing.T) {
	const literalBytes = 1 << 20
	filter := nestedPreparedQueryLiteral(90, literalBytes)
	result := testing.Benchmark(func(b *testing.B) {
		for b.Loop() {
			if err := domain.ValidateFilterAdmissionShape(filter, commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS); err != nil {
				b.Fatal(err)
			}
		}
	})
	require.Positive(t, result.N, "admission benchmark must execute")
	// Allow ample room for the encoder, decoder and protobuf copy, but not a
	// complete descendant JSON copy at every one of the 90 ancestor nodes.
	require.Less(t, result.AllocedBytesPerOp(), int64(64*literalBytes))
}

func BenchmarkPreparedQueryJSONAdmissionNestedLiteral(b *testing.B) {
	for _, depth := range []int{0, 90} {
		b.Run(strconv.Itoa(depth), func(b *testing.B) {
			const literalBytes = 32 << 20
			filter := nestedPreparedQueryLiteral(depth, literalBytes)
			b.SetBytes(literalBytes)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if err := domain.ValidateFilterAdmissionShape(filter, commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func nestedPreparedQueryLiteral(depth, size int) *commonpb.QueryFilter {
	filter := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Reference{Reference: &commonpb.ReferenceCondition{
		Cond: &commonpb.StringCondition{Value: &commonpb.StringCondition_Hardcoded{Hardcoded: strings.Repeat("x", size)}},
	}}}
	for range depth {
		filter = &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_And{And: &commonpb.AndFilter{Filters: []*commonpb.QueryFilter{filter}}}}
	}

	return filter
}
