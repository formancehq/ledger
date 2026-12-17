package attributes

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
)

// The journal must never copy unrelated writes accumulated by earlier operations.
func TestOperationJournalWorkIsIndependentOfEarlierWrites(t *testing.T) {
	t.Parallel()
	for _, earlier := range []int{1, 100, 10000} {
		t.Run(strconv.Itoa(earlier), func(t *testing.T) {
			t.Parallel()
			derived := NewDerivedKeyStore[testKey, string](newTestKeyStore())
			for i := range earlier {
				derived.Put(testKey{name: strconv.Itoa(i)}, "earlier")
			}
			derived.BeginOperation()
			key := testKey{name: "current"}
			derived.Put(key, "new")
			values, deletions := derived.OperationOverlay()
			require.Equal(t, map[testKey]string{key: "new"}, values)
			require.Empty(t, deletions)
			require.Len(t, derived.operationPrevious, 1)
			require.Len(t, derived.DirtyValues(), earlier+1)
		})
	}
}

func BenchmarkOperationJournalWithEarlierWrites(b *testing.B) {
	for _, earlier := range []int{1, 100, 10000} {
		b.Run(strconv.Itoa(earlier), func(b *testing.B) {
			derived := NewDerivedKeyStore[testKey, string](newTestKeyStore())
			for i := range earlier {
				derived.Put(testKey{name: strconv.Itoa(i)}, "earlier")
			}
			key := testKey{name: "current"}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				derived.BeginOperation()
				derived.Put(key, "new")
				values, _ := derived.OperationOverlay()
				if len(values) != 1 {
					b.Fatal("operation journal included unrelated earlier writes")
				}
			}
		})
	}
}
