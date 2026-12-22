// +gobra

package seqcheck

// Self-contained max constants so Gobra verifies this file without stdlib stubs.
const (
	MaxSequenceUint64 uint64 = 18446744073709551615
	MaxSequenceUint32 uint32 = 4294967295
)

// CheckedNextSequenceValue advances a monotonic uint64 sequence counter by one
// without allowing modular wraparound to zero. Returns (0, false) when current
// has reached math.MaxUint64.
//
//nolint:godot // Gobra contract block cannot end with a period.
/*@
decreases
requires 0 <= current && current <= MaxSequenceUint64
ensures current == MaxSequenceUint64 ==> !ok && next == 0
ensures current < MaxSequenceUint64 ==> ok && next == current+1 && next > current && next != 0 && next <= MaxSequenceUint64
@*/
func CheckedNextSequenceValue(current uint64) (next uint64, ok bool) {
	if current == MaxSequenceUint64 {
		return 0, false
	}

	return current + 1, true
}

// CheckedNextLedgerIDValue advances a monotonic uint32 ledger ID counter by one
// without allowing modular wraparound to zero. Returns (0, false) when current
// has reached math.MaxUint32.
//
//nolint:godot // Gobra contract block cannot end with a period.
/*@
decreases
requires 0 <= current && current <= MaxSequenceUint32
ensures current == MaxSequenceUint32 ==> !ok && next == 0
ensures current < MaxSequenceUint32 ==> ok && next == current+1 && next > current && next != 0 && next <= MaxSequenceUint32
@*/
func CheckedNextLedgerIDValue(current uint32) (next uint32, ok bool) {
	if current == MaxSequenceUint32 {
		return 0, false
	}

	return current + 1, true
}
