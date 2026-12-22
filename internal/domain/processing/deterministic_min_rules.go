// +gobra

package processing

// ShouldReplaceMinOffender decides whether candidate replaces currentMin when
// scanning offending map keys in arbitrary iteration order. Always picking the
// lexicographically smallest key guarantees cross-node determinism (Invariant #2).
//
//nolint:godot // Gobra contract block cannot end with a period.
/*@
pure
decreases
ensures !hasCurrent ==> res
ensures hasCurrent ==> res == (candidate < currentMin)
@*/
func ShouldReplaceMinOffender(hasCurrent bool, candidate, currentMin string) (res bool) {
	return !hasCurrent || candidate < currentMin
}
