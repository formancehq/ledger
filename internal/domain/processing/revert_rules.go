// +gobra

package processing

// RevertEligibilityStatus classifies whether a target transaction can be reverted.
type RevertEligibilityStatus uint8

const (
	// RevertStatusEligible allows the revert to proceed.
	RevertStatusEligible RevertEligibilityStatus = 0
	// RevertStatusNotFound rejects reverting a transaction ID >= nextTxID.
	RevertStatusNotFound RevertEligibilityStatus = 1
	// RevertStatusAlreadyReverted rejects a second revert of the same transaction.
	RevertStatusAlreadyReverted RevertEligibilityStatus = 2
)

/*@
ghost
pure
decreases
func maxRevertSliceLen() int {
	return 9223372036854775806
}
@*/

// RevertTargetExists reports whether txID has been allocated (txID < nextTxID).
//
//nolint:godot // Gobra contract block cannot end with a period.
/*@
pure
decreases
ensures res == (txID < nextTxID)
@*/
func RevertTargetExists(txID, nextTxID uint64) (res bool) {
	return txID < nextTxID
}

// EvaluateRevertTargetBounds checks existence and double-revert guards before
// loading the transaction state.
//
//nolint:godot // Gobra contract block cannot end with a period.
/*@
decreases
ensures !RevertTargetExists(txID, nextTxID) ==> status == RevertStatusNotFound
ensures (RevertTargetExists(txID, nextTxID) && alreadyReverted) ==> status == RevertStatusAlreadyReverted
ensures (RevertTargetExists(txID, nextTxID) && !alreadyReverted) ==> status == RevertStatusEligible
ensures status == RevertStatusEligible ==> (txID < nextTxID && !alreadyReverted)
@*/
func EvaluateRevertTargetBounds(txID, nextTxID uint64, alreadyReverted bool) (status RevertEligibilityStatus) {
	if !RevertTargetExists(txID, nextTxID) {
		return RevertStatusNotFound
	}

	if alreadyReverted {
		return RevertStatusAlreadyReverted
	}

	return RevertStatusEligible
}

// RevertPostingTargetIndex maps original posting index i in [0, total) to its
// RC.7 reverse-order compensating index (total - 1 - i). Reversing the order
// ensures funds from a chain's destination reach intermediate accounts before
// those intermediate accounts are debited.
//
//nolint:godot // Gobra contract block cannot end with a period.
/*@
pure
decreases
requires 0 < total && total <= maxRevertSliceLen()
requires 0 <= i && i < total
ensures 0 <= idx && idx < total
ensures idx == total - 1 - i
@*/
func RevertPostingTargetIndex(total, i int) (idx int) {
	return total - 1 - i
}
