// +gobra

package processing

// maxPostingUint64 is math.MaxUint64 as a self-contained constant so Gobra
// verifies this file directly without external stdlib stubs.
const maxPostingUint64 uint64 = 18446744073709551615

// PostingStatus classifies the outcome of evaluating a single posting's
// balance and uint256 overflow checks.
type PostingStatus uint8

const (
	// PostingStatusOK indicates the posting satisfied balance and overflow
	// checks and produced the updated source output and destination input.
	PostingStatusOK PostingStatus = 0
	// PostingStatusInsufficientFunds indicates the source account lacked
	// sufficient balance (or output+amount overflowed during the balance check).
	PostingStatusInsufficientFunds PostingStatus = 1
	// PostingStatusSourceOverflow indicates source output + amount overflowed uint256.
	PostingStatusSourceOverflow PostingStatus = 2
	// PostingStatusDestOverflow indicates destination input + amount overflowed uint256.
	PostingStatusDestOverflow PostingStatus = 3
)

/*@
// Mathematical helpers for 256-bit unsigned integers represented as 4 little-endian
// uint64 limbs (matching github.com/holiman/uint256.Int's [4]uint64 layout).

ghost
pure
decreases
func radix64() integer {
	return 18446744073709551616
}

ghost
pure
decreases
func validLimb(x uint64) bool {
	return 0 <= x && x <= maxPostingUint64
}

ghost
pure
decreases
func validUint256(w [4]uint64) bool {
	return validLimb(w[0]) && validLimb(w[1]) && validLimb(w[2]) && validLimb(w[3])
}

ghost
pure
decreases
func val256(w [4]uint64) integer {
	return integer(w[0]) +
		radix64()*(integer(w[1])+radix64()*(integer(w[2])+radix64()*integer(w[3])))
}

ghost
pure
decreases
func twoPow256() integer {
	return radix64() * radix64() * radix64() * radix64()
}
@*/

// addLimbChecked adds two uint64 limbs without overflowing uint64, returning
// (a+b) mod 2^64 and carry in {0, 1}.
//
//nolint:godot // Gobra contract block cannot end with a period.
/*@
decreases
requires validLimb(a) && validLimb(b)
ensures validLimb(sum)
ensures carry == 0 || carry == 1
ensures integer(a) + integer(b) == integer(sum) + integer(carry)*radix64()
@*/
func addLimbChecked(a, b uint64) (sum, carry uint64) {
	if a > maxPostingUint64-b {
		return (a - (maxPostingUint64 - b)) - 1, 1
	}

	return a + b, 0
}

// addLimbWithCarry adds a + b + carryIn (where carryIn is 0 or 1) without
// overflowing uint64, returning the low 64-bit limb and carryOut in {0, 1}.
//
//nolint:godot // Gobra contract block cannot end with a period.
/*@
decreases
requires validLimb(a) && validLimb(b)
requires carryIn == 0 || carryIn == 1
ensures validLimb(sum)
ensures carryOut == 0 || carryOut == 1
ensures integer(a) + integer(b) + integer(carryIn) == integer(sum) + integer(carryOut)*radix64()
@*/
func addLimbWithCarry(a, b, carryIn uint64) (sum, carryOut uint64) {
	s1, c1 := addLimbChecked(a, b)
	if carryIn == 0 {
		return s1, c1
	}

	if s1 == maxPostingUint64 {
		return 0, 1
	}

	return s1 + 1, c1
}

// addUint256MultiLimb adds two 256-bit integers when at least one upper limb is
// non-zero. Kept separate so AddUint256Checked stays within Go's inline budget
// for the common 64-bit fast path.
//
//nolint:godot // Gobra contract block cannot end with a period.
/*@
decreases
requires validUint256(a) && validUint256(b)
ensures validUint256(sum)
ensures overflow ==> val256(a)+val256(b) == val256(sum)+twoPow256()
ensures !overflow ==> val256(a)+val256(b) == val256(sum)
ensures overflow == (val256(a)+val256(b) >= twoPow256())
@*/
func addUint256MultiLimb(a, b [4]uint64) (sum [4]uint64, overflow bool) {
	var c uint64
	sum[0], c = addLimbChecked(a[0], b[0])
	sum[1], c = addLimbWithCarry(a[1], b[1], c)
	sum[2], c = addLimbWithCarry(a[2], b[2], c)
	sum[3], c = addLimbWithCarry(a[3], b[3], c)

	return sum, c != 0
}

// AddUint256Checked adds two little-endian 256-bit unsigned integers and
// reports whether the sum overflowed 2^256.
//
//nolint:godot // Gobra contract block cannot end with a period.
/*@
decreases
requires validUint256(a) && validUint256(b)
ensures validUint256(sum)
ensures overflow ==> val256(a)+val256(b) == val256(sum)+twoPow256()
ensures !overflow ==> val256(a)+val256(b) == val256(sum)
ensures overflow == (val256(a)+val256(b) >= twoPow256())
@*/
func AddUint256Checked(a, b [4]uint64) (sum [4]uint64, overflow bool) {
	// Fast path for the common 64-bit balance/amount range (upper limbs zero).
	if a[1] == 0 && b[1] == 0 && a[2] == 0 && b[2] == 0 && a[3] == 0 && b[3] == 0 {
		sum[0], sum[1] = addLimbChecked(a[0], b[0])

		return sum, false
	}

	return addUint256MultiLimb(a, b)
}

// LtUint256 reports whether a < b for two little-endian 256-bit unsigned
// integers.
//
//nolint:godot // Gobra contract block cannot end with a period.
/*@
decreases
requires validUint256(a) && validUint256(b)
ensures res == (val256(a) < val256(b))
@*/
func LtUint256(a, b [4]uint64) (res bool) {
	if a[3] != b[3] {
		return a[3] < b[3]
	}

	if a[2] != b[2] {
		return a[2] < b[2]
	}

	if a[1] != b[1] {
		return a[1] < b[1]
	}

	return a[0] < b[0]
}

// EvaluateSourceDebit validates source funds (unless skipBalanceCheck or
// isWorld) and computes source Output + amount without overflowing uint256.
//
//nolint:godot // Gobra contract block cannot end with a period.
/*@
decreases
requires validUint256(srcInput) && validUint256(srcOutput) && validUint256(amount)
ensures validUint256(newSrcOutput)
ensures status == PostingStatusOK ==> val256(newSrcOutput) == val256(srcOutput)+val256(amount)
ensures (status == PostingStatusOK && !skipBalanceCheck && !isWorld) ==>
	val256(newSrcOutput) <= val256(srcInput)
ensures (!skipBalanceCheck && !isWorld && (val256(srcOutput)+val256(amount) >= twoPow256() || val256(srcInput) < val256(srcOutput)+val256(amount))) ==>
	status == PostingStatusInsufficientFunds
ensures ((skipBalanceCheck || isWorld) && val256(srcOutput)+val256(amount) >= twoPow256()) ==>
	status == PostingStatusSourceOverflow
ensures ((skipBalanceCheck || isWorld || val256(srcOutput)+val256(amount) <= val256(srcInput)) && val256(srcOutput)+val256(amount) < twoPow256()) ==>
	status == PostingStatusOK
ensures status != PostingStatusOK ==> newSrcOutput == srcOutput
@*/
func EvaluateSourceDebit(
	srcInput, srcOutput, amount [4]uint64,
	skipBalanceCheck, isWorld bool,
) (newSrcOutput [4]uint64, status PostingStatus) {
	candidateSrcOutput, srcOverflow := AddUint256Checked(srcOutput, amount)

	if !skipBalanceCheck && !isWorld {
		if srcOverflow || LtUint256(srcInput, candidateSrcOutput) {
			return srcOutput, PostingStatusInsufficientFunds
		}
	}

	if srcOverflow {
		return srcOutput, PostingStatusSourceOverflow
	}

	return candidateSrcOutput, PostingStatusOK
}

// EvaluateDestCredit computes destination Input + amount without overflowing uint256.
//
//nolint:godot // Gobra contract block cannot end with a period.
/*@
decreases
requires validUint256(dstInput) && validUint256(amount)
ensures validUint256(newDstInput)
ensures status == PostingStatusOK ==> val256(newDstInput) == val256(dstInput)+val256(amount)
ensures (val256(dstInput)+val256(amount) >= twoPow256()) ==> status == PostingStatusDestOverflow
ensures (val256(dstInput)+val256(amount) < twoPow256()) ==> status == PostingStatusOK
ensures status != PostingStatusOK ==> newDstInput == dstInput
@*/
func EvaluateDestCredit(
	dstInput, amount [4]uint64,
) (newDstInput [4]uint64, status PostingStatus) {
	candidateDstInput, dstOverflow := AddUint256Checked(dstInput, amount)
	if dstOverflow {
		return dstInput, PostingStatusDestOverflow
	}

	return candidateDstInput, PostingStatusOK
}
