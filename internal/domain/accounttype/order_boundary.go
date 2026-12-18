package accounttype

import (
	"errors"
	"math"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

var (
	ErrLiveCellCountUnderflow = errors.New("account incarnation live volume count underflow")
	ErrLiveCellCountOverflow  = errors.New("account incarnation live volume count overflow")
)

// ResolveOrderBoundary applies net zero/nonzero cell transitions after one
// successful order. Only EPHEMERAL accounts close at zero live cells.
// Arithmetic errors return a saturated count and its closure decision alongside
// the error. Apply must reject errors; speculative admission may use the clamped
// underflow result when its independently gathered observations are inconsistent.
func ResolveOrderBoundary(start uint64, delta int64, persistence commonpb.AccountTypePersistence) (live uint64, closes bool, err error) {
	live = start
	if delta < 0 {
		// MinInt64 has no positive int64 counterpart.
		decrease := uint64(math.MaxInt64) + 1
		if delta > math.MinInt64 {
			decrease = uint64(-delta)
		}
		if decrease > start {
			live, err = 0, ErrLiveCellCountUnderflow
		} else {
			live -= decrease
		}
	} else if increase := uint64(delta); increase > math.MaxUint64-start {
		live, err = math.MaxUint64, ErrLiveCellCountOverflow
	} else {
		live += increase
	}

	return live, persistence == commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL && live == 0, err
}
