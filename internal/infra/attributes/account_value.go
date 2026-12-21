package attributes

import "github.com/formancehq/ledger/v3/internal/pkg/kv"

// AccountValue wraps a cached volume or metadata payload. Tombstones retain
// the birth with a zero payload. An undefined birth represents an unbound
// entry, such as a transient volume absence marker.
type AccountValue[V any] struct {
	Payload V
	Birth   kv.Optional[uint64]
}
