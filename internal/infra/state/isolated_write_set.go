package state

import (
	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain/crypto/keystore"
)

// IsolatedWriteSetOptions selects the committed state inputs and outputs for
// a write set that never applies Raft entries.
type IsolatedWriteSetOptions struct {
	SigningKeys       *keystore.KeyStore // nil when the caller provides signing state
	ReadReversionWord func(ledger string, index uint64) (uint64, error)
	PersistLogs       bool
	TrackCheckpoints  bool
}

// NewIsolatedWriteSet starts from empty state with caller-owned registries.
// Its batches must target private storage. The caller supplies the processing
// scope, validates proposals, and commits or discards the result. The isolated
// set never persists cache-generation rows.
func NewIsolatedWriteSet(logger logging.Logger, registry *StateRegistry, derived *DerivedRegistry, opts IsolatedWriteSetOptions) *WriteSet {
	initial := NewFSMState("")
	initial.NextQueryCheckpointID = 1
	derived.readReversionWord = opts.ReadReversionWord
	writes := newWriteSet(writeSetContext{
		state: &initial, registry: registry, keys: opts.SigningKeys,
		shared: NewSharedState(), logger: logger,
	}, derived)
	writes.skipCacheSnapshot = true
	writes.skipLogPersistence = !opts.PersistLogs
	writes.skipLiveCheckpointIndex = !opts.TrackCheckpoints

	return writes
}
