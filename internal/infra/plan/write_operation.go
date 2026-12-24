package plan

import "github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"

// WriteOperation describes an order or technical update. The builder binds
// its declaration and its observations to the final proposal plan at marshal
// time, including on a rebuild under the guard.
type WriteOperation struct {
	// Coverage declares which cache keys apply may access.
	Coverage *Coverage

	// Target is the operation's wire declaration. A nil target discards
	// the declaration (test-only).
	Target *raftcmdpb.OperationJournal

	// The journal can be rebound after a guard rebuild. Keep the staging
	// observations whose identities are independent of plan positions.
	originalReads [][]byte
}
