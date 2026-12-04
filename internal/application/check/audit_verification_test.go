package check

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/application/check/auditreplay"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

func newCheckerTestAuditReplayer(t *testing.T) *state.AuditReplayer {
	t.Helper()
	replayer, err := auditreplay.New(t.Context(), logging.Testing(), checkerTestAuditKey, auditreplay.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, replayer.Close()) })

	return replayer
}

func TestCheckerCancellationAfterFinalLogProgressIsNotSuccess(t *testing.T) {
	t.Parallel()
	_, store, attrs := newFSMPurgeMachine(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	checker := NewChecker(store, attrs, logging.Testing())
	var sawProgress bool
	err := checker.Check(ctx, func(event *servicepb.CheckStoreEvent) {
		if progress := event.GetProgress(); progress != nil {
			sawProgress = true
			cancel()
		}
	})
	require.True(t, sawProgress)
	require.ErrorIs(t, err, context.Canceled)
}
