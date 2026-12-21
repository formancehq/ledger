package numscript

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSimulationReadErrorPreservesCause(t *testing.T) {
	t.Parallel()
	err := &SimulationReadError{Cause: context.Canceled}
	require.ErrorIs(t, err, context.Canceled)
}
