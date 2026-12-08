//go:build integration

package controller

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestClusterUpdateBackoffBudget replays the schedule that retry.RetryOnConflict
// walks (one attempt per step, a sleep between attempts) and checks that the
// retries keep going for the intended window instead of ending early.
func TestClusterUpdateBackoffBudget(t *testing.T) {
	t.Parallel()

	backoff := clusterUpdateBackoff
	attempts := 0
	var slept time.Duration
	for backoff.Steps > 0 {
		attempts++
		if backoff.Steps == 1 {
			break
		}
		slept += backoff.Step()
	}

	require.Equal(t, 100, attempts)
	require.GreaterOrEqual(t, slept, 4*time.Second)
}
