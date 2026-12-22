//go:build linux

package testserver

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseEphemeralRange(t *testing.T) {
	t.Parallel()

	first, err := parseEphemeralRange("32768\t60999\n")
	require.NoError(t, err)
	require.Equal(t, 32768, first)

	_, err = parseEphemeralRange("32768\n")
	require.ErrorContains(t, err, "want two ports")
}
