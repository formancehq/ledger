package indexes

import (
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

func TestRejectMetadataOnlyFlags(t *testing.T) {
	t.Parallel()

	newCmd := func() *cobra.Command {
		cmd := &cobra.Command{}
		cmd.Flags().String("key", "", "")

		return cmd
	}

	t.Run("non-metadata without extras is ok", func(t *testing.T) {
		t.Parallel()

		require.NoError(t, rejectMetadataOnlyFlags(newCmd(), "address"))
	})

	t.Run("key rejected for non-metadata", func(t *testing.T) {
		t.Parallel()

		cmd := newCmd()
		require.NoError(t, cmd.Flags().Set("key", "address"))
		require.ErrorContains(t, rejectMetadataOnlyFlags(cmd, "reference"), "--key is only valid")
	})
}
