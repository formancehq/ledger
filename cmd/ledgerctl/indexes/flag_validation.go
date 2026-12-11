package indexes

import (
	"fmt"

	"github.com/spf13/cobra"
)

// rejectMetadataOnlyFlags rejects a separate key when the type already identifies the index.
func rejectMetadataOnlyFlags(cmd *cobra.Command, indexType string) error {
	if cmd.Flags().Changed("key") {
		return fmt.Errorf("--key is only valid with --type account:metadata or transaction:metadata (got --type %s)", indexType)
	}

	return nil
}
