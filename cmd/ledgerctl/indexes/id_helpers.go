package indexes

import (
	"errors"
	"fmt"

	"github.com/pterm/pterm"
	"github.com/spf13/cobra"

	"github.com/formancehq/ledger/v3/cmd/ledgerctl/cmdutil"
	domainindexes "github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

func mutationIndexTypeOptions() []string {
	return domainindexes.TypeNames()
}

func resolveMutationIndex(cmd *cobra.Command, indexType, ledger string) (*commonpb.IndexID, string, error) {
	var (
		id  *commonpb.IndexID
		err error
	)
	target, scopedMetadata := domainindexes.MetadataNameTarget(indexType)
	switch {
	case scopedMetadata:
		if ledger == "" {
			return nil, "", errors.New("--ledger is required for metadata indexes")
		}
		id, err = metadataFromFlags(cmd, target)
	default:
		if err := rejectMetadataOnlyFlags(cmd, indexType); err != nil {
			return nil, "", err
		}
		id, err = domainindexes.ParseName(indexType)
	}
	if err != nil {
		return nil, "", err
	}
	if !domainindexes.Supported(id) {
		return nil, "", fmt.Errorf("unsupported index type %q", indexType)
	}

	bucketScoped := id.GetAudit() != commonpb.AuditField_AUDIT_FIELD_UNSPECIFIED
	switch {
	case bucketScoped && ledger != "":
		return nil, "", errors.New("audit indexes are bucket-scoped; omit --ledger")
	case !bucketScoped && ledger == "":
		return nil, "", fmt.Errorf("--ledger is required for index type %q", indexType)
	}

	return id, domainindexes.Name(id), nil
}

// ParseDefinition parses a ledger's initial --index declaration.
func ParseDefinition(definition string) (*commonpb.IndexID, error) {
	id, err := domainindexes.ParseName(definition)
	if err != nil {
		return nil, err
	}
	if id.GetAudit() != commonpb.AuditField_AUDIT_FIELD_UNSPECIFIED {
		return nil, errors.New("audit indexes are bucket-scoped; use indexes create without --ledger")
	}
	if !domainindexes.Supported(id) {
		return nil, fmt.Errorf("unsupported ledger index %q", definition)
	}

	return id, nil
}

func metadataFromFlags(cmd *cobra.Command, target commonpb.TargetType) (*commonpb.IndexID, error) {
	key, _ := cmd.Flags().GetString("key")
	if key == "" && !cmd.Flags().Changed("key") {
		result, err := cmdutil.PromptText(pterm.DefaultInteractiveTextInput.
			WithDefaultText("Enter metadata key name"))
		if err != nil {
			return nil, fmt.Errorf("failed to read input: %w", err)
		}
		key = result
	}
	if key == "" {
		return nil, errors.New("metadata key is required")
	}

	return domainindexes.MetadataID(target, key), nil
}
