package indexes

import (
	"errors"
	"fmt"
	"strings"

	"github.com/pterm/pterm"
	"github.com/spf13/cobra"

	"github.com/formancehq/ledger/v3/cmd/ledgerctl/cmdutil"
	domainindexes "github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

func mutationIndexTypeOptions() []string {
	return domainindexes.TypeNames()
}

func parseIndexName(name string) (*commonpb.IndexID, error) {
	if name == "account-asset" {
		name = "account:asset"
	} else if !strings.Contains(name, ":") {
		// The old transaction names omitted their scope.
		name = "transaction:" + name
	}

	return domainindexes.ParseName(name)
}

func resolveMutationIndex(cmd *cobra.Command, indexType, ledger string) (*commonpb.IndexID, string, error) {
	var (
		id  *commonpb.IndexID
		err error
	)
	target, scopedMetadata := domainindexes.MetadataNameTarget(indexType)
	switch {
	case indexType == "metadata" || scopedMetadata:
		if ledger == "" {
			return nil, "", errors.New("--ledger is required for metadata indexes")
		}
		id, err = metadataFromFlags(cmd, indexType, target, scopedMetadata)
	default:
		if err := rejectMetadataOnlyFlags(cmd, indexType); err != nil {
			return nil, "", err
		}
		id, err = parseIndexName(indexType)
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
	name := definition
	if rest, ok := strings.CutPrefix(definition, "metadata:"); ok {
		target, key, hasKey := strings.Cut(rest, ":")
		if hasKey {
			if parsed, err := cmdutil.ParseTargetType(target); err == nil && domainindexes.SupportsMetadataTarget(parsed) {
				name = cmdutil.TargetTypeString(parsed) + ":metadata:" + key
			}
		}
	}

	id, err := parseIndexName(name)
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

func metadataFromFlags(cmd *cobra.Command, indexType string, target commonpb.TargetType, scoped bool) (*commonpb.IndexID, error) {
	if scoped && cmd.Flags().Changed("target") {
		return nil, fmt.Errorf("--target is already specified by --type %s", indexType)
	}
	if !scoped {
		targetStr, _ := cmd.Flags().GetString("target")
		if targetStr == "" {
			result, err := cmdutil.PromptSelect(pterm.DefaultInteractiveSelect.
				WithOptions([]string{"account", "transaction"}).
				WithDefaultText("Select target type"))
			if err != nil {
				return nil, fmt.Errorf("failed to read input: %w", err)
			}
			targetStr = result
		}
		var err error
		target, err = cmdutil.ParseTargetType(targetStr)
		if err != nil {
			return nil, err
		}
		if !domainindexes.SupportsMetadataTarget(target) {
			return nil, fmt.Errorf("invalid metadata index target %q: expected account or transaction", targetStr)
		}
	}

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
