package indexes

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/pterm/pterm"
	"github.com/spf13/cobra"

	"github.com/formancehq/ledger/v3/cmd/ledgerctl/cmdutil"
	domainindexes "github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

type indexTypeOption struct {
	name        string
	id          *commonpb.IndexID
	description string
}

// indexTypeOptions drives parsing, interactive selection, and shell completion.
func indexTypeOptions() []indexTypeOption {
	options := []indexTypeOption{
		{name: "address", id: domainindexes.TxBuiltinID(commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_ADDRESS), description: "address (any role)"},
		{name: "source-address", id: domainindexes.TxBuiltinID(commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_SOURCE_ADDRESS)},
		{name: "destination-address", id: domainindexes.TxBuiltinID(commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_DESTINATION_ADDRESS)},
		{name: "metadata"}, // The target and key complete the ID.
		{name: "reference", id: domainindexes.TxBuiltinID(commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_REFERENCE)},
		{name: "timestamp", id: domainindexes.TxBuiltinID(commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_TIMESTAMP)},
		{name: "inserted-at", id: domainindexes.TxBuiltinID(commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_INSERTED_AT)},
		{name: "reverted-at", id: domainindexes.TxBuiltinID(commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_REVERTED_AT)},
		{name: "account-asset", id: domainindexes.AccountBuiltinID(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_ASSET), description: "account has-asset"},
	}
	for _, value := range slices.Sorted(maps.Keys(commonpb.AuditField_name)) {
		field := commonpb.AuditField(value)
		if domainindexes.SupportsAuditField(field) {
			id := domainindexes.AuditID(field)
			options = append(options, indexTypeOption{name: domainindexes.Canonical(id), id: id})
		}
	}

	return options
}

func mutationIndexTypeOptions() []string {
	options := indexTypeOptions()
	names := make([]string, len(options))
	for i, option := range options {
		names[i] = option.name
	}

	return names
}

func resolveNamedIndex(name string) (*commonpb.IndexID, string, error) {
	for _, option := range indexTypeOptions() {
		if option.name == name && option.id != nil {
			return option.id, cmp.Or(option.description, option.name), nil
		}
	}

	return nil, "", fmt.Errorf("invalid index type %q: must be %s", name, strings.Join(mutationIndexTypeOptions(), ", "))
}

func resolveMutationIndex(cmd *cobra.Command, indexType, ledger string) (*commonpb.IndexID, string, error) {
	if err := rejectMetadataOnlyFlags(cmd, indexType); err != nil {
		return nil, "", err
	}
	if indexType == "metadata" {
		if ledger == "" {
			return nil, "", errors.New("--ledger is required for metadata indexes")
		}
		target, key, err := resolveMetadataIndexFlags(cmd)
		if err != nil {
			return nil, "", err
		}

		return domainindexes.MetadataID(target, key), fmt.Sprintf("metadata %s.%s", cmdutil.TargetTypeString(target), key), nil
	}
	id, description, err := resolveNamedIndex(indexType)
	if err != nil {
		return nil, "", err
	}
	bucketScoped := id.GetAudit() != commonpb.AuditField_AUDIT_FIELD_UNSPECIFIED
	switch {
	case bucketScoped && ledger != "":
		return nil, "", errors.New("audit indexes are bucket-scoped; omit --ledger")
	case !bucketScoped && ledger == "":
		return nil, "", fmt.Errorf("--ledger is required for index type %q", indexType)
	}

	return id, description, nil
}

// ParseDefinition parses a ledger's initial --index declaration.
// Metadata keys may contain colons.
func ParseDefinition(definition string) (*commonpb.IndexID, error) {
	indexType, rest, _ := strings.Cut(definition, ":")
	if indexType == "metadata" {
		targetName, key, ok := strings.Cut(rest, ":")
		if !ok || key == "" {
			return nil, fmt.Errorf("invalid index %q: expected metadata:<account|transaction>:<key>", definition)
		}
		target, err := cmdutil.ParseTargetType(targetName)
		if err != nil {
			return nil, err
		}
		if !domainindexes.SupportsMetadataTarget(target) {
			return nil, fmt.Errorf("invalid metadata index target %q: expected account or transaction", targetName)
		}

		return domainindexes.MetadataID(target, key), nil
	}

	id, _, err := resolveNamedIndex(definition)
	if err != nil {
		return nil, err
	}
	if id.GetAudit() != commonpb.AuditField_AUDIT_FIELD_UNSPECIFIED {
		return nil, errors.New("audit indexes are bucket-scoped; use indexes create without --ledger")
	}

	return id, nil
}

// resolveMetadataIndexFlags resolves the target and key for a metadata index.
func resolveMetadataIndexFlags(cmd *cobra.Command) (commonpb.TargetType, string, error) {
	targetStr, _ := cmd.Flags().GetString("target")
	if targetStr == "" {
		result, err := cmdutil.PromptSelect(pterm.DefaultInteractiveSelect.
			WithOptions(cmdutil.TargetTypeOptions()).
			WithDefaultText("Select target type"))
		if err != nil {
			return 0, "", fmt.Errorf("failed to read input: %w", err)
		}

		targetStr = result
	}

	target, err := cmdutil.ParseTargetType(targetStr)
	if err != nil {
		return 0, "", err
	}

	key, _ := cmd.Flags().GetString("key")
	if key == "" {
		result, err := cmdutil.PromptText(pterm.DefaultInteractiveTextInput.
			WithDefaultText("Enter metadata key name"))
		if err != nil {
			return 0, "", fmt.Errorf("failed to read input: %w", err)
		}

		key = result
		if key == "" {
			return 0, "", errors.New("metadata key is required")
		}
	}

	return target, key, nil
}
