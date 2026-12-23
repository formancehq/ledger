package indexes

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

var namedTransactionIndexes = []struct {
	name string
	kind commonpb.TransactionBuiltinIndex
}{
	{"transaction:address", commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_ADDRESS},
	{"transaction:source-address", commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_SOURCE_ADDRESS},
	{"transaction:destination-address", commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_DESTINATION_ADDRESS},
	{"transaction:reference", commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_REFERENCE},
	{"transaction:timestamp", commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_TIMESTAMP},
	{"transaction:inserted-at", commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_INSERTED_AT},
	{"transaction:reverted-at", commonpb.TransactionBuiltinIndex_TX_BUILTIN_INDEX_REVERTED_AT},
}

const (
	accountAssetIndexName   = "account:asset"
	accountBalanceIndexName = "account:balance"
	logDateIndexName        = "log:date"
)

// TypeNames returns public index types for help and completion. A metadata
// type needs a key to identify a specific index.
func TypeNames() []string {
	names := make([]string, 0, len(namedTransactionIndexes)+5+len(commonpb.AuditField_name))
	for _, spec := range namedTransactionIndexes {
		names = append(names, spec.name)
	}
	names = append(names, "transaction:metadata", "account:metadata", accountAssetIndexName, accountBalanceIndexName, logDateIndexName)
	for _, value := range slices.Sorted(maps.Keys(commonpb.AuditField_name)) {
		field := commonpb.AuditField(value)
		if SupportsAuditField(field) {
			names = append(names, Name(AuditID(field)))
		}
	}

	return names
}

// MetadataNameTarget identifies the target encoded in a public metadata type.
func MetadataNameTarget(name string) (commonpb.TargetType, bool) {
	switch name {
	case "account:metadata":
		return commonpb.TargetType_TARGET_TYPE_ACCOUNT, true
	case "transaction:metadata":
		return commonpb.TargetType_TARGET_TYPE_TRANSACTION, true
	default:
		return 0, false
	}
}

// Name renders an IndexID for public text interfaces. Canonical controls the
// existing registry key encoding; a public name is translated at the boundary.
func Name(id *commonpb.IndexID) string {
	switch k := id.GetKind().(type) {
	case *commonpb.IndexID_TxBuiltin:
		for _, spec := range namedTransactionIndexes {
			if spec.kind == k.TxBuiltin {
				return spec.name
			}
		}
	case *commonpb.IndexID_AccountBuiltin:
		if k.AccountBuiltin == commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_ASSET {
			return accountAssetIndexName
		}
		if k.AccountBuiltin == commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_BALANCE {
			return accountBalanceIndexName
		}
	case *commonpb.IndexID_LogBuiltin:
		if k.LogBuiltin == commonpb.LogBuiltinIndex_LOG_BUILTIN_INDEX_DATE {
			return logDateIndexName
		}
	case *commonpb.IndexID_Metadata:
		switch k.Metadata.GetTarget() {
		case commonpb.TargetType_TARGET_TYPE_ACCOUNT:
			return "account:metadata:" + k.Metadata.GetKey()
		case commonpb.TargetType_TARGET_TYPE_TRANSACTION:
			return "transaction:metadata:" + k.Metadata.GetKey()
		}
	}

	return Canonical(id)
}

// ParseName accepts a scoped public name. Split a
// metadata name only at its type boundary so colons in the key are preserved.
func ParseName(name string) (*commonpb.IndexID, error) {
	switch name {
	case accountAssetIndexName:
		return AccountBuiltinID(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_ASSET), nil
	case accountBalanceIndexName:
		return AccountBuiltinID(commonpb.AccountBuiltinIndex_ACCT_BUILTIN_INDEX_BALANCE), nil
	case logDateIndexName:
		return LogBuiltinID(commonpb.LogBuiltinIndex_LOG_BUILTIN_INDEX_DATE), nil
	}
	for _, spec := range namedTransactionIndexes {
		if name == spec.name {
			return TxBuiltinID(spec.kind), nil
		}
	}

	scope, rest, _ := strings.Cut(name, ":")
	if field, key, withKey := strings.Cut(rest, ":"); field == "metadata" {
		if target, ok := MetadataNameTarget(scope + ":" + field); ok {
			if !withKey || key == "" {
				return nil, fmt.Errorf("%w: missing metadata key in %q", ErrInvalidCanonical, name)
			}

			return MetadataID(target, key), nil
		}
	}

	if scope == "audit" {
		return ParseCanonical(name)
	}

	return nil, fmt.Errorf("%w: unknown index name %q", ErrInvalidCanonical, name)
}
