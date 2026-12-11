package grpc

import "github.com/formancehq/ledger/pkg/proto/v3/ledgerpb"

const (
	MetaTargetTypeAccount     = ledgerpb.MetaTargetTypeAccount
	MetaTargetTypeTransaction = ledgerpb.MetaTargetTypeTransaction
)

// MetadataValueToAny converts a MetadataValue to a JSON-compatible Go value.
func MetadataValueToAny(v *MetadataValue) any {
	return ledgerpb.MetadataValueToAny(v)
}

// MetadataToAnyMap converts a metadata map to JSON-compatible Go values.
func MetadataToAnyMap(m map[string]*MetadataValue) map[string]any {
	return ledgerpb.MetadataToAnyMap(m)
}

// MetadataMapToAnyMap converts a protobuf metadata map to JSON-compatible Go values.
func MetadataMapToAnyMap(m *MetadataMap) map[string]any {
	return ledgerpb.MetadataMapToAnyMap(m)
}

// MetadataValueFromAny converts a decoded scalar or explicit protobuf JSON
// variant to a MetadataValue. Pass JSON numbers as json.Number to preserve
// their full integer range. A nil input signals deletion.
func MetadataValueFromAny(v any) (*MetadataValue, error) {
	return ledgerpb.MetadataValueFromAny(v)
}

// MetadataFromAnyMap converts decoded values to metadata, omitting nil values.
func MetadataFromAnyMap(m map[string]any) (map[string]*MetadataValue, error) {
	return ledgerpb.MetadataFromAnyMap(m)
}

// AccountMetadataToAnyMap converts account metadata to JSON-compatible Go values.
func AccountMetadataToAnyMap(m map[string]*MetadataMap) map[string]map[string]any {
	return ledgerpb.AccountMetadataToAnyMap(m)
}
