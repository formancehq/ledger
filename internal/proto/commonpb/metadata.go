package commonpb

import (
	"encoding/json"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	"github.com/formancehq/go-libs/v5/pkg/types/metadata"

	jsonPkg "github.com/formancehq/ledger/v3/internal/adapter/json"
)

// Target type constants.
const (
	MetaTargetTypeAccount     = "ACCOUNT"
	MetaTargetTypeTransaction = "TRANSACTION"
)

// MetadataFromGoMap converts a metadata.Metadata (map[string]string) to a map[string]*MetadataValue.
func MetadataFromGoMap(m metadata.Metadata) map[string]*MetadataValue {
	if m == nil {
		return nil
	}

	result := make(map[string]*MetadataValue, len(m))
	for k, v := range m {
		result[k] = NewStringValue(v)
	}

	return result
}

// MetadataToGoMap converts a map[string]*MetadataValue to metadata.Metadata (map[string]string).
func MetadataToGoMap(m map[string]*MetadataValue) metadata.Metadata {
	if m == nil {
		return nil
	}

	result := make(metadata.Metadata, len(m))
	for k, v := range m {
		if v != nil {
			result[k] = MetadataValueToString(v)
		}
	}

	return result
}

// MetadataMapToGoMap converts a *MetadataMap to metadata.Metadata (map[string]string).
func MetadataMapToGoMap(mm *MetadataMap) metadata.Metadata {
	if mm == nil {
		return nil
	}

	return MetadataToGoMap(mm.GetValues())
}

// MetadataMapFromGoMap converts a metadata.Metadata (map[string]string) to a *MetadataMap.
func MetadataMapFromGoMap(m metadata.Metadata) *MetadataMap {
	if m == nil {
		return nil
	}

	return &MetadataMap{
		Values: MetadataFromGoMap(m),
	}
}

// MetadataValueToAny converts a MetadataValue to a JSON-compatible any value.
// string_value → string, int_value → int64, uint_value → uint64,
// datetime_value → RFC3339 string, bool_value → bool, null_value → nil.
func MetadataValueToAny(v *MetadataValue) any {
	if v == nil {
		return nil
	}

	switch t := v.GetType().(type) {
	case *MetadataValue_StringValue:
		return t.StringValue
	case *MetadataValue_IntValue:
		return t.IntValue
	case *MetadataValue_UintValue:
		return t.UintValue
	case *MetadataValue_DatetimeValue:
		return time.UnixMicro(t.DatetimeValue).UTC().Format(time.RFC3339Nano)
	case *MetadataValue_BoolValue:
		return t.BoolValue
	case *MetadataValue_NullValue:
		return nil
	default:
		return nil
	}
}

// MetadataToAnyMap converts a map[string]*MetadataValue to map[string]any with typed values.
func MetadataToAnyMap(m map[string]*MetadataValue) map[string]any {
	if m == nil {
		return nil
	}

	result := make(map[string]any, len(m))
	for k, v := range m {
		if v != nil {
			result[k] = MetadataValueToAny(v)
		}
	}

	return result
}

// HTTPMetadataValue preserves the protobuf variant until the HTTP encoder
// selects either the legacy scalar or the opt-in explicit representation.
type HTTPMetadataValue struct{ Value *MetadataValue }

// MetadataValueToTypedAny emits the protobuf JSON oneof shape used by atomic
// Apply. An empty message remains distinct from a typed null and from an
// omitted metadata key.
func MetadataValueToTypedAny(v *MetadataValue) (any, error) {
	if v == nil {
		return nil, errors.New("missing metadata value")
	}
	switch value := v.GetType().(type) {
	case *MetadataValue_StringValue:
		return map[string]any{"stringValue": value.StringValue}, nil
	case *MetadataValue_IntValue:
		return map[string]any{"intValue": strconv.FormatInt(value.IntValue, 10)}, nil
	case *MetadataValue_UintValue:
		return map[string]any{"uintValue": strconv.FormatUint(value.UintValue, 10)}, nil
	case *MetadataValue_DatetimeValue:
		return map[string]any{"datetimeValue": strconv.FormatInt(value.DatetimeValue, 10)}, nil
	case *MetadataValue_BoolValue:
		return map[string]any{"boolValue": value.BoolValue}, nil
	case *MetadataValue_NullValue:
		original := ""
		if value.NullValue != nil {
			original = value.NullValue.GetOriginal()
		}

		return map[string]any{"nullValue": map[string]any{"original": original}}, nil
	default:
		if v.GetType() == nil {
			return map[string]any{}, nil
		}

		return nil, fmt.Errorf("unsupported metadata value variant %T", v.GetType())
	}
}

func (v HTTPMetadataValue) MarshalJSON() ([]byte, error) {
	return jsonPkg.Marshal(MetadataValueToAny(v.Value))
}

// MetadataToHTTPMap keeps metadata variants available to request-scoped JSON
// marshalers. The default encoding remains the legacy scalar representation.
func MetadataToHTTPMap(m map[string]*MetadataValue) map[string]any {
	if m == nil {
		return nil
	}
	result := make(map[string]any, len(m))
	for key, value := range m {
		if value != nil {
			result[key] = HTTPMetadataValue{Value: value}
		}
	}

	return result
}

func AccountMetadataToHTTPMap(m map[string]*MetadataMap) map[string]map[string]any {
	if m == nil {
		return nil
	}
	result := make(map[string]map[string]any, len(m))
	for key, value := range m {
		result[key] = MetadataToHTTPMap(value.GetValues())
	}

	return result
}

// MetadataMapToAnyMap converts a *MetadataMap to map[string]any with typed values.
func MetadataMapToAnyMap(mm *MetadataMap) map[string]any {
	if mm == nil {
		return nil
	}

	return MetadataToAnyMap(mm.GetValues())
}

// MetadataValueFromAny infers a MetadataValue from a JSON-decoded any value.
// Per RFC section 5.2:
//   - bool → bool_value
//   - positive integer (fits uint64) → uint_value
//   - negative integer (fits int64) → int_value
//   - json.Number → exact integer inference, including integral decimal/exponent forms
//   - string → string_value
//   - float with decimal → error (floats not supported)
//   - nil → signals deletion (returned as nil)
//   - explicit protobuf JSON oneof object → specified variant ({} is unset)
//   - other object/array → error
func MetadataValueFromAny(v any) (*MetadataValue, error) {
	switch val := v.(type) {
	case nil:
		return nil, nil // nil signals key deletion
	case bool:
		return NewBoolValue(val), nil
	case string:
		return NewStringValue(val), nil
	case json.Number:
		return metadataValueFromJSONNumber(val)
	case float64:
		// Retain support for Go callers with float values. JSON metadata callers
		// must preserve the token as json.Number before reaching this conversion.
		if val != math.Trunc(val) {
			return nil, fmt.Errorf("float values are not supported for metadata, got %v", val)
		}

		if val < 0 {
			if val < math.MinInt64 {
				return nil, fmt.Errorf("integer value %v overflows int64", val)
			}

			return NewIntValue(int64(val)), nil
		}

		if val > math.MaxUint64 {
			return nil, fmt.Errorf("integer value %v overflows uint64", val)
		}

		return NewUintValue(uint64(val)), nil
	case int64:
		if val < 0 {
			return NewIntValue(val), nil
		}

		return NewUintValue(uint64(val)), nil
	case uint64:
		return NewUintValue(val), nil
	case int:
		if val < 0 {
			return NewIntValue(int64(val)), nil
		}

		return NewUintValue(uint64(val)), nil
	case map[string]any:
		return metadataValueFromProtoObject(val)
	default:
		return nil, fmt.Errorf("unsupported metadata value type %T (only explicit typed objects are supported)", v)
	}
}

// metadataValueFromProtoObject accepts the same canonical oneof field names
// as atomic Apply. The empty object is the protobuf unset variant, not a null.
func metadataValueFromProtoObject(value map[string]any) (*MetadataValue, error) {
	if len(value) > 1 {
		return nil, errors.New("metadata object must contain at most one variant")
	}
	for key := range value {
		if value[key] == nil {
			return nil, fmt.Errorf("metadata variant %q cannot be null", key)
		}
		switch key {
		case "stringValue", "intValue", "uintValue", "datetimeValue", "boolValue", "nullValue":
		default:
			return nil, fmt.Errorf("unsupported metadata variant %q", key)
		}
		if key == "nullValue" {
			object, ok := value[key].(map[string]any)
			if !ok {
				return nil, errors.New("nullValue must be an object")
			}
			if len(object) > 1 {
				return nil, errors.New("nullValue accepts only original")
			}
			if original, present := object["original"]; present {
				if _, ok := original.(string); !ok {
					return nil, errors.New("nullValue original must be a string")
				}
			}
		}
	}
	raw, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	result := new(MetadataValue)
	if err := protojson.Unmarshal(raw, result); err != nil {
		return nil, err
	}

	return result, nil
}

// metadataValueFromJSONNumber normalizes decimal/exponent notation before
// parsing the integer. Work and allocation are bounded by the input length,
// never by an untrusted exponent; the final integer has at most 20 digits.
func metadataValueFromJSONNumber(number json.Number) (*MetadataValue, error) {
	s := number.String()
	if s == "" || (s[0] != '-' && (s[0] < '0' || s[0] > '9')) ||
		strings.TrimSpace(s) != s || !json.Valid([]byte(s)) {
		return nil, fmt.Errorf("invalid metadata number %q", s)
	}

	negative := s[0] == '-'
	mantissa := strings.TrimPrefix(s, "-")
	exponentText := "0"
	if index := strings.IndexAny(mantissa, "eE"); index >= 0 {
		exponentText = mantissa[index+1:]
		mantissa = mantissa[:index]
	}

	fractionDigits := 0
	if index := strings.IndexByte(mantissa, '.'); index >= 0 {
		fractionDigits = len(mantissa) - index - 1
		mantissa = mantissa[:index] + mantissa[index+1:]
	}
	digits := strings.TrimLeft(mantissa, "0")
	if digits == "" {
		return NewUintValue(0), nil
	}

	fractionError := func() (*MetadataValue, error) {
		return nil, fmt.Errorf("float values are not supported for metadata, got %s", s)
	}
	overflowError := func() (*MetadataValue, error) {
		if negative {
			return nil, fmt.Errorf("integer value %s overflows int64", s)
		}

		return nil, fmt.Errorf("integer value %s overflows uint64", s)
	}

	exponent, err := strconv.ParseInt(exponentText, 10, 64)
	// An exponent beyond the input length cannot be canceled by the decimal
	// point or trailing zeros. Reject it before computing the decimal shift.
	limit := int64(len(s)) + 20
	if err != nil || exponent > limit || exponent < -limit {
		if strings.HasPrefix(exponentText, "-") {
			return fractionError()
		}

		return overflowError()
	}

	shift := exponent - int64(fractionDigits)
	if shift < 0 {
		remove := -shift
		trailingZeros := len(digits) - len(strings.TrimRight(digits, "0"))
		if remove > int64(trailingZeros) {
			return fractionError()
		}
		digits = digits[:len(digits)-int(remove)]
	} else {
		if int64(len(digits))+shift > 20 {
			return overflowError()
		}
		digits += strings.Repeat("0", int(shift))
	}

	value, err := strconv.ParseUint(digits, 10, 64)
	if err != nil || (negative && value > uint64(1)<<63) {
		return overflowError()
	}
	if negative {
		if value == uint64(1)<<63 {
			return NewIntValue(math.MinInt64), nil
		}

		return NewIntValue(-int64(value)), nil // #nosec G115 -- The parser rejects values above 2^63 and handles the MinInt64 boundary separately.
	}

	return NewUintValue(value), nil
}

// MetadataFromAnyMap converts a map[string]any to map[string]*MetadataValue with JSON type inference.
// Keys with nil values are skipped (nil signals deletion at the HTTP layer).
func MetadataFromAnyMap(m map[string]any) (map[string]*MetadataValue, error) {
	if m == nil {
		return nil, nil
	}

	result := make(map[string]*MetadataValue, len(m))
	for k, v := range m {
		mv, err := MetadataValueFromAny(v)
		if err != nil {
			return nil, fmt.Errorf("metadata key %q: %w", k, err)
		}

		if mv == nil {
			continue // nil means delete this key
		}

		result[k] = mv
	}

	return result, nil
}

// AccountMetadataToAnyMap converts a map[string]*MetadataMap to map[string]map[string]any.
func AccountMetadataToAnyMap(m map[string]*MetadataMap) map[string]map[string]any {
	if m == nil {
		return nil
	}

	result := make(map[string]map[string]any, len(m))
	for k, v := range m {
		result[k] = MetadataMapToAnyMap(v)
	}

	return result
}

// MarshalJSON implements json.Marshaler for MetadataMap.
// Outputs a flat JSON object with typed values: {"key": "str", "count": 42, "active": true}.
func (mm *MetadataMap) MarshalJSON() ([]byte, error) {
	m := MetadataToHTTPMap(mm.GetValues())
	if m == nil {
		m = make(map[string]any)
	}

	return jsonPkg.Marshal(m)
}

func (mm *MetadataMap) MarshalJSONTo(enc *jsontext.Encoder) error {
	m := MetadataToHTTPMap(mm.GetValues())
	if m == nil {
		m = map[string]any{}
	}

	return jsonPkg.MarshalEncode(enc, m)
}

// UnmarshalJSON implements json.Unmarshaler for MetadataMap.
// Accepts a flat JSON object: {"key": "str", "count": 42, "active": true, "cleared": null}
// Uses JSON type inference (see MetadataValueFromAny).
func (mm *MetadataMap) UnmarshalJSON(data []byte) error {
	var m map[string]any
	if err := jsonPkg.UnmarshalUseNumber(data, &m); err != nil {
		return err
	}

	md, err := MetadataFromAnyMap(m)
	if err != nil {
		return err
	}

	mm.Values = md

	return nil
}
