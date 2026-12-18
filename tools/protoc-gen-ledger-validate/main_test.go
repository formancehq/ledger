package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestGeneratorRejectsInvalidAnnotations(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	plugin := filepath.Join(dir, "protoc-gen-ledger-validate")
	build := exec.Command("go", "build", "-o", plugin, ".")
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build plugin: %v: %s", err, output)
	}
	definitions := `syntax = "proto3";
package common;
option go_package = "github.com/formancehq/ledger/v3/internal/proto/commonpb";
import "google/protobuf/descriptor.proto";
message InputURLRule { repeated string schemes = 1; bool allow_empty_host = 2; bool split_commas = 3; bool trim_space = 4; bool parse_with_net_url = 5; }
message InputForbiddenStrings { repeated string values = 1; }
message InputAllowedEnumValues { repeated string names = 1; }
message InputValidationRule { string error_message = 1; string error_code = 2; string error_reason = 11; oneof constraint { bool required = 3; bool non_zero = 4; uint32 max_bytes = 5; uint32 exact_bytes = 6; string regex = 7; InputURLRule url = 8; InputForbiddenStrings forbidden_strings = 9; InputAllowedEnumValues allowed_enum_values = 12; bool cron_next_occurrence = 13; } }
extend google.protobuf.FieldOptions { bool required_for_input = 71006; bool non_zero_for_input = 71007; uint32 max_bytes_for_input = 71008; uint32 exact_bytes_for_input = 71009; string input_error_message = 71010; string input_error_code = 71011; string regex_for_input = 71015; string regex_input_error_message = 71016; string regex_input_error_code = 71017; InputURLRule url_for_input = 71018; }
extend google.protobuf.FieldOptions { repeated InputValidationRule input_rules = 71019; bool validate_nested_for_input = 71021; repeated InputValidationRule map_key_input_rules = 71022; }
extend google.protobuf.OneofOptions { bool required_oneof_for_input = 71012; string oneof_input_error_message = 71013; string oneof_input_error_code = 71014; }
extend google.protobuf.OneofOptions { InputValidationRule oneof_input_rule = 71020; }
extend google.protobuf.MessageOptions { string custom_input_validator = 71023; }
enum Mode { MODE_UNSPECIFIED = 0; MODE_ACTIVE = 1; }
message Child { option (common.custom_input_validator) = "child_shape"; string value = 1 [(common.input_rules) = { non_zero: true error_message: "child value required" error_code: "CHILD_VALUE_REQUIRED" }]; }
message Sample { FIELD }
`
	for _, tc := range []struct{ name, field, want string }{
		{"plain scalar", `string value = 1 [(common.required_for_input) = true];`, "explicit presence"},
		{"nested scalar", `string value = 1 [(common.validate_nested_for_input) = true];`, "requires a message field"},
		{"nested false", `google.protobuf.FieldOptions value = 1 [(common.validate_nested_for_input) = false];`, "remove the annotation"},
		{"nested scalar map", `map<string, string> value = 1 [(common.validate_nested_for_input) = true];`, "requires a message field"},
		{"map rule on scalar", `string value = 1 [(common.map_key_input_rules) = { non_zero: true error_message: "bad" error_code: "BAD" }];`, "require a map with string keys"},
		{"map rule on numeric key", `map<int32, string> value = 1 [(common.map_key_input_rules) = { non_zero: true error_message: "bad" error_code: "BAD" }];`, "require a map with string keys"},
		{"map key presence", `map<string, string> value = 1 [(common.map_key_input_rules) = { required: true error_message: "bad" error_code: "BAD" }];`, "required input rule needs true and explicit presence"},
		{"repeated", `repeated string value = 1 [(common.required_for_input) = true];`, "singular field"},
		{"false", `optional string value = 1 [(common.required_for_input) = false];`, "remove the annotation"},
		{"oneof", `oneof choice { string value = 1 [(common.required_for_input) = true]; }`, "outside a oneof"},
		{"method collision", `optional string value = 1 [(common.required_for_input) = true, (common.input_error_message) = "value is required", (common.input_error_code) = "VALUE_IS_REQUIRED"]; string validate_input = 2;`, "collides with generated ValidateInput"},
		{"required oneof method collision", `oneof validate_input { option (common.required_oneof_for_input) = true; option (common.oneof_input_error_message) = "choice required"; option (common.oneof_input_error_code) = "CHOICE_REQUIRED"; string value = 1; }`, "oneof name collides with generated ValidateInput"},
		{"unannotated oneof method collision", `optional string value = 1 [(common.required_for_input) = true, (common.input_error_message) = "value is required", (common.input_error_code) = "VALUE_IS_REQUIRED"]; oneof validate_input { string choice = 2; }`, "oneof name collides with generated ValidateInput"},
		{"custom validator method collision", `option (common.custom_input_validator) = "shape"; string validate_input_local = 1;`, "collides with generated ValidateInputLocal"},
		{"empty custom validator", `option (common.custom_input_validator) = "";`, "non-empty snake_case identifier"},
		{"invalid custom validator", `option (common.custom_input_validator) = "domain.Validate";`, "non-empty snake_case identifier"},
		{"duplicate custom validator", `option (common.custom_input_validator) = "child_shape";`, "already used by common.Child"},
		{"nonzero message", `google.protobuf.FieldOptions value = 1 [(common.non_zero_for_input) = true];`, "requires a scalar field"},
		{"nonzero repeated", `repeated string value = 1 [(common.non_zero_for_input) = true];`, "singular field"},
		{"nonzero false", `string value = 1 [(common.non_zero_for_input) = false];`, "remove the annotation"},
		{"zero max", `string value = 1 [(common.max_bytes_for_input) = 0];`, "must be positive"},
		{"zero exact", `bytes value = 1 [(common.exact_bytes_for_input) = 0];`, "must be positive"},
		{"numeric max", `uint64 value = 1 [(common.max_bytes_for_input) = 8];`, "string or bytes"},
		{"numeric exact", `int32 value = 1 [(common.exact_bytes_for_input) = 8];`, "string or bytes"},
		{"conflicting limits", `string value = 1 [(common.max_bytes_for_input) = 8, (common.exact_bytes_for_input) = 8];`, "cannot be combined"},
		{"invalid regex", `string value = 1 [(common.regex_for_input) = "[", (common.regex_input_error_message) = "invalid", (common.regex_input_error_code) = "REGEX_INVALID"];`, "invalid regex_for_input"},
		{"regex on number", `uint64 value = 1 [(common.regex_for_input) = "^x$", (common.regex_input_error_message) = "invalid", (common.regex_input_error_code) = "REGEX_INVALID"];`, "require a string field"},
		{"regex missing error", `string value = 1 [(common.regex_for_input) = "^x$"];`, "regex rule requires"},
		{"orphan regex error", `string value = 1 [(common.regex_input_error_message) = "invalid"];`, "requires an input validation rule"},
		{"URL on number", `uint64 value = 1 [(common.url_for_input) = {}, (common.input_error_message) = "invalid", (common.input_error_code) = "URL_INVALID"];`, "require a string field"},
		{"uppercase URL scheme", `string value = 1 [(common.url_for_input) = { schemes: "HTTP" }, (common.input_error_message) = "invalid", (common.input_error_code) = "URL_INVALID"];`, "lowercase RFC 3986"},
		{"missing public message", `string value = 1 [(common.non_zero_for_input) = true];`, "requires a non-empty input_error_message"},
		{"missing error code", `string value = 1 [(common.non_zero_for_input) = true, (common.input_error_message) = "value is required"];`, "requires a non-empty input_error_code"},
		{"invalid error code", `string value = 1 [(common.non_zero_for_input) = true, (common.input_error_message) = "value is required", (common.input_error_code) = "bad_code"];`, "UPPER_SNAKE_CASE"},
		{"shared field error name", `string value = 1 [(common.non_zero_for_input) = true, (common.input_error_message) = "value is required", (common.input_error_code) = "FIELD_ERROR"];`, "collides with Go name FieldError"},
		{"shared validation error name", `string value = 1 [(common.non_zero_for_input) = true, (common.input_error_message) = "value is required", (common.input_error_code) = "VALIDATION_ERROR"];`, "collides with Go name ValidationError"},
		{"shared error kind name", `string value = 1 [(common.non_zero_for_input) = true, (common.input_error_message) = "value is required", (common.input_error_code) = "ERROR_KIND"];`, "collides with Go name ErrorKind"},
		{"shared validation kind name", `string value = 1 [(common.non_zero_for_input) = true, (common.input_error_message) = "value is required", (common.input_error_code) = "KIND_VALIDATION"];`, "collides with Go name KindValidation"},
		{"orphan public message", `string value = 1 [(common.input_error_message) = "invalid", (common.input_error_code) = "INVALID"];`, "requires an input validation rule"},
		{"orphan error code", `string value = 1 [(common.input_error_code) = "INVALID"];`, "requires an input validation rule"},
		{"oneof false", `oneof choice { option (common.required_oneof_for_input) = false; option (common.oneof_input_error_message) = "choice required"; option (common.oneof_input_error_code) = "CHOICE_REQUIRED"; string value = 1; }`, "requires a real oneof and true value"},
		{"oneof missing message", `oneof choice { option (common.required_oneof_for_input) = true; option (common.oneof_input_error_code) = "CHOICE_REQUIRED"; string value = 1; }`, "non-empty oneof_input_error_message"},
		{"oneof missing code", `oneof choice { option (common.required_oneof_for_input) = true; option (common.oneof_input_error_message) = "choice required"; string value = 1; }`, "non-empty oneof_input_error_code"},
		{"oneof orphan error", `oneof choice { option (common.oneof_input_error_message) = "choice required"; string value = 1; }`, "requires a required oneof rule"},
		{"oneof invalid code", `oneof choice { option (common.required_oneof_for_input) = true; option (common.oneof_input_error_message) = "choice required"; option (common.oneof_input_error_code) = "bad_code"; string value = 1; }`, "UPPER_SNAKE_CASE"},
		{"structured missing constraint", `string value = 1 [(common.input_rules) = { error_message: "bad" error_code: "BAD" }];`, "requires a constraint"},
		{"structured duplicate constraint", `string value = 1 [(common.input_rules) = { non_zero: true error_message: "bad" error_code: "BAD" }, (common.input_rules) = { non_zero: true error_message: "bad" error_code: "BAD" }];`, "duplicate input constraint"},
		{"structured duplicate regex", `string value = 1 [(common.input_rules) = { regex: "^a$" error_message: "bad" error_code: "BAD" }, (common.input_rules) = { regex: "^a$" error_message: "bad" error_code: "BAD" }];`, "duplicate regex input rule"},
		{"structured missing error", `string value = 1 [(common.input_rules) = { non_zero: true error_code: "BAD" }];`, "requires an error message and code"},
		{"structured mixed legacy", `string value = 1 [(common.input_rules) = { non_zero: true error_message: "bad" error_code: "BAD" }, (common.non_zero_for_input) = true];`, "cannot mix input_rules"},
		{"structured conflicting limits", `string value = 1 [(common.input_rules) = { max_bytes: 8 error_message: "bad" error_code: "BAD" }, (common.input_rules) = { exact_bytes: 8 error_message: "bad" error_code: "BAD" }];`, "cannot be combined"},
		{"forbidden on number", `int32 value = 1 [(common.input_rules) = { forbidden_strings: { values: "x" } error_message: "bad" error_code: "BAD" }];`, "needs a string field"},
		{"empty forbidden list", `string value = 1 [(common.input_rules) = { forbidden_strings: {} error_message: "bad" error_code: "BAD" }];`, "needs at least one value"},
		{"duplicate forbidden value", `string value = 1 [(common.input_rules) = { forbidden_strings: { values: "x" values: "x" } error_message: "bad" error_code: "BAD" }];`, "duplicate forbidden string"},
		{"allowed enum on string", `string value = 1 [(common.input_rules) = { allowed_enum_values: { names: "MODE_ACTIVE" } error_message: "bad" error_code: "BAD" }];`, "needs an enum field"},
		{"empty allowed enum list", `Mode value = 1 [(common.input_rules) = { allowed_enum_values: {} error_message: "bad" error_code: "BAD" }];`, "needs at least one name"},
		{"unknown allowed enum", `Mode value = 1 [(common.input_rules) = { allowed_enum_values: { names: "MODE_UNKNOWN" } error_message: "bad" error_code: "BAD" }];`, "unknown enum value"},
		{"duplicate allowed enum", `Mode value = 1 [(common.input_rules) = { allowed_enum_values: { names: "MODE_ACTIVE" names: "MODE_ACTIVE" } error_message: "bad" error_code: "BAD" }];`, "duplicate allowed enum value"},
		{"structured oneof wrong constraint", `oneof choice { option (common.oneof_input_rule) = { non_zero: true error_message: "bad" error_code: "BAD" }; string value = 1; }`, "requires a real oneof and required: true"},
		{"structured oneof mixed legacy", `oneof choice { option (common.oneof_input_rule) = { required: true error_message: "bad" error_code: "BAD" }; option (common.required_oneof_for_input) = true; string value = 1; }`, "cannot mix oneof_input_rule"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := filepath.Join(dir, strings.ReplaceAll(tc.name, " ", "_")+".proto")
			if err := os.WriteFile(fixture, []byte(strings.Replace(definitions, "FIELD", tc.field, 1)), 0o600); err != nil {
				t.Fatal(err)
			}
			command := exec.Command("protoc", "-I", dir, "--plugin=protoc-gen-ledger-validate="+plugin, "--ledger-validate_out="+dir, fixture)
			output, err := command.CombinedOutput()
			if err == nil || !strings.Contains(string(output), tc.want) || !strings.Contains(string(output), "common.Sample.") {
				t.Fatalf("expected %q for named field, got %v: %s", tc.want, err, output)
			}
		})
	}
	fixture := filepath.Join(dir, "positive.proto")
	fields := `string name = 1 [(common.non_zero_for_input) = true, (common.input_error_message) = "name is required", (common.input_error_code) = "NAME_REQUIRED"];
bytes key = 2 [(common.non_zero_for_input) = true, (common.input_error_message) = "key is required", (common.input_error_code) = "KEY_IS_REQUIRED"];
int32 count = 3 [(common.non_zero_for_input) = true, (common.input_error_message) = "count is required", (common.input_error_code) = "COUNT_IS_REQUIRED"];
bool enabled = 4 [(common.non_zero_for_input) = true, (common.input_error_message) = "enabled is required", (common.input_error_code) = "ENABLED_IS_REQUIRED"];
optional int32 limit = 5 [(common.non_zero_for_input) = true, (common.input_error_message) = "limit is required", (common.input_error_code) = "LIMIT_IS_REQUIRED"];`
	fields += `
Mode mode = 6 [(common.non_zero_for_input) = true, (common.input_error_message) = "mode is required", (common.input_error_code) = "MODE_IS_REQUIRED"];`
	fields += `
string reference = 7 [(common.max_bytes_for_input) = 4096, (common.input_error_message) = "reference too long", (common.input_error_code) = "REFERENCE_TOO_LONG"];
bytes public_key = 8 [(common.exact_bytes_for_input) = 32, (common.input_error_message) = "invalid key length", (common.input_error_code) = "INVALID_KEY_LENGTH"];`
	fields += `
optional string optional_max = 9 [(common.max_bytes_for_input) = 4, (common.input_error_message) = "optional_max too long", (common.input_error_code) = "OPTIONAL_MAX_TOO_LONG"];
optional string optional_exact = 10 [(common.exact_bytes_for_input) = 3, (common.input_error_message) = "invalid optional_exact length", (common.input_error_code) = "INVALID_OPTIONAL_EXACT_LENGTH"];
optional Mode required_mode = 11 [(common.required_for_input) = true, (common.input_error_message) = "required_mode is required", (common.input_error_code) = "REQUIRED_MODE_IS_REQUIRED"];
string epoch = 12 [(common.non_zero_for_input) = true, (common.max_bytes_for_input) = 128, (common.input_error_message) = "invalid epoch", (common.input_error_code) = "EPOCH_INVALID"];
optional string optional_name = 13 [(common.required_for_input) = true, (common.non_zero_for_input) = true, (common.max_bytes_for_input) = 8, (common.input_error_message) = "invalid optional name", (common.input_error_code) = "OPTIONAL_NAME_INVALID"];
bytes digest = 14 [(common.non_zero_for_input) = true, (common.exact_bytes_for_input) = 32, (common.input_error_message) = "invalid digest", (common.input_error_code) = "DIGEST_INVALID"];`
	fields += `
string color = 17 [(common.max_bytes_for_input) = 32, (common.input_error_message) = "color too long", (common.input_error_code) = "COLOR_TOO_LONG", (common.regex_for_input) = "^[A-Z]*$", (common.regex_input_error_message) = "invalid color", (common.regex_input_error_code) = "COLOR_INVALID"];
string endpoint = 18 [(common.url_for_input) = { schemes: "https" }, (common.input_error_message) = "invalid endpoint", (common.input_error_code) = "ENDPOINT_INVALID"];
string tag = 19 [(common.regex_for_input) = "^[A-Z]+$", (common.regex_input_error_message) = "invalid tag", (common.regex_input_error_code) = "TAG_INVALID"];`
	fields += `
string structured = 20 [(common.input_rules) = { non_zero: true error_message: "missing value" error_code: "STRUCTURED_REQUIRED" }, (common.input_rules) = { max_bytes: 8 error_message: "value too long" error_code: "STRUCTURED_TOO_LONG" }];`
	fields += `
string reserved = 25 [(common.input_rules) = { forbidden_strings: { values: "_" values: "_system" } error_message: "reserved value" error_code: "RESERVED_VALUE" }];`
	fields += `
Mode allowed_mode = 28 [(common.input_rules) = { allowed_enum_values: { names: "MODE_UNSPECIFIED" names: "MODE_ACTIVE" } error_message: "unsupported mode" error_code: "MODE_UNSUPPORTED" }];
optional Mode optional_allowed_mode = 29 [(common.input_rules) = { allowed_enum_values: { names: "MODE_ACTIVE" } error_message: "unsupported mode" error_code: "MODE_UNSUPPORTED" }];`
	fields += `
string address = 26 [(common.input_rules) = { regex: "^[a-z:]+$" error_message: "invalid char" error_code: "ADDRESS_INVALID_CHAR" }, (common.input_rules) = { regex: "^[a-z]+(:[a-z]+)*$" error_message: "empty segment" error_code: "ADDRESS_EMPTY_SEGMENT" }];`
	fields += `
repeated Child children = 21 [(common.validate_nested_for_input) = true];
map<string, Child> named_children = 27 [(common.validate_nested_for_input) = true, (common.map_key_input_rules) = { non_zero: true error_message: "child name required" error_code: "CHILD_NAME_REQUIRED" }, (common.map_key_input_rules) = { regex: "^[a-z]+$" error_message: "child name invalid" error_code: "CHILD_NAME_INVALID" }];
oneof nested_choice { Child child = 22 [(common.validate_nested_for_input) = true]; }
Child later = 24 [(common.validate_nested_for_input) = true];
Child earlier = 23 [(common.validate_nested_for_input) = true];`
	fields += `
oneof choice { option (common.required_oneof_for_input) = true; option (common.oneof_input_error_message) = "choice is required"; option (common.oneof_input_error_code) = "CHOICE_REQUIRED"; string text = 15; int32 number = 16; }`
	fields += `
oneof enum_choice {
  option (common.oneof_input_rule) = { required: true error_message: "choice is required" error_code: "CHOICE_REQUIRED" };
  Mode selected_mode = 30 [(common.input_rules) = { allowed_enum_values: { names: "MODE_ACTIVE" } error_message: "unsupported mode" error_code: "MODE_UNSUPPORTED" }];
  Child selected_child = 31 [(common.input_rules) = { required: true error_message: "child value required" error_code: "CHILD_VALUE_REQUIRED" }, (common.validate_nested_for_input) = true];
}`
	fields += `
string cron = 32 [(common.input_rules) = { cron_next_occurrence: true error_message: "invalid cron expression" error_code: "INVALID_CRON_EXPRESSION" error_reason: "INVALID_CRON_EXPRESSION" }];`
	if err := os.WriteFile(fixture, []byte(strings.Replace(definitions, "FIELD", fields, 1)), 0o600); err != nil {
		t.Fatal(err)
	}
	command := exec.Command("protoc", "-I", dir, "--plugin=protoc-gen-ledger-validate="+plugin, "--go_out="+dir, "--go_opt=module=github.com/formancehq/ledger/v3", "--ledger-validate_out="+dir, "--ledger-validate_opt=module=github.com/formancehq/ledger/v3", fixture)
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("generate non-zero checks: %v: %s", err, output)
	}
	generated, err := os.ReadFile(filepath.Join(dir, "internal", "proto", "commonpb", "positive_ledger_validate.pb.go"))
	if err != nil {
		t.Fatal(err)
	}
	hooks, err := os.ReadFile(filepath.Join(dir, "internal", "proto", "input_validation_hooks.pb.go"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(hooks), `var requiredInputValidatorNames = [...]string{`) || !strings.Contains(string(hooks), `"child_shape",`) {
		t.Errorf("generated required-hook manifest missing child_shape: %s", hooks)
	}
	if earlier, later := strings.Index(string(generated), "m.GetEarlier()"), strings.Index(string(generated), "m.GetLater()"); earlier < 0 || later < 0 || earlier > later {
		t.Errorf("nested validation must follow field-number order: earlier=%d later=%d", earlier, later)
	}
	for _, check := range []string{`m.Name == ""`, `len(m.Key) == 0`, `m.Count == 0`, `!m.Enabled`, `m.Limit == nil || *m.Limit == 0`, `m.Mode == 0`, `len(m.Reference) > 4096`, `len(m.PublicKey) != 32`, `len(m.GetOptionalMax()) > 4`, `len(m.GetOptionalExact()) != 3`, `m.Epoch == ""`, `len(m.Epoch) > 128`, `m.OptionalName == nil`, `m.OptionalName == nil || *m.OptionalName == ""`, `len(m.GetOptionalName()) > 8`, `len(m.Digest) == 0`, `len(m.Digest) != 32`, `m.GetChoice() == nil`, `len(m.Color) > 32`, `ledgerInputRegexSample_Color_`, `ledgerInputRegexSample_Tag_`, `ledgerInputRegexSample_Address_`, `proto.AddressInvalidChar`, `proto.AddressEmptySegment`, `proto.ValidInputURL(m.GetEndpoint()`, `proto.StructuredRequired`, `proto.StructuredTooLong`, `m.GetReserved() == "_" || m.GetReserved() == "_system"`, `m.GetAllowedMode() != Mode_MODE_UNSPECIFIED && m.GetAllowedMode() != Mode_MODE_ACTIVE`, `m.OptionalAllowedMode != nil && (m.GetOptionalAllowedMode() != Mode_MODE_ACTIVE)`, `func (m *Sample) ValidateInputLocal()`, `for _, child := range m.GetChildren()`, `if child := m.GetChild(); child != nil`, `child.ValidateInput()`, `const ChildInputValidator = "child_shape"`, `proto.ValidateRegisteredInput(ChildInputValidator, m)`, `maps.Keys(m.GetNamedChildren())`, `m.GetNamedChildren()[key]; child != nil`, `Rule: "map_key_non_zero"`, `Rule: "map_key_regex"`, `Rule: "allowed_enum_values"`} {
		if !strings.Contains(string(generated), check) {
			t.Errorf("generated validator missing %q: %s", check, generated)
		}
	}
	for _, check := range []string{
		`Message: "common.Sample", Path: "name", Rule: "non_zero"`,
		`Message: "common.Sample", Path: "reference", Rule: "max_bytes"`,
		`Message: "common.Sample", Path: "public_key", Rule: "exact_bytes"`,
		`Message: "common.Sample", Path: "required_mode", Rule: "required"`,
		`Message: "common.Sample", Path: "epoch", Rule: "non_zero"`,
		`Message: "common.Sample", Path: "epoch", Rule: "max_bytes"`,
		`Message: "common.Sample", Path: "optional_name", Rule: "required"`,
		`Message: "common.Sample", Path: "optional_name", Rule: "non_zero"`,
		`Message: "common.Sample", Path: "optional_name", Rule: "max_bytes"`,
		`Message: "common.Sample", Path: "digest", Rule: "exact_bytes"`,
		`Message: "common.Sample", Path: "choice", Rule: "required_oneof"`,
		`Message: "common.Sample", Path: "color", Rule: "regex"`,
		`Message: "common.Sample", Path: "endpoint", Rule: "url"`,
		`Message: "common.Sample", Path: "reserved", Rule: "forbidden_strings"`,
		`PublicMessage: "name is required"`,
		`PublicMessage: "reference too long"`,
	} {
		if !strings.Contains(string(generated), check) {
			t.Errorf("generated error missing %q: %s", check, generated)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "go.mod"), []byte("module github.com/formancehq/ledger/v3\n\ngo 1.26.0\n\nrequire google.golang.org/protobuf v1.36.11\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	errorSource, err := os.ReadFile("../../internal/proto/input_validation.go")
	if err != nil {
		t.Fatal(err)
	}
	errorDir := filepath.Join(dir, "internal", "proto")
	if err := os.MkdirAll(errorDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(errorDir, "input_validation.go"), errorSource, 0o600); err != nil {
		t.Fatal(err)
	}
	registrySource, err := os.ReadFile("../../internal/proto/input_validators.go")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(errorDir, "input_validators.go"), registrySource, 0o600); err != nil {
		t.Fatal(err)
	}
	kindSource, err := os.ReadFile("../../internal/proto/error_kind.go")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(errorDir, "error_kind.go"), kindSource, 0o600); err != nil {
		t.Fatal(err)
	}
	urlStub := `package proto
type InputURLRule struct { Schemes []string; AllowEmptyHost, SplitCommas, TrimSpace, ParseWithNetURL bool }
func ValidInputURL(string, InputURLRule) bool { return true }
func InputCronNextOccurrenceDetails(string) string { return "" }
`
	if err := os.WriteFile(filepath.Join(errorDir, "input_validation_url.go"), []byte(urlStub), 0o600); err != nil {
		t.Fatal(err)
	}
	compile := exec.Command("go", "test", "-mod=mod", "./...")
	compile.Dir = dir
	compile.Env = append(os.Environ(), "GOWORK=off")
	if output, err := compile.CombinedOutput(); err != nil {
		t.Fatalf("compile generated validators: %v: %s", err, output)
	}
}
