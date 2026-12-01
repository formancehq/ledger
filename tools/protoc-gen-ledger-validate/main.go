// protoc-gen-ledger-validate generates declared input presence and value checks.
package main

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"google.golang.org/protobuf/compiler/protogen"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/pluginpb"
)

const (
	requiredExtensionName          = "common.required_for_input"
	nonZeroExtensionName           = "common.non_zero_for_input"
	maxBytesExtensionName          = "common.max_bytes_for_input"
	exactBytesExtensionName        = "common.exact_bytes_for_input"
	errorMessageExtensionName      = "common.input_error_message"
	errorCodeExtensionName         = "common.input_error_code"
	requiredOneofExtensionName     = "common.required_oneof_for_input"
	oneofErrorMessageExtensionName = "common.oneof_input_error_message"
	oneofErrorCodeExtensionName    = "common.oneof_input_error_code"
)

type fieldRule struct {
	field        *protogen.Field
	required     bool
	nonZero      bool
	maxBytes     uint64
	exactBytes   uint64
	errorMessage string
	errorCode    string
}

type messageRules struct {
	message *protogen.Message
	fields  []fieldRule
	oneofs  []oneofRule
}

type oneofRule struct {
	oneof        *protogen.Oneof
	errorMessage string
	errorCode    string
}

func main() { protogen.Options{}.Run(generate) }

func generate(gen *protogen.Plugin) error {
	gen.SupportedFeatures = uint64(pluginpb.CodeGeneratorResponse_FEATURE_PROTO3_OPTIONAL)
	var requiredExtension, nonZeroExtension, maxBytesExtension, exactBytesExtension, errorMessageExtension, errorCodeExtension, requiredOneofExtension, oneofErrorMessageExtension, oneofErrorCodeExtension protoreflect.ExtensionDescriptor
	for _, file := range gen.Files {
		for _, candidate := range file.Extensions {
			switch string(candidate.Desc.FullName()) {
			case requiredExtensionName:
				requiredExtension = candidate.Desc
			case nonZeroExtensionName:
				nonZeroExtension = candidate.Desc
			case maxBytesExtensionName:
				maxBytesExtension = candidate.Desc
			case exactBytesExtensionName:
				exactBytesExtension = candidate.Desc
			case errorMessageExtensionName:
				errorMessageExtension = candidate.Desc
			case errorCodeExtensionName:
				errorCodeExtension = candidate.Desc
			case requiredOneofExtensionName:
				requiredOneofExtension = candidate.Desc
			case oneofErrorMessageExtensionName:
				oneofErrorMessageExtension = candidate.Desc
			case oneofErrorCodeExtensionName:
				oneofErrorCodeExtension = candidate.Desc
			}
		}
	}
	if requiredExtension == nil || nonZeroExtension == nil || maxBytesExtension == nil || exactBytesExtension == nil || errorMessageExtension == nil || errorCodeExtension == nil || requiredOneofExtension == nil || oneofErrorMessageExtension == nil || oneofErrorCodeExtension == nil {
		return fmt.Errorf("input validation extensions not found")
	}
	resolver := &protoregistry.Types{}
	codes := make(map[string]string)
	// These declarations share the Go package that receives generated error
	// types. Reject their names during generation, before emitting invalid Go.
	typeNames := map[string]string{
		"FieldError":      "internal/proto/input_validation.go",
		"ValidationError": "internal/proto/input_validation.go",
		"ErrorKind":       "internal/proto/error_kind.go",
	}
	for _, kind := range []string{"Validation", "NotFound", "AlreadyExists", "Conflict", "Precondition", "Unavailable", "Unauthenticated", "PermissionDenied", "Internal", "ResourceExhausted"} {
		typeNames["Kind"+kind] = "internal/proto/error_kind.go"
	}
	if err := resolver.RegisterExtension(dynamicpb.NewExtensionType(requiredExtension)); err != nil {
		return fmt.Errorf("register extension: %w", err)
	}
	if err := resolver.RegisterExtension(dynamicpb.NewExtensionType(nonZeroExtension)); err != nil {
		return fmt.Errorf("register extension: %w", err)
	}
	for _, extension := range []protoreflect.ExtensionDescriptor{maxBytesExtension, exactBytesExtension, errorMessageExtension, errorCodeExtension, requiredOneofExtension, oneofErrorMessageExtension, oneofErrorCodeExtension} {
		if err := resolver.RegisterExtension(dynamicpb.NewExtensionType(extension)); err != nil {
			return fmt.Errorf("register extension: %w", err)
		}
	}
	for _, file := range gen.Files {
		if !file.Generate {
			continue
		}
		var messages []messageRules
		var visit func(*protogen.Message) error
		visit = func(message *protogen.Message) error {
			if message.Desc.IsMapEntry() {
				return nil
			}
			var fields []fieldRule
			for _, field := range message.Fields {
				present, required, err := readRule(field, requiredExtension, resolver)
				if err != nil {
					return err
				}
				nonZeroPresent, nonZero, err := readRule(field, nonZeroExtension, resolver)
				if err != nil {
					return err
				}
				maxPresent, maxBytes, err := readUintRule(field, maxBytesExtension, resolver)
				if err != nil {
					return err
				}
				exactPresent, exactBytes, err := readUintRule(field, exactBytesExtension, resolver)
				if err != nil {
					return err
				}
				messagePresent, errorMessage, err := readStringRule(field, errorMessageExtension, resolver)
				if err != nil {
					return err
				}
				codePresent, errorCode, err := readStringRule(field, errorCodeExtension, resolver)
				if err != nil {
					return err
				}
				if present && !required {
					return fmt.Errorf("%s: required_for_input=false is invalid; remove the annotation", field.Desc.FullName())
				}
				if nonZeroPresent && !nonZero {
					return fmt.Errorf("%s: non_zero_for_input=false is invalid; remove the annotation", field.Desc.FullName())
				}
				if !present && !nonZeroPresent && !maxPresent && !exactPresent {
					if messagePresent || codePresent {
						return fmt.Errorf("%s: input error declaration requires an input validation rule", field.Desc.FullName())
					}
					continue
				}
				if maxPresent && maxBytes == 0 || exactPresent && exactBytes == 0 {
					return fmt.Errorf("%s: byte limit must be positive", field.Desc.FullName())
				}
				if maxPresent && exactPresent {
					return fmt.Errorf("%s: max_bytes_for_input and exact_bytes_for_input cannot be combined", field.Desc.FullName())
				}
				if (maxPresent || exactPresent) && field.Desc.Kind() != protoreflect.StringKind && field.Desc.Kind() != protoreflect.BytesKind {
					return fmt.Errorf("%s: byte limit requires a string or bytes field", field.Desc.FullName())
				}
				if field.Desc.IsList() || field.Desc.IsMap() || field.Desc.ContainingOneof() != nil && !field.Desc.ContainingOneof().IsSynthetic() {
					return fmt.Errorf("%s: input validation requires a singular field outside a oneof", field.Desc.FullName())
				}
				if present && !field.Desc.HasPresence() {
					return fmt.Errorf("%s: required_for_input requires a singular field with explicit presence outside a oneof (use optional or a message)", field.Desc.FullName())
				}
				if nonZeroPresent && (field.Desc.Kind() == protoreflect.MessageKind || field.Desc.Kind() == protoreflect.GroupKind) {
					return fmt.Errorf("%s: non_zero_for_input requires a scalar field", field.Desc.FullName())
				}
				if !messagePresent || errorMessage == "" {
					return fmt.Errorf("%s: input validation requires a non-empty input_error_message", field.Desc.FullName())
				}
				if !codePresent || errorCode == "" {
					return fmt.Errorf("%s: input validation requires a non-empty input_error_code", field.Desc.FullName())
				}
				if err := registerErrorCode(field.Desc.FullName(), errorCode, errorMessage, codes, typeNames); err != nil {
					return err
				}
				fields = append(fields, fieldRule{field: field, required: present, nonZero: nonZeroPresent, maxBytes: maxBytes, exactBytes: exactBytes, errorMessage: errorMessage, errorCode: errorCode})
			}
			var oneofs []oneofRule
			for _, oneof := range message.Oneofs {
				present, required, err := readBoolOption(oneof.Desc, requiredOneofExtension, resolver)
				if err != nil {
					return err
				}
				messagePresent, errorMessage, err := readStringOption(oneof.Desc, oneofErrorMessageExtension, resolver)
				if err != nil {
					return err
				}
				codePresent, errorCode, err := readStringOption(oneof.Desc, oneofErrorCodeExtension, resolver)
				if err != nil {
					return err
				}
				if !present {
					if messagePresent || codePresent {
						return fmt.Errorf("%s: oneof input error declaration requires a required oneof rule", oneof.Desc.FullName())
					}
					continue
				}
				if !required || oneof.Desc.IsSynthetic() {
					return fmt.Errorf("%s: required_oneof_for_input requires a real oneof and true value", oneof.Desc.FullName())
				}
				if !messagePresent || errorMessage == "" {
					return fmt.Errorf("%s: required oneof requires a non-empty oneof_input_error_message", oneof.Desc.FullName())
				}
				if !codePresent || errorCode == "" {
					return fmt.Errorf("%s: required oneof requires a non-empty oneof_input_error_code", oneof.Desc.FullName())
				}
				if err := registerErrorCode(oneof.Desc.FullName(), errorCode, errorMessage, codes, typeNames); err != nil {
					return err
				}
				oneofs = append(oneofs, oneofRule{oneof, errorMessage, errorCode})
			}
			if len(fields) > 0 || len(oneofs) > 0 {
				for _, field := range message.Fields {
					if field.GoName == "ValidateInput" {
						return fmt.Errorf("%s: field name collides with generated ValidateInput method", field.Desc.FullName())
					}
				}
				for _, oneof := range message.Oneofs {
					if !oneof.Desc.IsSynthetic() && oneof.GoName == "ValidateInput" {
						return fmt.Errorf("%s: oneof name collides with generated ValidateInput method", oneof.Desc.FullName())
					}
				}
				slices.SortFunc(fields, func(a, b fieldRule) int { return int(a.field.Desc.Number() - b.field.Desc.Number()) })
				messages = append(messages, messageRules{message, fields, oneofs})
			}
			for _, nested := range message.Messages {
				if err := visit(nested); err != nil {
					return err
				}
			}
			return nil
		}
		for _, message := range file.Messages {
			if err := visit(message); err != nil {
				return err
			}
		}
		if len(messages) == 0 {
			continue
		}
		g := gen.NewGeneratedFile(file.GeneratedFilenamePrefix+"_ledger_validate.pb.go", file.GoImportPath)
		g.P("// Code generated by protoc-gen-ledger-validate. DO NOT EDIT.")
		g.P("package ", file.GoPackageName)
		for _, item := range messages {
			if len(item.oneofs) > 0 {
				g.P("// ValidateInput checks declared input requirements on this message.")
			} else {
				g.P("// ValidateInput checks declared direct-field input requirements.")
			}
			g.P("func (m *", item.message.GoIdent.GoName, ") ValidateInput() ", g.QualifiedGoIdent(protogen.GoIdent{GoName: "ValidationError", GoImportPath: "github.com/formancehq/ledger/v3/internal/proto"}), " {")
			for _, rule := range item.fields {
				emitCheck := func(condition, errorRule string) {
					g.P("if m == nil || ", condition, " {")
					g.P("return &", g.QualifiedGoIdent(protogen.GoIdent{GoName: errorTypeName(rule.errorCode), GoImportPath: "github.com/formancehq/ledger/v3/internal/proto"}), "{FieldError: ", g.QualifiedGoIdent(protogen.GoIdent{GoName: "FieldError", GoImportPath: "github.com/formancehq/ledger/v3/internal/proto"}), "{Message: ", fmt.Sprintf("%q", item.message.Desc.FullName()), ", Path: ", fmt.Sprintf("%q", rule.field.Desc.Name()), ", Rule: ", fmt.Sprintf("%q", errorRule), ", PublicMessage: ", fmt.Sprintf("%q", rule.errorMessage), ", Code: ", fmt.Sprintf("%q", rule.errorCode), "}}")
					g.P("}")
				}
				if rule.required {
					emitCheck("m."+rule.field.GoName+" == nil", "required")
				}
				if rule.nonZero {
					emitCheck(nonZeroCondition(rule.field), "non_zero")
				}
				lengthValue := "m." + rule.field.GoName
				if rule.field.Desc.Kind() == protoreflect.StringKind && rule.field.Desc.HasPresence() {
					lengthValue = "m.Get" + rule.field.GoName + "()"
				}
				if rule.maxBytes > 0 {
					emitCheck(fmt.Sprintf("len(%s) > %d", lengthValue, rule.maxBytes), "max_bytes")
				}
				if rule.exactBytes > 0 {
					emitCheck(fmt.Sprintf("len(%s) != %d", lengthValue, rule.exactBytes), "exact_bytes")
				}
			}
			for _, rule := range item.oneofs {
				g.P("if m == nil || m.Get", rule.oneof.GoName, "() == nil {")
				g.P("return &", g.QualifiedGoIdent(protogen.GoIdent{GoName: errorTypeName(rule.errorCode), GoImportPath: "github.com/formancehq/ledger/v3/internal/proto"}), "{FieldError: ", g.QualifiedGoIdent(protogen.GoIdent{GoName: "FieldError", GoImportPath: "github.com/formancehq/ledger/v3/internal/proto"}), "{Message: ", fmt.Sprintf("%q", item.message.Desc.FullName()), ", Path: ", fmt.Sprintf("%q", rule.oneof.Desc.Name()), ", Rule: \"required_oneof\", PublicMessage: ", fmt.Sprintf("%q", rule.errorMessage), ", Code: ", fmt.Sprintf("%q", rule.errorCode), "}}")
				g.P("}")
			}
			g.P("return nil")
			g.P("}")
		}
	}
	if len(codes) > 0 {
		g := gen.NewGeneratedFile("github.com/formancehq/ledger/v3/internal/proto/input_validation_errors.pb.go", "github.com/formancehq/ledger/v3/internal/proto")
		g.P("// Code generated by protoc-gen-ledger-validate. DO NOT EDIT.")
		g.P("package proto")
		for _, code := range slices.Sorted(maps.Keys(codes)) {
			name := errorTypeName(code)
			g.P("type ", name, " struct { FieldError }")
			g.P("func (e *", name, ") Unwrap() error { return &e.FieldError }")
		}
	}
	return nil
}

func errorTypeName(code string) string {
	var name strings.Builder
	for _, part := range strings.Split(code, "_") {
		name.WriteString(strings.ToUpper(part[:1]))
		name.WriteString(strings.ToLower(part[1:]))
	}
	return name.String()
}

func registerErrorCode(name protoreflect.FullName, code, message string, codes, typeNames map[string]string) error {
	for _, part := range strings.Split(code, "_") {
		if part == "" || part[0] < 'A' || part[0] > 'Z' || strings.Trim(part, "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789") != "" {
			return fmt.Errorf("%s: input_error_code must be UPPER_SNAKE_CASE", name)
		}
	}
	if previous, exists := codes[code]; exists && previous != message {
		return fmt.Errorf("%s: input_error_code %s has conflicting public messages", name, code)
	}
	if previous, exists := typeNames[errorTypeName(code)]; exists && previous != code {
		return fmt.Errorf("%s: input_error_code %s collides with Go name %s (%s)", name, code, errorTypeName(code), previous)
	}
	codes[code] = message
	typeNames[errorTypeName(code)] = code
	return nil
}

func nonZeroCondition(field *protogen.Field) string {
	value := "m." + field.GoName
	missing := ""
	switch field.Desc.Kind() {
	case protoreflect.StringKind:
		missing = value + ` == ""`
	case protoreflect.BytesKind:
		missing = "len(" + value + ") == 0"
	case protoreflect.BoolKind:
		missing = "!" + value
	default:
		missing = value + " == 0"
	}
	if field.Desc.HasPresence() && field.Desc.Kind() != protoreflect.BytesKind {
		return value + " == nil || " + nonZeroConditionValue(field, "*"+value)
	}
	return missing
}

func nonZeroConditionValue(field *protogen.Field, value string) string {
	switch field.Desc.Kind() {
	case protoreflect.StringKind:
		return value + ` == ""`
	case protoreflect.BoolKind:
		return "!" + value
	default:
		return value + " == 0"
	}
}

func readRule(field *protogen.Field, extension protoreflect.ExtensionDescriptor, resolver *protoregistry.Types) (bool, bool, error) {
	return readBoolOption(field.Desc, extension, resolver)
}

func readBoolOption(desc protoreflect.Descriptor, extension protoreflect.ExtensionDescriptor, resolver *protoregistry.Types) (bool, bool, error) {
	present, value, err := readOption(desc, extension, resolver)
	if err != nil || !present {
		return present, false, err
	}
	return present, value.Bool(), err
}

func readUintRule(field *protogen.Field, extension protoreflect.ExtensionDescriptor, resolver *protoregistry.Types) (bool, uint64, error) {
	present, value, err := readOption(field.Desc, extension, resolver)
	if err != nil || !present {
		return present, 0, err
	}
	return present, value.Uint(), err
}

func readStringRule(field *protogen.Field, extension protoreflect.ExtensionDescriptor, resolver *protoregistry.Types) (bool, string, error) {
	return readStringOption(field.Desc, extension, resolver)
}

func readStringOption(desc protoreflect.Descriptor, extension protoreflect.ExtensionDescriptor, resolver *protoregistry.Types) (bool, string, error) {
	present, value, err := readOption(desc, extension, resolver)
	if err != nil || !present {
		return present, "", err
	}
	return present, value.String(), nil
}

func readOption(desc protoreflect.Descriptor, extension protoreflect.ExtensionDescriptor, resolver *protoregistry.Types) (bool, protoreflect.Value, error) {
	opts := desc.Options()
	if opts == nil {
		return false, protoreflect.Value{}, nil
	}
	raw, err := proto.Marshal(opts)
	if err != nil {
		return false, protoreflect.Value{}, fmt.Errorf("%s: marshal options: %w", desc.FullName(), err)
	}
	resolved := dynamicpb.NewMessage(opts.ProtoReflect().Descriptor())
	if err := (proto.UnmarshalOptions{Resolver: resolver}).Unmarshal(raw, resolved); err != nil {
		return false, protoreflect.Value{}, fmt.Errorf("%s: parse options: %w", desc.FullName(), err)
	}
	resolvedExtension := dynamicpb.NewExtensionType(extension).TypeDescriptor()
	if !resolved.Has(resolvedExtension) {
		return false, protoreflect.Value{}, nil
	}
	return true, resolved.Get(resolvedExtension), nil
}
