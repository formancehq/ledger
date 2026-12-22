// protoc-gen-ledger-validate generates declared input presence and value checks.
package main

import (
	"fmt"
	"maps"
	"regexp"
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
	regexExtensionName             = "common.regex_for_input"
	regexErrorMessageExtensionName = "common.regex_input_error_message"
	regexErrorCodeExtensionName    = "common.regex_input_error_code"
	urlExtensionName               = "common.url_for_input"
	requiredOneofExtensionName     = "common.required_oneof_for_input"
	oneofErrorMessageExtensionName = "common.oneof_input_error_message"
	oneofErrorCodeExtensionName    = "common.oneof_input_error_code"
	inputRulesExtensionName        = "common.input_rules"
	mapKeyRulesExtensionName       = "common.map_key_input_rules"
	oneofInputRuleExtensionName    = "common.oneof_input_rule"
	validateNestedExtensionName    = "common.validate_nested_for_input"
	customInputExtensionName       = "common.custom_input_validator"
	utf8InputExtensionName         = "common.utf8_input_rule"
)

type fieldRule struct {
	field              *protogen.Field
	required           bool
	nonZero            bool
	maxBytes           uint64
	exactBytes         uint64
	regex              string
	regexMessage       string
	regexCode          string
	url                *urlRule
	forbidden          []string
	allowedEnum        []protogen.GoIdent
	semverOrLatest     bool
	cronNextOccurrence bool
	errorMessage       string
	errorCode          string
	errorReason        string
}

type urlRule struct {
	schemes         []string
	allowEmptyHost  bool
	splitCommas     bool
	trimSpace       bool
	parseWithNetURL bool
}

type messageRules struct {
	message *protogen.Message
	fields  []fieldRule
	mapKeys []mapKeyRules
	oneofs  []oneofRule
	nested  []*protogen.Field
	custom  string
	utf8    *fieldRule
}

type mapKeyRules struct {
	field *protogen.Field
	rules []fieldRule
}

type oneofRule struct {
	oneof        *protogen.Oneof
	errorMessage string
	errorCode    string
}

func main() { protogen.Options{}.Run(generate) }

func generate(gen *protogen.Plugin) error {
	gen.SupportedFeatures = uint64(pluginpb.CodeGeneratorResponse_FEATURE_PROTO3_OPTIONAL)
	var requiredExtension, nonZeroExtension, maxBytesExtension, exactBytesExtension, errorMessageExtension, errorCodeExtension, regexExtension, regexErrorMessageExtension, regexErrorCodeExtension, urlExtension, requiredOneofExtension, oneofErrorMessageExtension, oneofErrorCodeExtension, inputRulesExtension, mapKeyRulesExtension, oneofInputRuleExtension, validateNestedExtension, customInputExtension, utf8InputExtension protoreflect.ExtensionDescriptor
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
			case regexExtensionName:
				regexExtension = candidate.Desc
			case regexErrorMessageExtensionName:
				regexErrorMessageExtension = candidate.Desc
			case regexErrorCodeExtensionName:
				regexErrorCodeExtension = candidate.Desc
			case urlExtensionName:
				urlExtension = candidate.Desc
			case requiredOneofExtensionName:
				requiredOneofExtension = candidate.Desc
			case oneofErrorMessageExtensionName:
				oneofErrorMessageExtension = candidate.Desc
			case oneofErrorCodeExtensionName:
				oneofErrorCodeExtension = candidate.Desc
			case inputRulesExtensionName:
				inputRulesExtension = candidate.Desc
			case mapKeyRulesExtensionName:
				mapKeyRulesExtension = candidate.Desc
			case oneofInputRuleExtensionName:
				oneofInputRuleExtension = candidate.Desc
			case validateNestedExtensionName:
				validateNestedExtension = candidate.Desc
			case customInputExtensionName:
				customInputExtension = candidate.Desc
			case utf8InputExtensionName:
				utf8InputExtension = candidate.Desc
			}
		}
	}
	if requiredExtension == nil || nonZeroExtension == nil || maxBytesExtension == nil || exactBytesExtension == nil || errorMessageExtension == nil || errorCodeExtension == nil || regexExtension == nil || regexErrorMessageExtension == nil || regexErrorCodeExtension == nil || urlExtension == nil || requiredOneofExtension == nil || oneofErrorMessageExtension == nil || oneofErrorCodeExtension == nil {
		return fmt.Errorf("input validation extensions not found")
	}
	resolver := &protoregistry.Types{}
	codes := make(map[string]string)
	reasons := make(map[string]string)
	customValidators := make(map[string]string)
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
	for _, extension := range []protoreflect.ExtensionDescriptor{maxBytesExtension, exactBytesExtension, errorMessageExtension, errorCodeExtension, regexExtension, regexErrorMessageExtension, regexErrorCodeExtension, urlExtension, requiredOneofExtension, oneofErrorMessageExtension, oneofErrorCodeExtension, inputRulesExtension, mapKeyRulesExtension, oneofInputRuleExtension, validateNestedExtension, customInputExtension, utf8InputExtension} {
		if extension == nil {
			continue
		}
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
			var custom string
			utf8Rule, err := readMessageUTF8Rule(message, utf8InputExtension, resolver)
			if err != nil {
				return err
			}
			if utf8Rule != nil {
				if err := registerErrorCode(message.Desc.FullName(), utf8Rule.errorCode, utf8Rule.errorMessage, codes, typeNames); err != nil {
					return err
				}
			}
			if customInputExtension != nil {
				present, value, err := readStringOption(message.Desc, customInputExtension, resolver)
				if err != nil {
					return err
				}
				if present {
					if !regexp.MustCompile(`^[a-z][a-z0-9_]*$`).MatchString(value) {
						return fmt.Errorf("%s.custom_input_validator: must be a non-empty snake_case identifier", message.Desc.FullName())
					}
					if previous, exists := customValidators[value]; exists {
						return fmt.Errorf("%s.custom_input_validator: %q is already used by %s", message.Desc.FullName(), value, previous)
					}
					customValidators[value] = string(message.Desc.FullName())
					custom = value
				}
			}
			var fields []fieldRule
			var mapKeys []mapKeyRules
			var nestedFields []*protogen.Field
			for _, field := range message.Fields {
				nestedPresent, nested, err := readRule(field, validateNestedExtension, resolver)
				if err != nil {
					return err
				}
				if nestedPresent {
					if !nested {
						return fmt.Errorf("%s: validate_nested_for_input=false is invalid; remove the annotation", field.Desc.FullName())
					}
					if field.Desc.Kind() != protoreflect.MessageKind || field.Desc.IsMap() && field.Desc.MapValue().Kind() != protoreflect.MessageKind {
						return fmt.Errorf("%s: validate_nested_for_input requires a message field, repeated message field, or map with message values", field.Desc.FullName())
					}
					nestedFields = append(nestedFields, field)
				}
				keyRules, err := readStructuredMapKeyRules(field, mapKeyRulesExtension, resolver)
				if err != nil {
					return err
				}
				if len(keyRules) > 0 {
					for _, rule := range keyRules {
						if err := registerErrorCode(field.Desc.FullName(), rule.errorCode, rule.errorMessage, codes, typeNames); err != nil {
							return err
						}
						if rule.errorReason != "" {
							if previous := reasons[rule.errorCode]; previous != "" && previous != rule.errorReason {
								return fmt.Errorf("%s: conflicting public reasons for %s", field.Desc.FullName(), rule.errorCode)
							}
							reasons[rule.errorCode] = rule.errorReason
						}
					}
					mapKeys = append(mapKeys, mapKeyRules{field: field, rules: keyRules})
				}
				structured, err := readStructuredFieldRules(field, inputRulesExtension, resolver)
				if err != nil {
					return err
				}
				for _, rule := range structured {
					if err := registerErrorCode(field.Desc.FullName(), rule.errorCode, rule.errorMessage, codes, typeNames); err != nil {
						return err
					}
					if rule.errorReason != "" {
						if previous := reasons[rule.errorCode]; previous != "" && previous != rule.errorReason {
							return fmt.Errorf("%s: conflicting public reasons for %s", field.Desc.FullName(), rule.errorCode)
						}
						reasons[rule.errorCode] = rule.errorReason
					}
					fields = append(fields, rule)
				}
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
				regexPresent, regexPattern, err := readStringRule(field, regexExtension, resolver)
				if err != nil {
					return err
				}
				regexMessagePresent, regexMessage, err := readStringRule(field, regexErrorMessageExtension, resolver)
				if err != nil {
					return err
				}
				regexCodePresent, regexCode, err := readStringRule(field, regexErrorCodeExtension, resolver)
				if err != nil {
					return err
				}
				urlPresent, url, err := readURLRule(field, urlExtension, resolver)
				if err != nil {
					return err
				}
				if len(structured) > 0 && (present || nonZeroPresent || maxPresent || exactPresent || regexPresent || urlPresent || messagePresent || codePresent || regexMessagePresent || regexCodePresent) {
					return fmt.Errorf("%s: cannot mix input_rules with legacy input annotations", field.Desc.FullName())
				}
				if present && !required {
					return fmt.Errorf("%s: required_for_input=false is invalid; remove the annotation", field.Desc.FullName())
				}
				if nonZeroPresent && !nonZero {
					return fmt.Errorf("%s: non_zero_for_input=false is invalid; remove the annotation", field.Desc.FullName())
				}
				if !present && !nonZeroPresent && !maxPresent && !exactPresent && !regexPresent && !urlPresent {
					if messagePresent || codePresent || regexMessagePresent || regexCodePresent {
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
				if (regexPresent || urlPresent) && field.Desc.Kind() != protoreflect.StringKind {
					return fmt.Errorf("%s: regex and URL rules require a string field", field.Desc.FullName())
				}
				if regexPresent {
					if regexPattern == "" {
						return fmt.Errorf("%s: regex_for_input must be non-empty", field.Desc.FullName())
					}
					if _, err := regexp.Compile(regexPattern); err != nil {
						return fmt.Errorf("%s: invalid regex_for_input: %w", field.Desc.FullName(), err)
					}
					if !regexMessagePresent || regexMessage == "" || !regexCodePresent || regexCode == "" {
						return fmt.Errorf("%s: regex rule requires regex_input_error_message and regex_input_error_code", field.Desc.FullName())
					}
					if err := registerErrorCode(field.Desc.FullName(), regexCode, regexMessage, codes, typeNames); err != nil {
						return err
					}
				} else if regexMessagePresent || regexCodePresent {
					return fmt.Errorf("%s: regex error declaration requires regex_for_input", field.Desc.FullName())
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
				baseRule := present || nonZeroPresent || maxPresent || exactPresent || urlPresent
				if !baseRule && (messagePresent || codePresent) {
					return fmt.Errorf("%s: input error declaration requires a non-regex input validation rule", field.Desc.FullName())
				}
				if baseRule && (!messagePresent || errorMessage == "") {
					return fmt.Errorf("%s: input validation requires a non-empty input_error_message", field.Desc.FullName())
				}
				if baseRule && (!codePresent || errorCode == "") {
					return fmt.Errorf("%s: input validation requires a non-empty input_error_code", field.Desc.FullName())
				}
				if messagePresent || codePresent {
					if err := registerErrorCode(field.Desc.FullName(), errorCode, errorMessage, codes, typeNames); err != nil {
						return err
					}
				}
				fields = append(fields, fieldRule{field: field, required: present, nonZero: nonZeroPresent, maxBytes: maxBytes, exactBytes: exactBytes, regex: regexPattern, regexMessage: regexMessage, regexCode: regexCode, url: url, errorMessage: errorMessage, errorCode: errorCode})
			}
			var oneofs []oneofRule
			for _, oneof := range message.Oneofs {
				structured, err := readStructuredOneofRule(oneof, oneofInputRuleExtension, resolver)
				if err != nil {
					return err
				}
				if structured != nil {
					if err := registerErrorCode(oneof.Desc.FullName(), structured.errorCode, structured.errorMessage, codes, typeNames); err != nil {
						return err
					}
					oneofs = append(oneofs, *structured)
				}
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
				if structured != nil && (present || messagePresent || codePresent) {
					return fmt.Errorf("%s: cannot mix oneof_input_rule with legacy oneof annotations", oneof.Desc.FullName())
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
			if len(fields) > 0 || len(mapKeys) > 0 || len(oneofs) > 0 || len(nestedFields) > 0 || custom != "" || utf8Rule != nil {
				for _, field := range message.Fields {
					if field.GoName == "ValidateInput" || field.GoName == "ValidateInputLocal" {
						return fmt.Errorf("%s: field name collides with generated %s method", field.Desc.FullName(), field.GoName)
					}
				}
				for _, oneof := range message.Oneofs {
					if !oneof.Desc.IsSynthetic() && (oneof.GoName == "ValidateInput" || oneof.GoName == "ValidateInputLocal") {
						return fmt.Errorf("%s: oneof name collides with generated %s method", oneof.Desc.FullName(), oneof.GoName)
					}
				}
				slices.SortStableFunc(fields, func(a, b fieldRule) int { return int(a.field.Desc.Number() - b.field.Desc.Number()) })
				slices.SortFunc(mapKeys, func(a, b mapKeyRules) int { return int(a.field.Desc.Number() - b.field.Desc.Number()) })
				slices.SortFunc(nestedFields, func(a, b *protogen.Field) int { return int(a.Desc.Number() - b.Desc.Number()) })
				messages = append(messages, messageRules{message: message, fields: fields, mapKeys: mapKeys, oneofs: oneofs, nested: nestedFields, custom: custom, utf8: utf8Rule})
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
			if item.custom != "" {
				g.P("// ", item.message.GoIdent.GoName, "InputValidator names the custom input check for this message.")
				g.P("const ", item.message.GoIdent.GoName, "InputValidator = ", fmt.Sprintf("%q", item.custom))
			}
			for ruleIndex, rule := range item.fields {
				if rule.regex != "" {
					g.P("var ", regexVariable(item.message, rule.field, ruleIndex), " = ", g.QualifiedGoIdent(protogen.GoIdent{GoName: "MustCompile", GoImportPath: "regexp"}), "(", fmt.Sprintf("%q", rule.regex), ")")
				}
			}
			for _, mapRule := range item.mapKeys {
				for ruleIndex, rule := range mapRule.rules {
					if rule.regex != "" {
						g.P("var ", regexVariable(item.message, mapRule.field, ruleIndex), " = ", g.QualifiedGoIdent(protogen.GoIdent{GoName: "MustCompile", GoImportPath: "regexp"}), "(", fmt.Sprintf("%q", rule.regex), ")")
					}
				}
			}
		}
		for _, item := range messages {
			localMethod := "ValidateInput"
			if len(item.nested) > 0 || item.custom != "" {
				localMethod = "ValidateInputLocal"
			}
			if len(item.oneofs) > 0 {
				g.P("// ", localMethod, " checks declared input requirements on this message.")
			} else {
				g.P("// ", localMethod, " checks declared direct-field input requirements.")
			}
			g.P("func (m *", item.message.GoIdent.GoName, ") ", localMethod, "() ", g.QualifiedGoIdent(protogen.GoIdent{GoName: "ValidationError", GoImportPath: "github.com/formancehq/ledger/v3/internal/proto"}), " {")
			if item.utf8 != nil {
				g.P("if m != nil && !", g.QualifiedGoIdent(protogen.GoIdent{GoName: "ValidInputUTF8", GoImportPath: "github.com/formancehq/ledger/v3/internal/proto"}), "(m.ProtoReflect()) {")
				g.P("return &", g.QualifiedGoIdent(protogen.GoIdent{GoName: errorTypeName(item.utf8.errorCode), GoImportPath: "github.com/formancehq/ledger/v3/internal/proto"}), "{FieldError: ", g.QualifiedGoIdent(protogen.GoIdent{GoName: "FieldError", GoImportPath: "github.com/formancehq/ledger/v3/internal/proto"}), "{Message: ", fmt.Sprintf("%q", item.message.Desc.FullName()), ", Rule: \"valid_utf8\", PublicMessage: ", fmt.Sprintf("%q", item.utf8.errorMessage), ", Code: ", fmt.Sprintf("%q", item.utf8.errorCode), "}}")
				g.P("}")
			}
			for ruleIndex, rule := range item.fields {
				oneof := rule.field.Desc.ContainingOneof()
				if oneof != nil && !oneof.IsSynthetic() {
					g.P("if _, selected := m.Get", rule.field.Oneof.GoName, "().(*", item.message.GoIdent.GoName, "_", rule.field.GoName, "); selected {")
				}
				emitCheck := func(condition, errorRule, code, message string) {
					if oneof != nil && !oneof.IsSynthetic() {
						g.P("if ", condition, " {")
					} else {
						g.P("if m == nil || ", condition, " {")
					}
					g.P("return &", g.QualifiedGoIdent(protogen.GoIdent{GoName: errorTypeName(code), GoImportPath: "github.com/formancehq/ledger/v3/internal/proto"}), "{FieldError: ", g.QualifiedGoIdent(protogen.GoIdent{GoName: "FieldError", GoImportPath: "github.com/formancehq/ledger/v3/internal/proto"}), "{Message: ", fmt.Sprintf("%q", item.message.Desc.FullName()), ", Path: ", fmt.Sprintf("%q", rule.field.Desc.Name()), ", Rule: ", fmt.Sprintf("%q", errorRule), ", PublicMessage: ", fmt.Sprintf("%q", message), ", Code: ", fmt.Sprintf("%q", code), "}}")
					g.P("}")
				}
				if rule.required {
					condition := "m." + rule.field.GoName + " == nil"
					if oneof != nil && !oneof.IsSynthetic() {
						condition = "m.Get" + rule.field.GoName + "() == nil"
					}
					emitCheck(condition, "required", rule.errorCode, rule.errorMessage)
				}
				if rule.nonZero {
					emitCheck(nonZeroCondition(rule.field), "non_zero", rule.errorCode, rule.errorMessage)
				}
				lengthValue := "m." + rule.field.GoName
				if rule.field.Desc.Kind() == protoreflect.StringKind && rule.field.Desc.HasPresence() {
					lengthValue = "m.Get" + rule.field.GoName + "()"
				}
				if rule.maxBytes > 0 {
					emitCheck(fmt.Sprintf("len(%s) > %d", lengthValue, rule.maxBytes), "max_bytes", rule.errorCode, rule.errorMessage)
				}
				if rule.exactBytes > 0 {
					emitCheck(fmt.Sprintf("len(%s) != %d", lengthValue, rule.exactBytes), "exact_bytes", rule.errorCode, rule.errorMessage)
				}
				if rule.url != nil {
					url := rule.url
					condition := fmt.Sprintf("!%s(m.Get%s(), %s{Schemes: %#v, AllowEmptyHost: %t, SplitCommas: %t, TrimSpace: %t, ParseWithNetURL: %t})", g.QualifiedGoIdent(protogen.GoIdent{GoName: "ValidInputURL", GoImportPath: "github.com/formancehq/ledger/v3/internal/proto"}), rule.field.GoName, g.QualifiedGoIdent(protogen.GoIdent{GoName: "InputURLRule", GoImportPath: "github.com/formancehq/ledger/v3/internal/proto"}), url.schemes, url.allowEmptyHost, url.splitCommas, url.trimSpace, url.parseWithNetURL)
					emitCheck(condition, "url", rule.errorCode, rule.errorMessage)
				}
				if rule.regex != "" {
					emitCheck("!"+regexVariable(item.message, rule.field, ruleIndex)+".MatchString(m.Get"+rule.field.GoName+"())", "regex", rule.regexCode, rule.regexMessage)
				}
				if len(rule.forbidden) > 0 {
					conditions := make([]string, 0, len(rule.forbidden))
					for _, value := range rule.forbidden {
						conditions = append(conditions, "m.Get"+rule.field.GoName+"() == "+fmt.Sprintf("%q", value))
					}
					emitCheck(strings.Join(conditions, " || "), "forbidden_strings", rule.errorCode, rule.errorMessage)
				}
				if len(rule.allowedEnum) > 0 {
					conditions := make([]string, 0, len(rule.allowedEnum))
					for _, value := range rule.allowedEnum {
						conditions = append(conditions, "m.Get"+rule.field.GoName+"() != "+g.QualifiedGoIdent(value))
					}
					condition := strings.Join(conditions, " && ")
					if rule.field.Desc.HasPresence() && (oneof == nil || oneof.IsSynthetic()) {
						condition = "m." + rule.field.GoName + " != nil && (" + condition + ")"
					}
					emitCheck(condition, "allowed_enum_values", rule.errorCode, rule.errorMessage)
				}
				if rule.semverOrLatest {
					emitCheck("!"+g.QualifiedGoIdent(protogen.GoIdent{GoName: "ValidInputSemverOrLatest", GoImportPath: "github.com/formancehq/ledger/v3/internal/proto"})+"(m.Get"+rule.field.GoName+"())", "semver_or_latest", rule.errorCode, rule.errorMessage)
				}
				if rule.cronNextOccurrence {
					g.P("if details := ", g.QualifiedGoIdent(protogen.GoIdent{GoName: "InputCronNextOccurrenceDetails", GoImportPath: "github.com/formancehq/ledger/v3/internal/proto"}), "(m.Get", rule.field.GoName, "()); details != \"\" {")
					g.P("return &", g.QualifiedGoIdent(protogen.GoIdent{GoName: errorTypeName(rule.errorCode), GoImportPath: "github.com/formancehq/ledger/v3/internal/proto"}), "{FieldError: ", g.QualifiedGoIdent(protogen.GoIdent{GoName: "FieldError", GoImportPath: "github.com/formancehq/ledger/v3/internal/proto"}), "{Message: ", fmt.Sprintf("%q", item.message.Desc.FullName()), ", Path: ", fmt.Sprintf("%q", rule.field.Desc.Name()), ", Rule: \"cron_next_occurrence\", PublicMessage: ", g.QualifiedGoIdent(protogen.GoIdent{GoName: "Sprintf", GoImportPath: "fmt"}), "(\"%s: expression=%q\", ", fmt.Sprintf("%q", rule.errorMessage), ", m.Get", rule.field.GoName, "()), DiagnosticMessage: ", g.QualifiedGoIdent(protogen.GoIdent{GoName: "Sprintf", GoImportPath: "fmt"}), "(\"%s %q: %s\", ", fmt.Sprintf("%q", rule.errorMessage), ", m.Get", rule.field.GoName, "(), details), PublicFacts: map[string]string{\"expression\": m.Get", rule.field.GoName, "()}, Code: ", fmt.Sprintf("%q", rule.errorCode), "}}")
					g.P("}")
				}
				if oneof != nil && !oneof.IsSynthetic() {
					g.P("}")
				}
			}
			for _, mapRule := range item.mapKeys {
				g.P("for _, key := range ", g.QualifiedGoIdent(protogen.GoIdent{GoName: "Sorted", GoImportPath: "slices"}), "(", g.QualifiedGoIdent(protogen.GoIdent{GoName: "Keys", GoImportPath: "maps"}), "(m.Get", mapRule.field.GoName, "())) {")
				for ruleIndex, rule := range mapRule.rules {
					condition, errorRule, code, message := "", "", rule.errorCode, rule.errorMessage
					switch {
					case rule.nonZero:
						condition, errorRule = `key == ""`, "map_key_non_zero"
					case rule.maxBytes > 0:
						condition, errorRule = fmt.Sprintf("len(key) > %d", rule.maxBytes), "map_key_max_bytes"
					case rule.exactBytes > 0:
						condition, errorRule = fmt.Sprintf("len(key) != %d", rule.exactBytes), "map_key_exact_bytes"
					case rule.url != nil:
						url := rule.url
						condition = fmt.Sprintf("!%s(key, %s{Schemes: %#v, AllowEmptyHost: %t, SplitCommas: %t, TrimSpace: %t, ParseWithNetURL: %t})", g.QualifiedGoIdent(protogen.GoIdent{GoName: "ValidInputURL", GoImportPath: "github.com/formancehq/ledger/v3/internal/proto"}), g.QualifiedGoIdent(protogen.GoIdent{GoName: "InputURLRule", GoImportPath: "github.com/formancehq/ledger/v3/internal/proto"}), url.schemes, url.allowEmptyHost, url.splitCommas, url.trimSpace, url.parseWithNetURL)
						errorRule = "map_key_url"
					case rule.regex != "":
						condition, errorRule, code, message = "!"+regexVariable(item.message, mapRule.field, ruleIndex)+".MatchString(key)", "map_key_regex", rule.regexCode, rule.regexMessage
					case len(rule.forbidden) > 0:
						var conditions []string
						for _, value := range rule.forbidden {
							conditions = append(conditions, "key == "+fmt.Sprintf("%q", value))
						}
						condition, errorRule = strings.Join(conditions, " || "), "map_key_forbidden_strings"
					}
					g.P("if ", condition, " { return &", g.QualifiedGoIdent(protogen.GoIdent{GoName: errorTypeName(code), GoImportPath: "github.com/formancehq/ledger/v3/internal/proto"}), "{FieldError: ", g.QualifiedGoIdent(protogen.GoIdent{GoName: "FieldError", GoImportPath: "github.com/formancehq/ledger/v3/internal/proto"}), "{Message: ", fmt.Sprintf("%q", item.message.Desc.FullName()), ", Path: ", fmt.Sprintf("%q", mapRule.field.Desc.Name()), ", Rule: ", fmt.Sprintf("%q", errorRule), ", PublicMessage: ", fmt.Sprintf("%q", message), ", Code: ", fmt.Sprintf("%q", code), "}} }")
				}
				g.P("}")
			}
			for _, rule := range item.oneofs {
				g.P("if m == nil || m.Get", rule.oneof.GoName, "() == nil {")
				g.P("return &", g.QualifiedGoIdent(protogen.GoIdent{GoName: errorTypeName(rule.errorCode), GoImportPath: "github.com/formancehq/ledger/v3/internal/proto"}), "{FieldError: ", g.QualifiedGoIdent(protogen.GoIdent{GoName: "FieldError", GoImportPath: "github.com/formancehq/ledger/v3/internal/proto"}), "{Message: ", fmt.Sprintf("%q", item.message.Desc.FullName()), ", Path: ", fmt.Sprintf("%q", rule.oneof.Desc.Name()), ", Rule: \"required_oneof\", PublicMessage: ", fmt.Sprintf("%q", rule.errorMessage), ", Code: ", fmt.Sprintf("%q", rule.errorCode), "}}")
				g.P("}")
			}
			g.P("return nil")
			g.P("}")
			errorType := g.QualifiedGoIdent(protogen.GoIdent{GoName: "ValidationError", GoImportPath: "github.com/formancehq/ledger/v3/internal/proto"})
			if len(item.nested) == 0 && item.custom == "" {
				continue
			}
			g.P("// ValidateInput checks this message and selected child messages with registered validators.")
			g.P("func (m *", item.message.GoIdent.GoName, ") ValidateInput() ", errorType, " {")
			g.P("if err := m.ValidateInputLocal(); err != nil { return err }")
			g.P("if m == nil { return nil }")
			if item.custom != "" {
				g.P("if err := ", g.QualifiedGoIdent(protogen.GoIdent{GoName: "ValidateRegisteredInput", GoImportPath: "github.com/formancehq/ledger/v3/internal/proto"}), "(", item.message.GoIdent.GoName, "InputValidator, m); err != nil { return err }")
			}
			for _, field := range item.nested {
				if field.Desc.IsMap() {
					g.P("for _, key := range ", g.QualifiedGoIdent(protogen.GoIdent{GoName: "Sorted", GoImportPath: "slices"}), "(", g.QualifiedGoIdent(protogen.GoIdent{GoName: "Keys", GoImportPath: "maps"}), "(m.Get", field.GoName, "())) {")
					g.P("if child := m.Get", field.GoName, "()[key]; child != nil { if err := child.ValidateInput(); err != nil { return err } }")
				} else if field.Desc.IsList() {
					g.P("for _, child := range m.Get", field.GoName, "() {")
					g.P("if err := child.ValidateInput(); err != nil { return err }")
				} else {
					g.P("if child := m.Get", field.GoName, "(); child != nil {")
					g.P("if err := child.ValidateInput(); err != nil { return err }")
				}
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
			if reason := reasons[code]; reason != "" {
				g.P("func (*", name, ") Reason() string { return ", fmt.Sprintf("%q", reason), " }")
			}
			g.P("func (e *", name, ") Unwrap() error { return &e.FieldError }")
		}
	}
	g := gen.NewGeneratedFile("github.com/formancehq/ledger/v3/internal/proto/input_validation_hooks.pb.go", "github.com/formancehq/ledger/v3/internal/proto")
	g.P("// Code generated by protoc-gen-ledger-validate. DO NOT EDIT.")
	g.P("package proto")
	g.P("var requiredInputValidatorNames = [...]string{")
	for _, name := range slices.Sorted(maps.Keys(customValidators)) {
		g.P(fmt.Sprintf("%q,", name))
	}
	g.P("}")
	return nil
}

func regexVariable(message *protogen.Message, field *protogen.Field, ruleIndex int) string {
	return fmt.Sprintf("ledgerInputRegex%s_%s_%d", message.GoIdent.GoName, field.GoName, ruleIndex)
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

func readURLRule(field *protogen.Field, extension protoreflect.ExtensionDescriptor, resolver *protoregistry.Types) (bool, *urlRule, error) {
	present, value, err := readOption(field.Desc, extension, resolver)
	if err != nil || !present {
		return present, nil, err
	}
	rule, err := parseURLRule(field.Desc.FullName(), value.Message())
	return err == nil, rule, err
}

func parseURLRule(name protoreflect.FullName, message protoreflect.Message) (*urlRule, error) {
	fields := message.Descriptor().Fields()
	get := func(name string) protoreflect.Value { return message.Get(fields.ByName(protoreflect.Name(name))) }
	rule := &urlRule{
		allowEmptyHost:  get("allow_empty_host").Bool(),
		splitCommas:     get("split_commas").Bool(),
		trimSpace:       get("trim_space").Bool(),
		parseWithNetURL: get("parse_with_net_url").Bool(),
	}
	list := get("schemes").List()
	for i := 0; i < list.Len(); i++ {
		scheme := list.Get(i).String()
		if scheme == "" || scheme != strings.ToLower(scheme) || !regexp.MustCompile(`^[a-z][a-z0-9+.-]*$`).MatchString(scheme) {
			return nil, fmt.Errorf("%s: URL schemes must be lowercase RFC 3986 schemes", name)
		}
		rule.schemes = append(rule.schemes, scheme)
	}
	return rule, nil
}

func readStructuredFieldRules(field *protogen.Field, extension protoreflect.ExtensionDescriptor, resolver *protoregistry.Types) ([]fieldRule, error) {
	return readStructuredRules(field, extension, resolver, false)
}

func readStructuredMapKeyRules(field *protogen.Field, extension protoreflect.ExtensionDescriptor, resolver *protoregistry.Types) ([]fieldRule, error) {
	return readStructuredRules(field, extension, resolver, true)
}

func readStructuredRules(field *protogen.Field, extension protoreflect.ExtensionDescriptor, resolver *protoregistry.Types, mapKey bool) ([]fieldRule, error) {
	if extension == nil {
		return nil, nil
	}
	present, value, err := readOption(field.Desc, extension, resolver)
	if err != nil || !present {
		return nil, err
	}
	target := field.Desc
	if mapKey {
		if !field.Desc.IsMap() || field.Desc.MapKey().Kind() != protoreflect.StringKind {
			return nil, fmt.Errorf("%s: map key input rules require a map with string keys", field.Desc.FullName())
		}
		target = field.Desc.MapKey()
	} else if field.Desc.IsList() || field.Desc.IsMap() {
		return nil, fmt.Errorf("%s: input validation requires a singular field outside a oneof", field.Desc.FullName())
	}
	list := value.List()
	rules := make([]fieldRule, 0, list.Len())
	seen := make(map[protoreflect.Name]bool)
	seenRegex := make(map[string]bool)
	for i := 0; i < list.Len(); i++ {
		msg := list.Get(i).Message()
		fields := msg.Descriptor().Fields()
		get := func(name string) protoreflect.Value { return msg.Get(fields.ByName(protoreflect.Name(name))) }
		constraint := msg.WhichOneof(msg.Descriptor().Oneofs().ByName("constraint"))
		if constraint == nil {
			return nil, fmt.Errorf("%s: input rule requires a constraint", field.Desc.FullName())
		}
		if oneof := field.Desc.ContainingOneof(); oneof != nil && !oneof.IsSynthetic() && constraint.Name() != "allowed_enum_values" && (constraint.Name() != "required" || field.Desc.Kind() != protoreflect.MessageKind) {
			return nil, fmt.Errorf("%s: oneof input field rules support only allowed_enum_values on enums or required on messages", field.Desc.FullName())
		}
		if seen[constraint.Name()] && constraint.Name() != "regex" {
			return nil, fmt.Errorf("%s: duplicate input constraint %s", field.Desc.FullName(), constraint.Name())
		}
		seen[constraint.Name()] = true
		rule := fieldRule{field: field, errorMessage: get("error_message").String(), errorCode: get("error_code").String()}
		if reasonField := fields.ByName("error_reason"); reasonField != nil {
			rule.errorReason = msg.Get(reasonField).String()
		}
		if rule.errorMessage == "" || rule.errorCode == "" {
			return nil, fmt.Errorf("%s: input rule requires an error message and code", field.Desc.FullName())
		}
		if rule.errorReason != "" && !regexp.MustCompile(`^[A-Z][A-Z0-9_]*$`).MatchString(rule.errorReason) {
			return nil, fmt.Errorf("%s: input rule error_reason must be UPPER_SNAKE_CASE", field.Desc.FullName())
		}
		switch constraint.Name() {
		case "required":
			if mapKey || !msg.Get(constraint).Bool() || !target.HasPresence() {
				return nil, fmt.Errorf("%s: required input rule needs true and explicit presence", field.Desc.FullName())
			}
			rule.required = true
		case "non_zero":
			if !msg.Get(constraint).Bool() || target.Kind() == protoreflect.MessageKind || target.Kind() == protoreflect.GroupKind {
				return nil, fmt.Errorf("%s: non_zero input rule needs true and a scalar", field.Desc.FullName())
			}
			rule.nonZero = true
		case "max_bytes", "exact_bytes":
			if constraint.Name() == "max_bytes" && seen["exact_bytes"] || constraint.Name() == "exact_bytes" && seen["max_bytes"] {
				return nil, fmt.Errorf("%s: max_bytes and exact_bytes cannot be combined", field.Desc.FullName())
			}
			if target.Kind() != protoreflect.StringKind && target.Kind() != protoreflect.BytesKind || msg.Get(constraint).Uint() == 0 {
				return nil, fmt.Errorf("%s: byte limit needs a positive value and string or bytes field", field.Desc.FullName())
			}
			if constraint.Name() == "max_bytes" {
				rule.maxBytes = msg.Get(constraint).Uint()
			} else {
				rule.exactBytes = msg.Get(constraint).Uint()
			}
		case "regex":
			rule.regex = msg.Get(constraint).String()
			if target.Kind() != protoreflect.StringKind || rule.regex == "" {
				return nil, fmt.Errorf("%s: regex input rule needs a non-empty pattern and string field", field.Desc.FullName())
			}
			if seenRegex[rule.regex] {
				return nil, fmt.Errorf("%s: duplicate regex input rule %q", field.Desc.FullName(), rule.regex)
			}
			seenRegex[rule.regex] = true
			if _, err := regexp.Compile(rule.regex); err != nil {
				return nil, fmt.Errorf("%s: invalid regex input rule: %w", field.Desc.FullName(), err)
			}
			rule.regexMessage, rule.regexCode = rule.errorMessage, rule.errorCode
		case "url":
			if target.Kind() != protoreflect.StringKind {
				return nil, fmt.Errorf("%s: URL input rule needs a string field", field.Desc.FullName())
			}
			rule.url, err = parseURLRule(field.Desc.FullName(), msg.Get(constraint).Message())
			if err != nil {
				return nil, err
			}
		case "forbidden_strings":
			if target.Kind() != protoreflect.StringKind {
				return nil, fmt.Errorf("%s: forbidden_strings input rule needs a string field", field.Desc.FullName())
			}
			values := msg.Get(constraint).Message()
			list := values.Get(values.Descriptor().Fields().ByName("values")).List()
			if list.Len() == 0 {
				return nil, fmt.Errorf("%s: forbidden_strings input rule needs at least one value", field.Desc.FullName())
			}
			seenValues := make(map[string]bool, list.Len())
			for i := 0; i < list.Len(); i++ {
				value := list.Get(i).String()
				if seenValues[value] {
					return nil, fmt.Errorf("%s: duplicate forbidden string %q", field.Desc.FullName(), value)
				}
				seenValues[value] = true
				rule.forbidden = append(rule.forbidden, value)
			}
		case "semver_or_latest":
			if mapKey || target.Kind() != protoreflect.StringKind || !msg.Get(constraint).Bool() {
				return nil, fmt.Errorf("%s: semver_or_latest input rule needs true and a string field", field.Desc.FullName())
			}
			rule.semverOrLatest = true
		case "cron_next_occurrence":
			if mapKey || target.Kind() != protoreflect.StringKind || !msg.Get(constraint).Bool() {
				return nil, fmt.Errorf("%s: cron_next_occurrence input rule needs true and a string field", field.Desc.FullName())
			}
			rule.cronNextOccurrence = true
		case "allowed_enum_values":
			if mapKey || target.Kind() != protoreflect.EnumKind {
				return nil, fmt.Errorf("%s: allowed_enum_values input rule needs an enum field", field.Desc.FullName())
			}
			values := msg.Get(constraint).Message()
			names := values.Get(values.Descriptor().Fields().ByName("names")).List()
			if names.Len() == 0 {
				return nil, fmt.Errorf("%s: allowed_enum_values input rule needs at least one name", field.Desc.FullName())
			}
			seenNumbers := make(map[protoreflect.EnumNumber]bool, names.Len())
			for i := 0; i < names.Len(); i++ {
				name := protoreflect.Name(names.Get(i).String())
				value := target.Enum().Values().ByName(name)
				if value == nil {
					return nil, fmt.Errorf("%s: unknown enum value %q", field.Desc.FullName(), name)
				}
				if seenNumbers[value.Number()] {
					return nil, fmt.Errorf("%s: duplicate allowed enum value %q", field.Desc.FullName(), name)
				}
				seenNumbers[value.Number()] = true
				for _, enumValue := range field.Enum.Values {
					if enumValue.Desc.Name() == name {
						rule.allowedEnum = append(rule.allowedEnum, enumValue.GoIdent)
						break
					}
				}
			}
		default:
			return nil, fmt.Errorf("%s: unsupported input constraint %s", field.Desc.FullName(), constraint.Name())
		}
		rules = append(rules, rule)
	}
	return rules, nil
}

func readStructuredOneofRule(oneof *protogen.Oneof, extension protoreflect.ExtensionDescriptor, resolver *protoregistry.Types) (*oneofRule, error) {
	if extension == nil {
		return nil, nil
	}
	present, value, err := readOption(oneof.Desc, extension, resolver)
	if err != nil || !present {
		return nil, err
	}
	msg := value.Message()
	fields := msg.Descriptor().Fields()
	constraint := msg.WhichOneof(msg.Descriptor().Oneofs().ByName("constraint"))
	if oneof.Desc.IsSynthetic() || constraint == nil || constraint.Name() != "required" || !msg.Get(constraint).Bool() {
		return nil, fmt.Errorf("%s: oneof input rule requires a real oneof and required: true", oneof.Desc.FullName())
	}
	rule := &oneofRule{oneof: oneof, errorMessage: msg.Get(fields.ByName("error_message")).String(), errorCode: msg.Get(fields.ByName("error_code")).String()}
	if rule.errorMessage == "" || rule.errorCode == "" {
		return nil, fmt.Errorf("%s: oneof input rule requires an error message and code", oneof.Desc.FullName())
	}
	return rule, nil
}

func readMessageUTF8Rule(message *protogen.Message, extension protoreflect.ExtensionDescriptor, resolver *protoregistry.Types) (*fieldRule, error) {
	if extension == nil {
		return nil, nil
	}
	present, value, err := readOption(message.Desc, extension, resolver)
	if err != nil || !present {
		return nil, err
	}
	option := value.Message()
	fields := option.Descriptor().Fields()
	constraint := option.WhichOneof(option.Descriptor().Oneofs().ByName("constraint"))
	if constraint == nil || constraint.Name() != "valid_utf8" || !option.Get(constraint).Bool() {
		return nil, fmt.Errorf("%s: UTF-8 input rule requires valid_utf8: true", message.Desc.FullName())
	}
	rule := &fieldRule{
		errorMessage: option.Get(fields.ByName("error_message")).String(),
		errorCode:    option.Get(fields.ByName("error_code")).String(),
	}
	if rule.errorMessage == "" || rule.errorCode == "" {
		return nil, fmt.Errorf("%s: UTF-8 input rule requires an error message and code", message.Desc.FullName())
	}
	return rule, nil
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
