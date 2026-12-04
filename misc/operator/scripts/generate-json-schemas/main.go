// generate-json-schemas extracts OpenAPI v3 schemas from generated CRD manifests
// and writes standalone JSON Schema files for IDE validation and external tooling.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	apiextv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/util/yaml"
)

const (
	jsonSchemaDraft04 = "http://json-schema.org/draft-04/schema#"
	jsonSchemaDraft07 = "http://json-schema.org/draft-07/schema#"
)

// crdInfo identifies a generated kind schema for the dispatcher schema below.
type crdInfo struct {
	group   string
	version string
	kind    string
}

// kindBaseName returns the shared filename stem for a kind's generated
// schemas: group, version, then singular lowercase kind. The group prefix
// avoids collisions when these files are copied alongside schemas from other
// CRDs/operators (common kind names like "Cluster" or "Backup" are not
// unique across projects). The version is included because, unlike a CRD's
// own YAML manifest (which can serve several versions from one file), each
// generated schema describes exactly one version's shape.
func kindBaseName(group, version, kind string) string {
	return fmt.Sprintf("%s_%s_%s", group, version, strings.ToLower(kind))
}

func main() {
	if err := run("config/crd/bases", "config/crd/schemas"); err != nil {
		fmt.Fprintf(os.Stderr, "generate-json-schemas: %v\n", err)
		os.Exit(1)
	}
}

func run(crdDir, outDir string) error {
	crdsRoot, err := os.OpenRoot(crdDir)
	if err != nil {
		return fmt.Errorf("opening CRD directory %q: %w", crdDir, err)
	}
	defer func() { _ = crdsRoot.Close() }() // Closing a read-only directory handle does not affect generated files.

	entries, err := fs.ReadDir(crdsRoot.FS(), ".")
	if err != nil {
		return fmt.Errorf("reading CRD directory %q: %w", crdDir, err)
	}

	// #nosec G301 -- generated schemas are public repository artifacts.
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return fmt.Errorf("creating output directory %q: %w", outDir, err)
	}
	schemasRoot, err := os.OpenRoot(outDir)
	if err != nil {
		return fmt.Errorf("opening output directory %q: %w", outDir, err)
	}
	defer func() { _ = schemasRoot.Close() }() // Closing the directory handle does not flush file contents.

	if err := clearJSONFiles(schemasRoot); err != nil {
		return fmt.Errorf("clearing output directory %q: %w", outDir, err)
	}

	written := 0
	var crds []crdInfo
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".yaml") {
			continue
		}

		n, info, err := writeSchemasForCRD(crdsRoot, entry.Name(), schemasRoot)
		if err != nil {
			return fmt.Errorf("%s: %w", filepath.Join(crdDir, entry.Name()), err)
		}
		written += n
		crds = append(crds, info)
	}

	if written == 0 {
		return fmt.Errorf("no JSON schemas written from %q", crdDir)
	}

	if err := writeDispatcherSchemas(crds, schemasRoot); err != nil {
		return fmt.Errorf("writing dispatcher schemas: %w", err)
	}

	return nil
}

func clearJSONFiles(root *os.Root) error {
	entries, err := fs.ReadDir(root.FS(), ".")
	if err != nil {
		return err
	}

	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		if err := root.Remove(entry.Name()); err != nil {
			return err
		}
	}

	return nil
}

func writeSchemasForCRD(crdsRoot *os.Root, crdName string, schemasRoot *os.Root) (int, crdInfo, error) {
	data, err := crdsRoot.ReadFile(crdName)
	if err != nil {
		return 0, crdInfo{}, fmt.Errorf("reading CRD: %w", err)
	}

	var crd apiextv1.CustomResourceDefinition
	if err := yaml.Unmarshal(data, &crd); err != nil {
		return 0, crdInfo{}, fmt.Errorf("decoding CRD: %w", err)
	}

	schema, version, err := crdOpenAPISchema(&crd)
	if err != nil {
		return 0, crdInfo{}, err
	}

	kind := crd.Spec.Names.Kind
	baseName := kindBaseName(crd.Spec.Group, version, kind)

	apiVersion := fmt.Sprintf("%s/%s", crd.Spec.Group, version)

	if err := writeSchemaFile(schemasRoot, baseName+".json", schema, requireResourceIdentity(apiVersion, kind)); err != nil {
		return 0, crdInfo{}, fmt.Errorf("writing full schema: %w", err)
	}

	specSchema, ok := schema.Properties["spec"]
	if !ok {
		return 0, crdInfo{}, fmt.Errorf("CRD %q has no spec property", crd.Name)
	}

	if err := writeSchemaFile(schemasRoot, baseName+".spec.json", &specSchema, nil); err != nil {
		return 0, crdInfo{}, fmt.Errorf("writing spec schema: %w", err)
	}

	return 2, crdInfo{group: crd.Spec.Group, version: version, kind: kind}, nil
}

// writeDispatcherSchemas writes one draft-07 schema per CRD group that routes
// a manifest to the kind schema matching its apiVersion/kind via "if"/"then".
// This lets a single $schema mapping cover a directory containing manifests
// of several kinds instead of requiring one mapping per kind.
func writeDispatcherSchemas(crds []crdInfo, root *os.Root) error {
	var groups []string
	byGroup := map[string][]crdInfo{}
	for _, c := range crds {
		if _, seen := byGroup[c.group]; !seen {
			groups = append(groups, c.group)
		}
		byGroup[c.group] = append(byGroup[c.group], c)
	}

	for _, group := range groups {
		allOf := make([]any, 0, len(byGroup[group]))
		for _, c := range byGroup[group] {
			baseName := kindBaseName(c.group, c.version, c.kind)
			allOf = append(allOf, map[string]any{
				"if": map[string]any{
					"properties": map[string]any{
						"apiVersion": map[string]any{"const": fmt.Sprintf("%s/%s", c.group, c.version)},
						"kind":       map[string]any{"const": c.kind},
					},
					"required": []string{"apiVersion", "kind"},
				},
				"then": map[string]any{"$ref": baseName + ".json"},
			})
		}

		doc := map[string]any{
			"$schema":     jsonSchemaDraft07,
			"description": fmt.Sprintf("Dispatches %s documents to the schema matching their kind. Documents of any other kind are left unconstrained.", group),
			"allOf":       allOf,
		}

		payload, err := json.MarshalIndent(doc, "", "  ")
		if err != nil {
			return fmt.Errorf("encoding dispatcher schema for group %q: %w", group, err)
		}
		payload = append(payload, '\n')

		if err := writeGeneratedJSON(root, group+".json", payload); err != nil {
			return err
		}
	}

	return nil
}

func crdOpenAPISchema(crd *apiextv1.CustomResourceDefinition) (*apiextv1.JSONSchemaProps, string, error) {
	if len(crd.Spec.Versions) == 0 {
		return nil, "", fmt.Errorf("CRD %q has no versions", crd.Name)
	}

	var chosen *apiextv1.CustomResourceDefinitionVersion
	for i := range crd.Spec.Versions {
		if crd.Spec.Versions[i].Storage {
			chosen = &crd.Spec.Versions[i]

			break
		}
	}
	if chosen == nil {
		return nil, "", fmt.Errorf("CRD %q has no version marked as storage version", crd.Name)
	}

	if chosen.Schema == nil || chosen.Schema.OpenAPIV3Schema == nil {
		return nil, "", fmt.Errorf("CRD %q version %q has no OpenAPI v3 schema", crd.Name, chosen.Name)
	}

	return chosen.Schema.OpenAPIV3Schema, chosen.Name, nil
}

// writeSchemaFile writes schema as JSON Schema. mutate, when non-nil, can
// further adjust the converted document (e.g. constraining resource
// identity) before it is encoded.
func writeSchemaFile(root *os.Root, name string, schema *apiextv1.JSONSchemaProps, mutate func(doc map[string]any) error) error {
	doc := withJSONSchemaMeta(schema)

	if mutate != nil {
		if err := mutate(doc); err != nil {
			return err
		}
	}

	payload, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return fmt.Errorf("encoding schema: %w", err)
	}
	payload = append(payload, '\n')

	return writeGeneratedJSON(root, name, payload)
}

func writeGeneratedJSON(root *os.Root, name string, payload []byte) error {
	if !filepath.IsLocal(name) || filepath.Base(name) != name {
		return fmt.Errorf("invalid generated schema filename %q", name)
	}
	// #nosec G306 -- generated schemas are public repository artifacts.
	if err := root.WriteFile(name, payload, 0o644); err != nil {
		return fmt.Errorf("writing %q: %w", name, err)
	}

	return nil
}

// requireResourceIdentity returns a writeSchemaFile mutator that constrains a
// full-resource schema to the exact apiVersion/kind it describes and requires
// both. Without this, {} or a manifest for an unrelated kind passes the
// schema's structural checks, even though this file is advertised for full
// Kubernetes manifest validation.
func requireResourceIdentity(apiVersion, kind string) func(doc map[string]any) error {
	return func(doc map[string]any) error {
		properties, ok := doc["properties"].(map[string]any)
		if !ok {
			return errors.New("full resource schema has no properties")
		}

		for key, value := range map[string]string{"apiVersion": apiVersion, "kind": kind} {
			prop, ok := properties[key].(map[string]any)
			if !ok {
				return fmt.Errorf("full resource schema has no %q property", key)
			}
			prop["enum"] = []string{value}
		}

		required, _ := doc["required"].([]any)
		for _, key := range []string{"apiVersion", "kind"} {
			if !containsString(required, key) {
				required = append(required, key)
			}
		}
		doc["required"] = required

		return nil
	}
}

func containsString(list []any, s string) bool {
	for _, v := range list {
		if str, ok := v.(string); ok && str == s {
			return true
		}
	}

	return false
}

func withJSONSchemaMeta(schema *apiextv1.JSONSchemaProps) map[string]any {
	raw, err := json.Marshal(schema)
	if err != nil {
		panic(fmt.Sprintf("marshal schema: %v", err))
	}

	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		panic(fmt.Sprintf("unmarshal schema: %v", err))
	}

	doc["$schema"] = jsonSchemaDraft04
	enforceAdditionalPropertiesFalse(doc)
	enforceUniqueSetItems(doc)
	relaxDefaultedRequiredFields(doc)

	return doc
}

// enforceUniqueSetItems sets "uniqueItems": true on every array schema marked
// x-kubernetes-list-type: set. Kubernetes' own structural-schema validation
// (ValidateListSetsAndMaps) rejects a manifest with duplicate entries in such
// a list; a plain draft-04 validator does not; unless told to via
// uniqueItems, it accepts duplicates the API server would reject.
func enforceUniqueSetItems(node any) {
	switch n := node.(type) {
	case map[string]any:
		if listType, _ := n["x-kubernetes-list-type"].(string); listType == "set" {
			n["uniqueItems"] = true
		}

		for _, value := range n {
			enforceUniqueSetItems(value)
		}
	case []any:
		for _, item := range n {
			enforceUniqueSetItems(item)
		}
	}
}

// relaxDefaultedRequiredFields drops a property from its parent's "required"
// list wherever that property also declares a "default". Kubernetes applies
// CRD defaulting before validating required fields, so a manifest omitting
// such a field is accepted by the API server; keeping it in "required" here
// would make these exported schemas reject manifests admission actually
// accepts. JSON Schema's own "default" keyword is documentation-only and has
// no such effect on validators, so this has to be done explicitly.
func relaxDefaultedRequiredFields(node any) {
	switch n := node.(type) {
	case map[string]any:
		if required, ok := n["required"].([]any); ok {
			properties, _ := n["properties"].(map[string]any)

			kept := make([]any, 0, len(required))
			for _, r := range required {
				key, ok := r.(string)
				if !ok {
					kept = append(kept, r)

					continue
				}

				prop, _ := properties[key].(map[string]any)
				if _, hasDefault := prop["default"]; hasDefault {
					continue
				}

				kept = append(kept, r)
			}

			if len(kept) == 0 {
				delete(n, "required")
			} else {
				n["required"] = kept
			}
		}

		for _, value := range n {
			relaxDefaultedRequiredFields(value)
		}
	case []any:
		for _, item := range n {
			relaxDefaultedRequiredFields(item)
		}
	}
}

// enforceAdditionalPropertiesFalse makes the schema reject unknown properties
// on every object node that declares a fixed property set, so editor/IDE
// validation catches typos (e.g. "replicass") that the Kubernetes API server
// would otherwise silently prune rather than reject. It leaves map-type nodes
// (which declare "additionalProperties" as a value schema, not a boolean)
// and nodes explicitly marked x-kubernetes-preserve-unknown-fields untouched.
func enforceAdditionalPropertiesFalse(node any) {
	switch n := node.(type) {
	case map[string]any:
		if _, hasProperties := n["properties"]; hasProperties {
			_, hasAdditionalProperties := n["additionalProperties"]
			preserveUnknown, _ := n["x-kubernetes-preserve-unknown-fields"].(bool)
			if !hasAdditionalProperties && !preserveUnknown {
				n["additionalProperties"] = false
			}
		}

		for _, value := range n {
			enforceAdditionalPropertiesFalse(value)
		}
	case []any:
		for _, item := range n {
			enforceAdditionalPropertiesFalse(item)
		}
	}
}
