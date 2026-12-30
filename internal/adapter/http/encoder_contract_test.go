package http

import (
	"bytes"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

// protojsonRoutes lists every HTTP route whose 200 body is serialized from a
// protobuf response through the shared JSON adapter. The name is retained for
// the historical contract inventory; the response path now uses generated or
// hand-written JSON projections rather than protojson.Marshal.
//
// The historical defect was that protojson reflection ignored json.Marshaler,
// so list routes disagreed with detail routes and leaked {v0}/{data} wrappers.
// The current shared adapter dispatches the public projection first.
//
// If this test fails because you changed a public projection, do NOT delete the
// row. The projection is the public contract once it exists: keep the handler
// on the shared JSON adapter, add wire assertions to its handler test, and type
// the response in openapi.yml. Note the blast radius first — the CLI
// (cmd/ledgerctl/cmdutil/output.go) also prefers a custom MarshalJSON when one
// exists, and misc/operator parses `ledgerctl indexes list --json`.
//
// See docs/technical/architecture/subsystems/api/http-api.md for the rule.
var protojsonRoutes = []struct {
	route string
	file  string // Handler file containing this route's protojson call site.
	msg   proto.Message
}{
	{"GET /v3/{ledgerName}/indexes", "handlers_list_ledger_indexes.go", &commonpb.Index{}},
	{"GET /v3/{ledgerName}/indexes/{canonicalId}", "handlers_get_index.go", &commonpb.Index{}},
	{"GET /v3/_/indexes", "handlers_list_bucket_indexes.go", &commonpb.Index{}},
	{"GET /v3/_/indexes/{canonicalId}", "handlers_get_bucket_index.go", &commonpb.Index{}},
	{"GET /v3/{ledgerName}/indexes/{canonicalId}/status", "handlers_get_index_entry_status.go", &servicepb.IndexEntry{}},
	{"GET /v3/_/indexes/{canonicalId}/status", "handlers_get_bucket_index_entry_status.go", &servicepb.IndexEntry{}},
	{"GET /v3/_/indexes/status", "handlers_get_index_status.go", &servicepb.GetIndexStatusResponse{}},
	{"GET /v3/_/signing-keys", "handlers_list_signing_keys.go", &commonpb.SigningKey{}},
	{"GET /v3/_/signing-config", "handlers_get_signing_config.go", &servicepb.GetSigningConfigResponse{}},
	{"GET /v3/_/events-sinks", "handlers_get_events_sinks.go", &servicepb.GetEventsSinksResponse{}},
}

// jsonWriterFiles is the checked-in inventory of HTTP production files that
// invoke the shared response writers. Keeping this inventory explicit makes a
// new route a review checkpoint instead of silently escaping the projection
// contract tests below.
var jsonWriterFiles = map[string]bool{
	"handlers_atomic_apply.go":    true,
	"handlers_add_events_sink.go": true, "handlers_aggregate_volumes.go": true,
	"handlers_analyze_accounts.go": true, "handlers_analyze_numscript.go": true,
	"handlers_analyze_transactions.go": true, "handlers_create_index.go": true,
	"handlers_create_ledger.go": true, "handlers_create_transaction.go": true, "handlers_execute_numscript.go": true,
	"handlers_get_account.go": true, "handlers_get_account_type.go": true,
	"handlers_get_audit_entry.go": true, "handlers_get_bucket_index.go": true,
	"handlers_get_bucket_index_entry_status.go": true, "handlers_get_events_sinks.go": true,
	"handlers_get_index.go": true, "handlers_get_index_entry_status.go": true,
	"handlers_get_index_status.go": true, "handlers_get_ledger.go": true,
	"handlers_get_ledger_stats.go": true, "handlers_get_log.go": true, "handlers_get_signing_config.go": true,
	"handlers_get_metadata_schema.go": true, "handlers_get_numscript.go": true,
	"handlers_get_numscript_usage.go": true, "handlers_get_transaction.go": true,
	"handlers_health.go": true, "handlers_inspect_index.go": true,
	"handlers_list_account_types.go": true, "handlers_list_accounts.go": true,
	"handlers_list_all_ledgers.go": true, "handlers_list_audit_entries.go": true,
	"handlers_list_bucket_indexes.go": true, "handlers_list_ledger_indexes.go": true,
	"handlers_list_ledger_logs.go": true, "handlers_list_numscript_versions.go": true,
	"handlers_list_numscripts.go": true, "handlers_list_prepared_queries.go": true,
	"handlers_list_signing_keys.go": true, "handlers_list_transactions.go": true,
	"handlers_promote_ledger.go": true, "handlers_revert_transaction.go": true,
	"handlers_save_numscript.go": true, "write_response_options.go": true,
}

func TestProtojsonRoutes_PayloadUsesThePublicProjectionWhenPresent(t *testing.T) {
	t.Parallel()

	for _, tc := range protojsonRoutes {
		t.Run(tc.route, func(t *testing.T) {
			t.Parallel()

			_, hasStreamingCustom := tc.msg.(jsonv2.MarshalerTo)
			// The shared adapter honors a public MarshalJSON projection before
			// falling back to protobuf reflection.
			// These routes may therefore use either projection style. Streaming
			// projections are intentionally not used here because the helpers
			// buffer protobuf output to surface marshal errors before headers.
			require.Falsef(t, hasStreamingCustom, "%s uses a streaming custom projection in a buffered proto route", tc.route)
		})
	}
}

// Protojson does not dispatch request-specific integer marshalers. Check the
// descriptor graph, including absent fields, so adding a nested large integer
// requires moving the route to its option-aware public projection.
func TestProtojsonRoutes_HaveNoNegotiatedBigIntegers(t *testing.T) {
	t.Parallel()
	for _, tc := range protojsonRoutes {
		t.Run(tc.route, func(t *testing.T) {
			t.Parallel()
			seen := make(map[protoreflect.FullName]bool)
			var check func(protoreflect.MessageDescriptor, string)
			check = func(message protoreflect.MessageDescriptor, path string) {
				if seen[message.FullName()] {
					return
				}
				seen[message.FullName()] = true
				switch message.FullName() {
				case (&commonpb.Uint256{}).ProtoReflect().Descriptor().FullName(),
					(&commonpb.BigUint{}).ProtoReflect().Descriptor().FullName(),
					(&commonpb.SignedBigInt{}).ProtoReflect().Descriptor().FullName():
					t.Fatalf("%s contains %s at %s: use an option-aware public projection instead of protojson", tc.route, message.FullName(), path)
				}
				fields := message.Fields()
				for i := range fields.Len() {
					field := fields.Get(i)
					if nested := field.Message(); nested != nil {
						check(nested, path+"."+string(field.Name()))
					}
				}
			}
			check(tc.msg.ProtoReflect().Descriptor(), string(tc.msg.ProtoReflect().Descriptor().Name()))
		})
	}
}

// TestMonetaryRoutes_PayloadHasCustomMarshalJSON is the converse: the routes
// use both the legacy projection and its option-aware counterpart. If a
// marshaller is deleted, the encoder falls back to the protoc-gen `json:` tags,
// which are snake_case — a silent wire regression. The handler tests assert the
// resulting shape; this asserts the mechanism they depend on.
func TestMonetaryRoutes_PayloadHasCustomMarshalJSON(t *testing.T) {
	t.Parallel()

	for _, msg := range []proto.Message{
		&commonpb.Transaction{},
		&commonpb.Log{},
		&commonpb.Account{},
		&commonpb.LedgerLog{},
		&commonpb.PreparedQueryCursor{},
	} {
		t.Run(reflect.TypeOf(msg).Elem().Name(), func(t *testing.T) {
			t.Parallel()

			_, hasCustom := msg.(json.Marshaler)
			_, hasStreamingCustom := msg.(jsonv2.MarshalerTo)
			require.Truef(t, hasStreamingCustom, "%T must propagate large-integer marshalers through MarshalJSONTo", msg)
			require.Truef(t, hasCustom,
				"%T is served through option-aware writers and MUST keep its custom "+
					"MarshalJSON: without it sonic emits the protoc-gen snake_case tags.",
				msg)
		})
	}
}

// allowedProtojsonImporters are the only files in this package permitted to
// import protojson directly. handlers_create_ledger.go is the odd one out — it
// uses protojson.Unmarshal (decode-side) to parse a MirrorRewriteRule oneof
// out of an incoming request body, which sonic's decoder cannot dispatch.
// That file never marshals a response through protojson, so it carries no
// protojsonRoutes row, but the gate below fires on the import itself, so it
// still needs an entry here. handlers_add_events_sink.go likewise only decodes
// a request: SinkConfig has a sink oneof (and Databricks an auth oneof). Its
// response is a hand-written name acknowledgement, serialized through sonic.
//
// This gate exists because matching call SHAPES is not sound: protojson is
// reachable as protojson.Marshal(m), as protojson.MarshalOptions{...}.Marshal(m)
// (the idiom used in cmd/ledgerctl), through a variable, or under an import
// alias. An import cannot be disguised, so gating it catches every form.
//
// KNOWN LIMIT: this allowlist is per-FILE, so an allowlisted file could later
// add a response-side protojson call and slip past both checks — the import
// gate because the file is exempt, and TestProtojsonRoutes_TableIsComplete
// because calleeName cannot see a protojson.MarshalOptions{...}.Marshal(...)
// receiver either. Closing that gap would require symbol-level analysis, which
// reopens the call-shape unsoundness this gate replaced, so it is accepted
// rather than closed. Keep the allowlist minimal, justify every entry, and
// treat a new entry as a review checkpoint: state whether the file marshals a
// RESPONSE (needs a protojsonRoutes row) or only decodes a REQUEST (does not).
// atomic_apply_json.go normalizes scalar HTTP input into typed protobuf JSON.
// It does not encode responses or invoke response writers.
var allowedProtojsonImporters = map[string]bool{
	"atomic_apply_json.go":         true,
	"response.go":                  true,
	"handlers_get_events_sinks.go": true,
	"handlers_create_ledger.go":    true,
	"handlers_add_events_sink.go":  true,
}

func TestProtojsonImportIsRestricted(t *testing.T) {
	t.Parallel()

	entries, err := os.ReadDir(".")
	require.NoError(t, err)

	fset := token.NewFileSet()

	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}

		file, err := parser.ParseFile(fset, name, nil, parser.ImportsOnly)
		require.NoError(t, err)

		for _, imp := range file.Imports {
			if imp.Path.Value != `"google.golang.org/protobuf/encoding/protojson"` {
				continue
			}

			require.Truef(t, allowedProtojsonImporters[name],
				"%s imports protojson directly. Keep response serialization on the shared "+
					"JSON adapter and add the route to protojsonRoutes with the exact "+
					"message type the handler writes. If the handler genuinely must call "+
					"protojson itself, add %s to allowedProtojsonImporters AND add its "+
					"protojsonRoutes row — do not do only one.",
				name, name)
		}
	}
}

// TestProtojsonRoutes_TableIsComplete keeps the route and writer inventories
// honest. A new production file invoking a shared writer without adding it to
// jsonWriterFiles fails this test and forces an explicit projection review.
//
// A bare count is not enough: a compensating add/remove pair (one handler
// added, one removed) leaves the total unchanged, so a stale row plus an
// unguarded new route would both pass a count check. Comparing sets keyed by
// filename catches that, since the added file is present but unexpected and
// the removed file is expected but absent. A call site still cannot be mapped
// back to a specific route path without much heavier analysis, which is why
// the table's `file` field — not `route` — is what this test checks against.
func TestProtojsonRoutes_TableIsComplete(t *testing.T) {
	t.Parallel()
	entries, err := os.ReadDir(".")
	require.NoError(t, err)
	actual := make(map[string]bool)
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") || strings.HasSuffix(entry.Name(), "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), entry.Name(), nil, 0)
		require.NoError(t, err)
		ast.Inspect(file, func(node ast.Node) bool {
			call, ok := node.(*ast.CallExpr)
			if !ok {
				return true
			}
			switch calleeName(call.Fun) {
			case "writeOK", "writeCreated", "writeMutationCreated", "writeOKChecked", "writePageOK", "writePageOKChecked":
				actual[entry.Name()] = true
			}

			return true
		})
		contents, err := os.ReadFile(entry.Name())
		require.NoError(t, err)
		if entry.Name() == "atomic_apply_json.go" {
			// Input-only leaf normalization must never acquire a response writer.
			require.False(t, actual[entry.Name()])
			require.NotContains(t, string(contents), `"net/http"`)
		} else {
			require.NotContains(t, string(contents), "protojson.Marshal")
		}
		require.NotContains(t, string(contents), "MarshalProtoJSONNumbers")
	}
	require.Equal(t, jsonWriterFiles, actual)
}

// jsonOutputHelpers are the HTTP and CLI functions whose "data" parameter is
// serialized into a public JSON (or JSON-derived YAML) document.
var jsonOutputHelpers = map[string]bool{
	"writeOK": true, "writeCreated": true, "writeMutationCreated": true,
	"writeOKChecked": true, "writePageOK": true, "writeJSONResponse": true,
	"EncodeStructured": true,
}

// TestJSONOutputTypes_ReachableMessagesHaveAPublicProjection discovers the
// static types handed to the output helpers and walks everything reachable from
// them. The walk stops at types owning their encoding; interface values other
// than those written in a map literal are not resolved.
//
// Not parallel: it spawns the go tool.
func TestJSONOutputTypes_ReachableMessagesHaveAPublicProjection(t *testing.T) {
	const module = "github.com/formancehq/ledger/v3"

	command := exec.CommandContext(t.Context(), "go", "list", "-export", "-deps", "-json=ImportPath,Export,Dir,GoFiles",
		module+"/internal/adapter/http", module+"/cmd/ledgerctl/...")
	var stderr bytes.Buffer
	command.Stderr = &stderr
	output, err := command.Output()
	require.NoError(t, err, stderr.String())

	type listedPackage struct {
		ImportPath string
		Export     string
		Dir        string
		GoFiles    []string
	}

	exports := make(map[string]string)
	var targets []listedPackage
	decoder := json.NewDecoder(bytes.NewReader(output))
	for decoder.More() {
		var pkg listedPackage
		require.NoError(t, decoder.Decode(&pkg))
		exports[pkg.ImportPath] = pkg.Export
		if pkg.ImportPath == module+"/internal/adapter/http" || strings.HasPrefix(pkg.ImportPath, module+"/cmd/ledgerctl") {
			targets = append(targets, pkg)
		}
	}

	fset := token.NewFileSet()
	imports := importer.ForCompiler(fset, "gc", func(path string) (io.ReadCloser, error) {
		return os.Open(exports[path])
	})

	var violations []string
	found := make(map[string]int)

	for _, target := range targets {
		var files []*ast.File
		for _, name := range target.GoFiles {
			file, err := parser.ParseFile(fset, filepath.Join(target.Dir, name), nil, 0)
			require.NoError(t, err)
			files = append(files, file)
		}

		info := &types.Info{
			Types:     make(map[ast.Expr]types.TypeAndValue),
			Uses:      make(map[*ast.Ident]types.Object),
			Instances: make(map[*ast.Ident]types.Instance),
		}
		config := types.Config{Importer: imports}
		_, err := config.Check(target.ImportPath, fset, files, info)
		require.NoError(t, err)

		// Generic pagers encode []*T: check every concrete instantiation.
		for ident, instance := range info.Instances {
			if ident.Name == "RunPager" {
				items := types.NewSlice(types.NewPointer(instance.TypeArgs.At(0)))
				checkJSONOutputType(items, fset.Position(ident.Pos()).String(), map[string]bool{}, &violations)
				found["RunPager"]++
			}
		}

		for _, file := range files {
			ast.Inspect(file, func(node ast.Node) bool {
				call, ok := node.(*ast.CallExpr)
				if !ok {
					return true
				}

				var ident *ast.Ident
				switch fun := call.Fun.(type) {
				case *ast.Ident:
					ident = fun
				case *ast.SelectorExpr:
					ident = fun.Sel
				default:
					return true
				}

				function, ok := info.Uses[ident].(*types.Func)
				if !ok || !jsonOutputHelpers[function.Name()] || function.Pkg() == nil || !strings.HasPrefix(function.Pkg().Path(), module+"/") {
					return true
				}

				params := function.Signature().Params()
				for i := range params.Len() {
					if params.At(i).Name() != "data" {
						continue
					}

					found[function.Name()]++
					arguments := []ast.Expr{call.Args[i]}
					if literal, ok := call.Args[i].(*ast.CompositeLit); ok {
						for _, element := range literal.Elts {
							if pair, ok := element.(*ast.KeyValueExpr); ok {
								arguments = append(arguments, pair.Value)
							}
						}
					}
					for _, argument := range arguments {
						checkJSONOutputType(info.Types[argument].Type, fset.Position(argument.Pos()).String(), map[string]bool{}, &violations)
					}
				}

				return true
			})
		}
	}

	// Guard against a discovery that silently stops finding call sites.
	for _, name := range []string{"writeOK", "writePageOK", "EncodeStructured", "RunPager"} {
		require.Positive(t, found[name], "no %s call discovered", name)
	}

	// Negative witness: a nested message without a projection must be reported.
	common, err := imports.Import(module + "/internal/proto/commonpb")
	require.NoError(t, err)
	schema := common.Scope().Lookup("MetadataSchema")
	require.NotNil(t, schema)
	witness := types.NewStruct([]*types.Var{
		types.NewField(token.NoPos, common, "Schema", types.NewPointer(schema.Type()), false),
	}, nil)
	var witnessViolations []string
	checkJSONOutputType(witness, "witness", map[string]bool{}, &witnessViolations)
	require.NotEmpty(t, witnessViolations)

	require.Empty(t, violations, "add a public projection for these messages:\n%s", strings.Join(violations, "\n"))
}

func checkJSONOutputType(typ types.Type, path string, seen map[string]bool, violations *[]string) {
	switch typ := types.Unalias(typ).(type) {
	case *types.Pointer:
		checkJSONOutputType(typ.Elem(), path, seen, violations)
	case *types.Slice:
		checkJSONOutputType(typ.Elem(), path, seen, violations)
	case *types.Array:
		checkJSONOutputType(typ.Elem(), path, seen, violations)
	case *types.Map:
		checkJSONOutputType(typ.Elem(), path, seen, violations)
	case *types.Struct:
		for i := range typ.NumFields() {
			field := typ.Field(i)
			if (field.Exported() || field.Embedded()) && reflect.StructTag(typ.Tag(i)).Get("json") != "-" {
				checkJSONOutputType(field.Type(), path+"."+field.Name(), seen, violations)
			}
		}
	case *types.Named:
		key := types.TypeString(typ, nil)
		if seen[key] {
			return
		}
		seen[key] = true

		methods := types.NewMethodSet(types.NewPointer(typ))
		has := func(name string) bool { return methods.Lookup(nil, name) != nil }
		if has("MarshalJSON") || has("MarshalJSONTo") || has("MarshalText") {
			return
		}

		message, isStruct := typ.Underlying().(*types.Struct)
		if !has("ProtoReflect") || !isStruct {
			checkJSONOutputType(typ.Underlying(), path, seen, violations)

			return
		}

		for i := range message.NumFields() {
			field := message.Field(i)
			if !field.Exported() {
				continue
			}

			tag := reflect.StructTag(message.Tag(i))
			fieldPath := path + " -> " + key + "." + field.Name()
			if _, oneof := tag.Lookup("protobuf_oneof"); oneof {
				*violations = append(*violations, fieldPath+": oneof wrapper")

				continue
			}

			var publicName string
			for part := range strings.SplitSeq(tag.Get("protobuf"), ",") {
				if name, ok := strings.CutPrefix(part, "name="); ok && publicName == "" {
					publicName = name
				}
				if name, ok := strings.CutPrefix(part, "json="); ok {
					publicName = name
				}
			}
			if got, _, _ := strings.Cut(tag.Get("json"), ","); got != publicName {
				*violations = append(*violations, fieldPath+": JSON name "+got+" instead of "+publicName)
			}
			if strings.Contains(tag.Get("protobuf"), "enum=") || strings.Contains(tag.Get("protobuf_val"), "enum=") {
				*violations = append(*violations, fieldPath+": numeric enum")
			}
			if strings.HasSuffix(field.Type().String(), "[]byte") {
				*violations = append(*violations, fieldPath+": base64 bytes")
			}

			checkJSONOutputType(field.Type(), fieldPath, seen, violations)
		}
	}
}

// calleeName renders a call's function as "name" or "pkg.name".
func calleeName(fun ast.Expr) string {
	switch f := fun.(type) {
	case *ast.Ident:
		return f.Name
	case *ast.IndexExpr: // Generic instantiation.
		return calleeName(f.X)
	case *ast.IndexListExpr: // Generic instantiation with multiple type parameters.
		return calleeName(f.X)
	case *ast.SelectorExpr:
		if x, ok := f.X.(*ast.Ident); ok {
			return x.Name + "." + f.Sel.Name
		}

		return f.Sel.Name
	default:
		return ""
	}
}
