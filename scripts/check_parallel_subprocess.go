package main

import (
	"bytes"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// A child forked by os/exec shares the parent's open file descriptions until
// it execs, so it briefly holds the etcd WAL segment locks of the test binary.
// A test that closes a WAL and reopens it fails with "file already locked" when
// that window overlaps. Sequential top-level tests never overlap parallel ones,
// so in a binary that opens WALs, a test that starts a subprocess must stay
// sequential; its own subtests may be parallel.
//
// A binary opens WALs when its TestMain calls waltest.UseSmallSegments, which
// the testing guide requires of every such binary.
const parallelSubprocessMessage = "in a test binary that opens WALs, a test that starts a subprocess must not call" +
	" t.Parallel() at top level: the forked child holds the WAL locks until it execs, which fails" +
	" close-then-reopen in concurrent tests; keep the test sequential and parallelize its subtests instead"

const waltestPackage = "github.com/formancehq/ledger/v3/internal/storage/wal/waltest"

func checkParallelSubprocess(files []string) ([]finding, error) {
	sources := map[string][]byte{}
	for _, path := range files {
		if !strings.HasSuffix(path, "_test.go") {
			continue
		}
		source, err := os.ReadFile(path) // #nosec G304 -- The contributor check reads files selected from its local checkout.
		if err != nil {
			return nil, fmt.Errorf("reading %s: %w", path, err)
		}
		sources[path] = source
	}

	return checkParallelSubprocessIn(sources)
}

type subprocessTestFile struct {
	fileSet *token.FileSet
	file    *ast.File
	imports map[string]importedNames
}

type importedNames struct {
	names map[string]struct{}
	dot   bool
}

func checkParallelSubprocessIn(sources map[string][]byte) ([]finding, error) {
	paths := make([]string, 0, len(sources))
	for path := range sources {
		paths = append(paths, path)
	}
	slices.Sort(paths)

	parsed := map[string]subprocessTestFile{}
	walDirectories := map[string]bool{}
	for _, path := range paths {
		source := sources[path]
		if !bytes.Contains(source, []byte("UseSmallSegments")) &&
			!bytes.Contains(source, []byte(`"os/exec"`)) &&
			!bytes.Contains(source, []byte("StartProcess")) &&
			!bytes.Contains(source, []byte("ForkExec")) {
			continue
		}

		fileSet := token.NewFileSet()
		file, err := parser.ParseFile(fileSet, path, source, 0)
		if err != nil {
			return nil, fmt.Errorf("parsing %s: %w", path, err)
		}
		imports, err := subprocessImports(file)
		if err != nil {
			return nil, fmt.Errorf("parsing %s: %w", path, err)
		}
		parsed[path] = subprocessTestFile{fileSet: fileSet, file: file, imports: imports}
		if callsUseSmallSegmentsFromTestMain(file, imports[waltestPackage]) {
			walDirectories[filepath.Dir(path)] = true
		}
	}

	var findings []finding
	for _, path := range paths {
		testFile, ok := parsed[path]
		if ok && walDirectories[filepath.Dir(path)] {
			findings = append(findings, parallelSubprocessTests(path, testFile)...)
		}
	}

	return findings, nil
}

func subprocessImports(file *ast.File) (map[string]importedNames, error) {
	imports := map[string]importedNames{}
	for _, importPath := range []string{"os/exec", "os", "syscall", waltestPackage} {
		imports[importPath] = importedNames{names: map[string]struct{}{}}
	}
	for _, spec := range file.Imports {
		importPath, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			return nil, fmt.Errorf("decoding import %q: %w", spec.Path.Value, err)
		}
		imported, ok := imports[importPath]
		if !ok {
			continue
		}
		name := filepath.Base(importPath)
		if spec.Name != nil {
			name = spec.Name.Name
		}
		if name == "." {
			imported.dot = true
		} else if name != "_" {
			imported.names[name] = struct{}{}
		}
		imports[importPath] = imported
	}

	return imports, nil
}

func callsUseSmallSegmentsFromTestMain(file *ast.File, waltest importedNames) bool {
	for _, declaration := range file.Decls {
		function, ok := declaration.(*ast.FuncDecl)
		if !ok || function.Recv != nil || function.Name.Name != "TestMain" || function.Body == nil {
			continue
		}
		found := false
		ast.Inspect(function.Body, func(node ast.Node) bool {
			if call, ok := node.(*ast.CallExpr); ok && callsImportedFunction(call.Fun, waltest.names, waltest.dot, "UseSmallSegments") {
				found = true
			}

			return !found
		})
		if found {
			return true
		}
	}

	return false
}

func parallelSubprocessTests(path string, testFile subprocessTestFile) []finding {
	execImport, osImport, syscallImport := testFile.imports["os/exec"], testFile.imports["os"], testFile.imports["syscall"]
	startsSubprocess := func(call *ast.CallExpr) bool {
		return callsAnyImportedFunction(call.Fun, execImport.names, execImport.dot, "Command", "CommandContext") ||
			callsImportedFunction(call.Fun, osImport.names, osImport.dot, "StartProcess") ||
			callsAnyImportedFunction(call.Fun, syscallImport.names, syscallImport.dot, "ForkExec", "StartProcess")
	}

	var findings []finding
	for _, declaration := range testFile.file.Decls {
		test, ok := declaration.(*ast.FuncDecl)
		if !ok || test.Recv != nil || test.Body == nil || !strings.HasPrefix(test.Name.Name, "Test") {
			continue
		}
		parameter := testingTParameter(test)
		if parameter == "" {
			continue
		}

		spawns := false
		ast.Inspect(test.Body, func(node ast.Node) bool {
			if call, ok := node.(*ast.CallExpr); ok && startsSubprocess(call) {
				spawns = true
			}

			return !spawns
		})
		if !spawns {
			continue
		}

		ast.Inspect(test.Body, func(node ast.Node) bool {
			switch node := node.(type) {
			case *ast.FuncLit:
				return false
			case *ast.CallExpr:
				selector, ok := node.Fun.(*ast.SelectorExpr)
				if !ok || selector.Sel.Name != "Parallel" || len(node.Args) != 0 {
					return true
				}
				if receiver, ok := selector.X.(*ast.Ident); ok && receiver.Name == parameter {
					findings = append(findings, goFinding(testFile.fileSet, path, node.Pos(), parallelSubprocessMessage))
				}
			}

			return true
		})
	}

	return findings
}

// testingTParameter returns the name of test's *testing.T parameter, or "" if
// it has none.
func testingTParameter(test *ast.FuncDecl) string {
	for _, field := range test.Type.Params.List {
		star, ok := field.Type.(*ast.StarExpr)
		if !ok {
			continue
		}
		selector, ok := star.X.(*ast.SelectorExpr)
		if !ok || selector.Sel.Name != "T" || len(field.Names) != 1 {
			continue
		}
		if packageName, ok := selector.X.(*ast.Ident); ok && packageName.Name == "testing" {
			return field.Names[0].Name
		}
	}

	return ""
}
