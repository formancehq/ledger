package main

import (
	"bytes"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"strconv"
	"strings"
)

// A child forked by os/exec shares the parent's open file descriptions until
// it execs, so it briefly holds every flock and OFD lock of the test binary,
// such as the etcd WAL segment locks. A test that closes such a file and
// reopens it fails with "file already locked" when that window overlaps.
// Sequential top-level tests never overlap parallel ones, so a test that
// starts a subprocess must stay sequential; its own subtests may be parallel.
const parallelSubprocessMessage = "a test that starts a subprocess must not call t.Parallel() at top level:" +
	" the forked child holds the binary's file locks until it execs, which fails close-then-reopen" +
	" in concurrent tests; keep the test sequential and parallelize its subtests instead"

// isParallelSubprocessScope reports whether path is a root-module test file
// whose package may hold file locks.
func isParallelSubprocessScope(path string) bool {
	if !strings.HasSuffix(path, "_test.go") {
		return false
	}

	return filepath.Dir(path) == "." ||
		strings.HasPrefix(path, "cmd/") ||
		strings.HasPrefix(path, "internal/") ||
		strings.HasPrefix(path, "pkg/")
}

func checkParallelSubprocessTests(path string, source []byte) ([]finding, error) {
	mayStartSubprocess := bytes.Contains(source, []byte(`"os/exec"`)) ||
		bytes.Contains(source, []byte("StartProcess")) ||
		bytes.Contains(source, []byte("ForkExec"))
	if !isParallelSubprocessScope(path) || !mayStartSubprocess {
		return nil, nil
	}

	fileSet := token.NewFileSet()
	file, err := parser.ParseFile(fileSet, path, source, 0)
	if err != nil {
		return nil, fmt.Errorf("parsing Go source: %w", err)
	}

	importNames := map[string]map[string]struct{}{"os/exec": {}, "os": {}, "syscall": {}}
	dotImports := map[string]bool{}
	for _, spec := range file.Imports {
		importPath, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			return nil, fmt.Errorf("decoding import %q: %w", spec.Path.Value, err)
		}
		names, ok := importNames[importPath]
		if !ok {
			continue
		}
		name := filepath.Base(importPath)
		if spec.Name != nil {
			name = spec.Name.Name
		}
		dotImports[importPath] = name == "."
		if name != "." && name != "_" {
			names[name] = struct{}{}
		}
	}

	startsSubprocess := func(call *ast.CallExpr) bool {
		return callsAnyImportedFunction(call.Fun, importNames["os/exec"], dotImports["os/exec"], "Command", "CommandContext") ||
			callsImportedFunction(call.Fun, importNames["os"], dotImports["os"], "StartProcess") ||
			callsAnyImportedFunction(call.Fun, importNames["syscall"], dotImports["syscall"], "ForkExec", "StartProcess")
	}

	var findings []finding
	for _, declaration := range file.Decls {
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
					findings = append(findings, goFinding(fileSet, path, node.Pos(), parallelSubprocessMessage))
				}
			}

			return true
		})
	}

	return findings, nil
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
