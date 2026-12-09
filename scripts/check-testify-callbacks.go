package main

import (
	"go/ast"
	"go/token"
	"slices"
	"strconv"
	"strings"
)

func checkTestifyCallbacks(fileSet *token.FileSet, path string, file *ast.File) []finding {
	const (
		assertPath  = "github.com/stretchr/testify/assert"
		requirePath = "github.com/stretchr/testify/require"
	)
	imports := map[string]string{}
	for _, spec := range file.Imports {
		pkg, err := strconv.Unquote(spec.Path.Value)
		if err != nil || (pkg != assertPath && pkg != requirePath) {
			continue
		}
		name := "require"
		if pkg == assertPath {
			name = "assert"
		}
		if spec.Name != nil {
			name = spec.Name.Name
		}
		if name != "." && name != "_" {
			imports[name] = pkg
		}
	}
	if len(imports) == 0 {
		return nil
	}

	var findings []finding
	callbacks := map[*ast.FuncLit]bool{}
	ast.PreorderStack(file, nil, func(node ast.Node, stack []ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok {
			return true
		}
		pkg, name := testifyFunction(call.Fun, imports)
		poll := strings.TrimSuffix(name, "f")
		if pkg != "" && (poll == "Eventually" || poll == "EventuallyWithT") && len(call.Args) >= 2 {
			if callback, ok := ast.Unparen(call.Args[1]).(*ast.FuncLit); ok {
				callbacks[callback] = true
			}
		}
		if len(call.Args) == 0 || pkg != requirePath || name == "New" {
			return true
		}
		target, ok := ast.Unparen(call.Args[0]).(*ast.Ident)
		if !ok || target.Obj == nil {
			return true
		}
		for _, ancestor := range slices.Backward(stack) {
			literal, _ := ancestor.(*ast.FuncLit)
			if !callbacks[literal] {
				continue
			}
			// Only check captured targets. A local target may be the
			// callback's collector or the T of a nested subtest.
			if target.Obj.Pos() < literal.Pos() {
				findings = append(findings, goFinding(fileSet, path, call.Fun.Pos(),
					"fatal Testify assertion in an Eventually callback; return a condition, use the EventuallyWithT collector, or assert after polling"))
			}

			break
		}

		return true
	})

	return findings
}

func testifyFunction(fun ast.Expr, imports map[string]string) (pkg, name string) {
	selector, ok := ast.Unparen(fun).(*ast.SelectorExpr)
	if !ok {
		return "", ""
	}
	receiver, ok := ast.Unparen(selector.X).(*ast.Ident)
	if !ok || receiver.Obj != nil {
		return "", ""
	}

	return imports[receiver.Name], selector.Sel.Name
}
