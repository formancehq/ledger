package main

import (
	"go/ast"
	"go/token"
	"path"
	"slices"
	"strconv"
	"strings"
)

func checkTestifyCallbacks(fileSet *token.FileSet, filename string, file *ast.File) []finding {
	const (
		assertPath  = "github.com/stretchr/testify/assert"
		requirePath = "github.com/stretchr/testify/require"
	)
	imports := map[string]string{}
	var hasRequire bool
	for _, spec := range file.Imports {
		pkg, err := strconv.Unquote(spec.Path.Value)
		if err != nil || (pkg != assertPath && pkg != requirePath && pkg != "testing") {
			continue
		}
		name := path.Base(pkg)
		if spec.Name != nil {
			name = spec.Name.Name
		}
		if name != "." && name != "_" {
			imports[name] = pkg
			hasRequire = hasRequire || pkg == requirePath
		}
	}
	if !hasRequire {
		return nil
	}

	var findings []finding
	callbacks := map[*ast.FuncLit]bool{}
	cleanups := map[*ast.FuncLit]*ast.Ident{}
	ast.PreorderStack(file, nil, func(node ast.Node, stack []ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok {
			return true
		}
		if len(call.Args) == 1 {
			if callback, ok := ast.Unparen(call.Args[0]).(*ast.FuncLit); ok {
				if receiver := cleanupTest(call.Fun, imports); receiver != nil {
					cleanups[callback] = receiver
				}
			}
		}
		pkg, name := importedSelector(call.Fun, imports)
		poll := strings.TrimSuffix(name, "f")
		if (pkg == assertPath || pkg == requirePath) && (poll == "Eventually" || poll == "EventuallyWithT") && len(call.Args) >= 2 {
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
			// A cleanup runs on its test goroutine. A polling callback
			// closer to the assertion still takes precedence.
			if receiver := cleanups[literal]; receiver != nil && receiver.Obj == target.Obj {
				break
			}
			if !callbacks[literal] {
				continue
			}
			// Only check captured targets. A local target may be the
			// callback's collector or the T of a nested subtest.
			if target.Obj.Pos() < literal.Pos() {
				findings = append(findings, goFinding(fileSet, filename, call.Fun.Pos(),
					"fatal Testify assertion in an Eventually callback; return a condition, use the EventuallyWithT collector, or assert after polling"))
			}

			break
		}

		return true
	})

	return findings
}

// cleanupTest recognizes Cleanup on a concrete standard testing parameter.
// Interface dispatch can reach a wrapper that runs Cleanup inline.
func cleanupTest(fun ast.Expr, imports map[string]string) *ast.Ident {
	selector, ok := ast.Unparen(fun).(*ast.SelectorExpr)
	if !ok || selector.Sel.Name != "Cleanup" {
		return nil
	}
	receiver, ok := ast.Unparen(selector.X).(*ast.Ident)
	if !ok || receiver.Obj == nil {
		return nil
	}
	field, ok := receiver.Obj.Decl.(*ast.Field)
	if !ok {
		return nil
	}
	pointer, ok := ast.Unparen(field.Type).(*ast.StarExpr)
	if !ok {
		return nil
	}
	pkg, name := importedSelector(pointer.X, imports)
	if pkg == "testing" && (name == "T" || name == "B" || name == "F") {
		return receiver
	}

	return nil
}

func importedSelector(fun ast.Expr, imports map[string]string) (pkg, name string) {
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
