package main

import (
	"bytes"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
)

type finding struct {
	path    string
	line    int
	column  int
	message string
}

func main() {
	fuzzInventoryOnly := len(os.Args) == 2 && os.Args[1] == "--fuzz-inventory"
	docIssueKeysOnly := len(os.Args) == 2 && os.Args[1] == "--doc-issue-keys"
	testifyCallbacksOnly := len(os.Args) == 2 && os.Args[1] == "--testify-callbacks"
	if len(os.Args) > 1 && !fuzzInventoryOnly && !docIssueKeysOnly && !testifyCallbacksOnly {
		fmt.Fprintln(os.Stderr, "usage: check-repo-invariants [--fuzz-inventory | --doc-issue-keys | --testify-callbacks]")
		os.Exit(2)
	}

	if err := chdirToRepositoryRoot(); err != nil {
		fmt.Fprintf(os.Stderr, "check-repo-invariants: locating repository root: %v\n", err)
		os.Exit(1)
	}

	var pathspec []string
	if docIssueKeysOnly {
		pathspec = []string{"docs/"}
	}
	files, err := repositoryFiles(pathspec...)
	if err != nil {
		fmt.Fprintf(os.Stderr, "check-repo-invariants: listing repository files: %v\n", err)
		os.Exit(1)
	}

	failed := false

	if !fuzzInventoryOnly && !testifyCallbacksOnly {
		failed = checkDocIssueKeys(files)
	}

	if !fuzzInventoryOnly && !docIssueKeysOnly {
		for _, path := range files {
			findings, err := checkFile(path, testifyCallbacksOnly)
			if err != nil {
				fmt.Fprintf(os.Stderr, "check-repo-invariants: checking %s: %v\n", path, err)
				failed = true

				continue
			}

			for _, item := range findings {
				printFinding(item)
				failed = true
			}
		}
	}

	if testifyCallbacksOnly {
		if failed {
			os.Exit(1)
		}
		fmt.Println("Testify callbacks: PASS")

		return
	}

	// One guard for every whole-repository check: a second block invites the
	// next check to be added to only one of them and skip its gate here.
	if !fuzzInventoryOnly && !docIssueKeysOnly {
		for _, check := range []struct {
			subject string
			run     func() ([]finding, error)
		}{
			{"STRICT_SOMETIMES", func() ([]finding, error) { return checkStrictSometimes(files) }},
			{"armed coverage", func() ([]finding, error) { return checkArmedCoverage(files) }},
			{"the SDK pin", checkSDKPin},
			{"subprocess tests in WAL binaries", func() ([]finding, error) { return checkParallelSubprocess(files) }},
		} {
			checkFindings, err := check.run()
			if err != nil {
				fmt.Fprintf(os.Stderr, "check-repo-invariants: checking %s: %v\n", check.subject, err)
				failed = true
			}

			for _, item := range checkFindings {
				printFinding(item)
				failed = true
			}
		}
	}

	if !docIssueKeysOnly {
		fuzzFindings, err := checkFuzzInventory(files)
		if err != nil {
			fmt.Fprintf(os.Stderr, "check-repo-invariants: checking fuzz inventory: %v\n", err)
			failed = true
		} else {
			for _, item := range fuzzFindings {
				printFinding(item)
				failed = true
			}
		}
	}

	if failed {
		fmt.Fprintln(os.Stderr, "check-repo-invariants: FAIL")
		os.Exit(1)
	}

	fmt.Println("check-repo-invariants: PASS")
}

func printFinding(item finding) {
	fmt.Printf("%s:%d:%d: ERROR: %s\n", item.path, item.line, item.column, item.message)
}

func chdirToRepositoryRoot() error {
	if root := strings.TrimSpace(os.Getenv("LEDGER_REPO_ROOT")); root != "" {
		return os.Chdir(root)
	}

	output, err := exec.Command("git", "rev-parse", "--show-toplevel").Output()
	if err != nil {
		return err
	}

	return os.Chdir(strings.TrimSpace(string(output)))
}

func repositoryFiles(pathspec ...string) ([]string, error) {
	args := append([]string{"ls-files", "--cached", "--others", "--exclude-standard", "-z", "--"}, pathspec...)
	cmd := exec.Command("git", args...) // #nosec G204 -- Pathspecs are fixed by the checker and follow the option terminator.

	output, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("running git ls-files: %w", err)
	}

	parts := bytes.Split(output, []byte{0})
	files := make([]string, 0, len(parts))

	for _, part := range parts {
		if len(part) == 0 {
			continue
		}

		path := string(part)
		if _, err := os.Lstat(path); err != nil {
			if os.IsNotExist(err) {
				// Git still lists tracked files deleted in the worktree.
				continue
			}

			return nil, fmt.Errorf("stating %s: %w", path, err)
		}
		files = append(files, path)
	}

	return files, nil
}

func checkFile(path string, testifyCallbacksOnly bool) ([]finding, error) {
	if testifyCallbacksOnly && !strings.HasSuffix(path, "_test.go") {
		return nil, nil
	}
	info, err := os.Stat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}

		return nil, fmt.Errorf("stating file: %w", err)
	}

	if !info.Mode().IsRegular() {
		return nil, nil
	}

	source, err := os.ReadFile(path) // #nosec G304 -- The contributor check reads files selected from its local checkout or CLI input.
	if err != nil {
		return nil, fmt.Errorf("reading file: %w", err)
	}

	if testifyCallbacksOnly {
		fileSet := token.NewFileSet()
		file, err := parser.ParseFile(fileSet, path, source, 0)
		if err != nil {
			return nil, fmt.Errorf("parsing Go source: %w", err)
		}

		return checkTestifyCallbacks(fileSet, path, file), nil
	}

	switch {
	case path == defaultCIWorkflowPath:
		return checkModelWorkloadTestReachability(path, source)
	case path == justfilePath:
		return checkModelWorkloadRecipe(source), nil
	case strings.HasSuffix(path, ".go"):
		return checkGoSource(path, source)
	default:
		return nil, nil
	}
}

func checkGoSource(path string, source []byte) ([]finding, error) {
	checkSleep := strings.HasSuffix(path, "_test.go")
	checkEnvironment := isDeterministicFSMPath(path) && !checkSleep
	checkBoundaryImport := isBusinessCorePath(path)
	checkAttributionConstruction := !checkSleep &&
		!strings.HasPrefix(path, "internal/proto/") &&
		path != "internal/adapter/auth/caller_snapshot.go" &&
		path != "internal/domain/attribution/attribution.go" &&
		(bytes.Contains(source, []byte("github.com/formancehq/ledger/pkg/proto/v3/ledgerpb")) ||
			bytes.Contains(source, []byte("github.com/formancehq/ledger/v3/internal/proto/commonpb")) ||
			bytes.Contains(source, []byte("github.com/formancehq/ledger/v3/internal/domain/attribution")) ||
			bytes.Contains(source, []byte("github.com/formancehq/ledger/v3/internal/pkg/commands")) ||
			bytes.Contains(source, []byte("github.com/formancehq/ledger/v3/internal/adapter/auth")))
	if !checkSleep && !checkEnvironment && !checkBoundaryImport && !checkAttributionConstruction {
		return nil, nil
	}

	fileSet := token.NewFileSet()
	file, err := parser.ParseFile(fileSet, path, source, 0)
	if err != nil {
		return nil, fmt.Errorf("parsing Go source: %w", err)
	}

	var (
		timeNames        = map[string]struct{}{}
		osNames          = map[string]struct{}{}
		attributionNames = map[string]struct{}{}
		commandsNames    = map[string]struct{}{}
		authNames        = map[string]struct{}{}
		synctestNames    = map[string]struct{}{}
		timeDot          bool
		osDot            bool
		attributionDot   bool
		commandsDot      bool
		authDot          bool
		synctestDot      bool
	)

	for _, spec := range file.Imports {
		importPath, err := strconv.Unquote(spec.Path.Value)
		if err != nil {
			return nil, fmt.Errorf("decoding import %q: %w", spec.Path.Value, err)
		}

		name := filepath.Base(importPath)
		if spec.Name != nil {
			name = spec.Name.Name
		}

		switch importPath {
		case "time":
			timeDot = name == "."
			if name != "." && name != "_" {
				timeNames[name] = struct{}{}
			}
		case "os":
			osDot = name == "."
			if name != "." && name != "_" {
				osNames[name] = struct{}{}
			}
		case "github.com/formancehq/ledger/v3/internal/domain/attribution":
			attributionDot = name == "."
			if name != "." && name != "_" {
				attributionNames[name] = struct{}{}
			}
		case "github.com/formancehq/ledger/v3/internal/pkg/commands":
			commandsDot = name == "."
			if name != "." && name != "_" {
				commandsNames[name] = struct{}{}
			}
		case "github.com/formancehq/ledger/v3/internal/adapter/auth":
			authDot = name == "."
			if name != "." && name != "_" {
				authNames[name] = struct{}{}
			}
		case "testing/synctest":
			synctestDot = name == "."
			if name != "." && name != "_" {
				synctestNames[name] = struct{}{}
			}
		}
	}

	// time.Sleep runs on the fake clock inside a synctest bubble, so it is
	// deterministic there. Only the function literal passed directly to
	// synctest.Test is recognised: a helper called from a bubble cannot be
	// proven to run inside one. A nested literal that is stored or returned
	// rather than called may run after the bubble ends, so it is not exempt.
	var bubbles, escaping []ast.Node
	if checkSleep {
		ast.Inspect(file, func(node ast.Node) bool {
			call, ok := node.(*ast.CallExpr)
			if !ok || len(call.Args) != 2 || !callsImportedFunction(call.Fun, synctestNames, synctestDot, "Test") {
				return true
			}
			if body, ok := call.Args[1].(*ast.FuncLit); ok {
				bubbles = append(bubbles, body)
				escaping = append(escaping, escapingFuncLits(body)...)
			}

			return true
		})
	}

	var findings []finding

	if checkBoundaryImport {
		for _, spec := range file.Imports {
			importPath, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				return nil, fmt.Errorf("decoding import %q: %w", spec.Path.Value, err)
			}

			if importPath == apierrPackage {
				findings = append(findings, goFinding(fileSet, path, spec.Path.Pos(),
					"the business core must not import "+apierrPackage+
						"; a failure decoded from a peer is an adapter-boundary representation and"+
						" must never be raised by admission, the FSM or order processing, nor persisted,"+
						" frozen, audited or hashed"))
			}

			if !checkSleep && strings.HasPrefix(path, "internal/application/admission/") {
				switch strings.TrimPrefix(importPath, "github.com/formancehq/ledger/v3/") {
				case "internal/storage/readstore", "internal/storage/usagestore",
					"internal/application/indexbuilder", "internal/application/auditindexer", "internal/application/usagebuilder":
					findings = append(findings, goFinding(fileSet, path, spec.Path.Pos(),
						"admission must not depend on derived stores or their builders"))
				}
			}
		}
	}

	ast.Inspect(file, func(node ast.Node) bool {
		if checkAttributionConstruction {
			if literal, ok := node.(*ast.CompositeLit); ok {
				if selector, ok := literal.Type.(*ast.SelectorExpr); ok && selector.Sel.Name == "CallerSnapshot" {
					findings = append(findings, goFinding(
						fileSet,
						path,
						literal.Pos(),
						"caller snapshots must be constructed by the auth or attribution package",
					))
				}
			}

			if assignment, ok := node.(*ast.AssignStmt); ok && !callerAssignmentAllowed(path) {
				for _, lhs := range assignment.Lhs {
					if selector, ok := lhs.(*ast.SelectorExpr); ok && selector.Sel.Name == "CallerSnapshot" {
						findings = append(findings, goFinding(
							fileSet, path, selector.Pos(),
							"caller attribution may only be attached at admission or an allowlisted system producer",
						))
					}
				}
			}

			if field, ok := node.(*ast.KeyValueExpr); ok && !callerAssignmentAllowed(path) {
				if ident, ok := field.Key.(*ast.Ident); ok && ident.Name == "CallerSnapshot" {
					findings = append(findings, goFinding(
						fileSet, path, field.Pos(),
						"caller attribution may only be attached at admission or an allowlisted system producer",
					))
				}
			}
		}

		call, ok := node.(*ast.CallExpr)
		if !ok {
			return true
		}

		if checkSleep && callsImportedFunction(call.Fun, timeNames, timeDot, "Sleep") &&
			(!withinAny(bubbles, call.Pos()) || withinAny(escaping, call.Pos())) {
			findings = append(findings, goFinding(
				fileSet,
				path,
				call.Fun.Pos(),
				"tests must not use time.Sleep outside a synctest.Test bubble; use synctest, deterministic synchronization or require.Eventually",
			))
		}

		if checkEnvironment && callsAnyImportedFunction(
			call.Fun,
			osNames,
			osDot,
			"Getenv",
			"LookupEnv",
			"Environ",
		) {
			findings = append(findings, goFinding(
				fileSet,
				path,
				call.Fun.Pos(),
				"deterministic FSM paths must not read node-local environment state directly; gate local policy in admission instead",
			))
		}

		if !checkSleep && callsAnyImportedFunction(call.Fun, attributionNames, attributionDot, "New", "NewSystem") && !attributionConstructorAllowed(path) {
			findings = append(findings, goFinding(
				fileSet, path, call.Fun.Pos(),
				"attribution capabilities may only be minted at authenticated or trusted forwarding boundaries",
			))
		}

		if !checkSleep && callsImportedFunction(call.Fun, commandsNames, commandsDot, "SystemCallerSnapshot") && !systemProducerAllowed(path) {
			findings = append(findings, goFinding(
				fileSet, path, call.Fun.Pos(),
				"system caller attribution is restricted to the named producer allowlist",
			))
		}

		if !checkSleep && callsImportedFunction(call.Fun, commandsNames, commandsDot, "NewCommand") && !proposalBuilderAllowed(path) {
			findings = append(findings, goFinding(
				fileSet, path, call.Fun.Pos(),
				"write proposals may only be built by admission or an allowlisted system producer",
			))
		}

		if !checkSleep && callsImportedFunction(call.Fun, authNames, authDot, "WithSystemActor") && path != "internal/bootstrap/module.go" {
			findings = append(findings, goFinding(
				fileSet, path, call.Fun.Pos(),
				"system actor contexts may only be established by the bootstrap wiring for named producers",
			))
		}

		if !checkSleep && callsImportedFunction(call.Fun, authNames, authDot, "WithForwardedAttribution") && path != "internal/adapter/grpc/server_bucket.go" {
			findings = append(findings, goFinding(
				fileSet, path, call.Fun.Pos(),
				"forwarded attribution may only be attached after cluster-peer authentication",
			))
		}

		return true
	})

	return findings, nil
}

func attributionConstructorAllowed(path string) bool {
	return path == "internal/domain/attribution/attribution.go" ||
		path == "internal/adapter/auth/caller_snapshot.go" ||
		path == "internal/adapter/grpc/server_bucket.go" ||
		path == "internal/pkg/commands/system_caller.go"
}

func systemProducerAllowed(path string) bool {
	// node/drain.go is reached only through the authenticated ClusterService
	// BeginDrain RPC; it submits the operator's internal Raft marker.
	switch path {
	case "internal/application/backup/cleanup.go",
		"internal/application/backup/orchestrator.go",
		"internal/application/events/emitter.go",
		"internal/application/mirror/worker.go",
		"internal/adapter/auth/caller_snapshot.go",
		"internal/bootstrap/module.go",
		"internal/infra/node/drain.go":
		return true
	default:
		return false
	}
}

func proposalBuilderAllowed(path string) bool {
	return path == "internal/application/admission/admission.go" || systemProducerAllowed(path)
}

func callerAssignmentAllowed(path string) bool {
	return path == "internal/application/admission/admission.go" ||
		path == "internal/infra/state/machine.go" ||
		systemProducerAllowed(path)
}

func callsAnyImportedFunction(
	expression ast.Expr,
	packageNames map[string]struct{},
	dotImport bool,
	functionNames ...string,
) bool {
	for _, name := range functionNames {
		if callsImportedFunction(expression, packageNames, dotImport, name) {
			return true
		}
	}

	return false
}

func callsImportedFunction(
	expression ast.Expr,
	packageNames map[string]struct{},
	dotImport bool,
	functionName string,
) bool {
	switch expression := expression.(type) {
	case *ast.SelectorExpr:
		identifier, ok := expression.X.(*ast.Ident)
		if !ok || identifier.Obj != nil || expression.Sel.Name != functionName {
			return false
		}

		_, ok = packageNames[identifier.Name]

		return ok
	case *ast.Ident:
		return dotImport && expression.Obj == nil && expression.Name == functionName
	default:
		return false
	}
}

// escapingFuncLits returns the function literals nested in a bubble that may
// run after it returns. A literal stays in the bubble only when it is invoked
// in place (including through go and defer) or registered with Cleanup on the
// bubble's own t, which runs before the bubble ends. Any other callback
// argument may be retained by its callee, so it counts as escaping.
func escapingFuncLits(bubble *ast.FuncLit) []ast.Node {
	// Compare resolved objects, not names: a nested block may shadow the
	// bubble's t with the enclosing test, whose cleanups run after the bubble.
	var bubbleT *ast.Ident
	if params := bubble.Type.Params.List; len(params) == 1 && len(params[0].Names) == 1 {
		bubbleT = params[0].Names[0]
	}
	runsInBubble := func(literal *ast.FuncLit, parent ast.Node) bool {
		call, ok := parent.(*ast.CallExpr)
		if !ok {
			return false
		}
		if call.Fun == literal {
			return true
		}
		selector, ok := call.Fun.(*ast.SelectorExpr)
		if !ok || selector.Sel.Name != "Cleanup" {
			return false
		}
		receiver, ok := selector.X.(*ast.Ident)

		return ok && bubbleT != nil && bubbleT.Obj != nil && receiver.Obj == bubbleT.Obj
	}

	var escaping []ast.Node
	stack := []ast.Node{bubble}
	ast.Inspect(bubble.Body, func(node ast.Node) bool {
		if node == nil {
			stack = stack[:len(stack)-1]

			return true
		}
		if literal, ok := node.(*ast.FuncLit); ok && !runsInBubble(literal, stack[len(stack)-1]) {
			escaping = append(escaping, literal)
		}
		stack = append(stack, node)

		return true
	})

	return escaping
}

func withinAny(nodes []ast.Node, position token.Pos) bool {
	for _, node := range nodes {
		if node.Pos() <= position && position < node.End() {
			return true
		}
	}

	return false
}

func goFinding(fileSet *token.FileSet, path string, position token.Pos, message string) finding {
	location := fileSet.Position(position)

	return finding{
		path:    path,
		line:    location.Line,
		column:  location.Column,
		message: message,
	}
}

// apierrPackage is the API boundary representation of a failure decoded from a
// peer. It is legitimate at an adapter boundary and nowhere else.
const apierrPackage = "github.com/formancehq/ledger/v3/internal/adapter/apierr"

// isBusinessCorePath reports whether path belongs to the business core: the
// packages that raise, freeze, audit and hash business failures.
//
// EN-1980: a decoded remote failure carries a reason and message belonging to
// the *sending* build. The audit chain hashes an error's Error() string, so a
// message that varies with a peer's version would break the chain; a frozen
// idempotency outcome replays a reason that must stay enum-bound. Keeping the
// boundary type out of these trees is a dependency rule, not a type-system
// guarantee — this check is what enforces it. internal/domain is listed for
// completeness: apierr imports it, so that direction is already a compile
// error, and the rule states the intent rather than relying on the cycle.
func isBusinessCorePath(path string) bool {
	for _, prefix := range []string{
		"internal/domain/",
		"internal/application/admission/",
		"internal/infra/state/",
		"internal/infra/plan/",
		"internal/infra/preload/",
	} {
		if strings.HasPrefix(path, prefix) {
			return true
		}
	}

	return false
}

func isDeterministicFSMPath(path string) bool {
	for _, prefix := range []string{
		"internal/infra/state/",
		"internal/infra/plan/",
		"internal/infra/preload/",
		"internal/domain/processing/",
	} {
		if strings.HasPrefix(path, prefix) {
			return true
		}
	}

	return false
}
