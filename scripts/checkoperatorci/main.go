package main

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"
)

const (
	operatorTestsWorkflowPath  = ".github/workflows/main.yml"
	operatorTestsJobID         = "Tests-Operator"
	operatorTestsCommand       = `nix develop .#ci --command just operator-test`
	operatorIntegrationCommand = `nix develop .#operator-tests --command just operator-test-integration`
	operatorJustfilePath       = "justfile"
	operatorUnitRecipe         = `env -u GOROOT python3 scripts/go-test-results.py capture operator-unit go -C misc/operator test ./...`
	operatorIntegrationRecipe  = `#!/usr/bin/env bash
set -euo pipefail
unset GOROOT
KUBEBUILDER_ASSETS=$(setup-envtest use 1.32.x -p path)
export KUBEBUILDER_ASSETS
python3 scripts/go-test-results.py capture operator-integration go -C misc/operator test -race -tags integration ./... -count=1 -parallel 4 -timeout 20m`
)

func main() {
	repoRoot := strings.TrimSpace(os.Getenv("LEDGER_REPO_ROOT"))
	if repoRoot == "" {
		root, err := exec.Command("git", "rev-parse", "--show-toplevel").Output()
		if err != nil {
			fmt.Fprintf(os.Stderr, "check-operator-tests-reachability: locating repository root: %v\n", err)
			os.Exit(1)
		}
		repoRoot = strings.TrimSpace(string(root))
	}
	if err := os.Chdir(repoRoot); err != nil {
		fmt.Fprintf(os.Stderr, "check-operator-tests-reachability: chdir repository root: %v\n", err)
		os.Exit(1)
	}

	checks := []struct {
		path  string
		check func([]byte) error
	}{
		{operatorTestsWorkflowPath, checkOperatorTestsWorkflow},
		{operatorJustfilePath, checkOperatorIntegrationRecipe},
		{operatorJustfilePath, checkOperatorUnitRecipe},
	}
	for _, check := range checks {
		source, err := os.ReadFile(check.path)
		if err != nil {
			fmt.Fprintf(os.Stderr, "check-operator-tests-reachability: reading %s: %v\n", check.path, err)
			os.Exit(1)
		}
		if err := check.check(source); err != nil {
			fmt.Fprintf(os.Stderr, "%s:1:1: ERROR: %v\n", check.path, err)
			fmt.Fprintln(os.Stderr, "check-operator-tests-reachability: FAIL")
			os.Exit(1)
		}
	}

	fmt.Println("check-operator-tests-reachability: PASS")

	if err := checkRepositoryWorkflows(".github/workflows"); err != nil {
		fmt.Fprintf(os.Stderr, "ERROR: %v\n", err)
		fmt.Fprintln(os.Stderr, "check-workflow-just-commands: FAIL")
		os.Exit(1)
	}

	fmt.Println("check-workflow-just-commands: PASS")
}

// directCommand matches validation, build, maintenance and publication commands
// that belong in a Just recipe. The capture ends at the next shell separator.
var directCommand = regexp.MustCompile(`(?m)(?:^|[\s;&|("'\x60])((?:` +
	`go\s+(?:-C\s+\S+\s+)?(?:build|fmt|generate|install|mod|run|test|tool|vet)\b|` +
	`(?:golangci-lint|goreleaser|pulumi)\s|` +
	`docker\s+(?:build|push|bake|buildx\s+(?:build|bake|imagetools\s+create))\b|` +
	`helm\s+(?:lint|package|push)\b|` +
	`(?:bash|sh|python3?)\s+(?:(?:-\S+|pipefail)\s+)*[\w./-]*(?:scripts/|\.sh\b|\.py\b)|` +
	`(?:\./)?scripts/|\./[\w./-]+\.sh\b` +
	`)[^\n;&|]*)`)

// directCommandExceptions lists exact commands, keyed by workflow and job.
var directCommandExceptions = map[string][]string{
	// Entry point of the repository invariants themselves.
	"invariants.yml/invariants": {`bash scripts/check-repo-invariants`},
	// Compile-only checks and Windows cross-compilation without a shared recipe.
	"main.yml/Build": {
		`go build ./...`,
		`go build -o build/ledgerctl-windows-amd64.exe ./cmd/ledgerctl`,
		`go build -o build/ledgerctl-windows-arm64.exe ./cmd/ledgerctl"`,
		`go build ./..."`,
	},
	// Summary of the profiles downloaded from the test jobs.
	"main.yml/Coverage": {`go tool cover -func=merged.out`},
	// Direct Pulumi calls documented in performance-benchmarks.md.
	"perf.yml/Submit": {
		`pulumi login "$PULUMI_BACKEND_URL" --non-interactive`,
		`pulumi stack init "$stack" --non-interactive`,
		`pulumi up --yes --skip-preview --non-interactive --config "perf:k8s-context=eks-acme-dev-euw1-01" --config "perf:profile=$PROFILE" --config "perf:commit=$SHA" --config "perf:image=$IMAGE" --config "perf:run-id=$GITHUB_RUN_ID" --config "perf:run-attempt=$GITHUB_RUN_ATTEMPT" --config "perf:pr=$PR" --config "perf:when-busy=$WHEN_BUSY" --config "perf:workload-commit=$workload"`,
	},
	// Adds the human-facing PR tag to the image already built through Just.
	"pr-images.yml/Build-PR-Image": {`docker buildx imagetools create --tag "$image" "$build_image@$digest"`},
}

func checkRepositoryWorkflows(directory string) error {
	paths, err := filepath.Glob(filepath.Join(directory, "*.y*ml"))
	if err != nil {
		return fmt.Errorf("list workflows: %w", err)
	}
	if len(paths) == 0 {
		return fmt.Errorf("no workflows found in %s", directory)
	}

	root, err := os.OpenRoot(directory)
	if err != nil {
		return fmt.Errorf("open workflows: %w", err)
	}
	defer func() { _ = root.Close() }()

	for _, path := range paths {
		source, err := root.ReadFile(filepath.Base(path))
		if err != nil {
			return fmt.Errorf("read workflow: %w", err)
		}
		if err := checkWorkflowJustCommands(filepath.Base(path), source); err != nil {
			return err
		}
	}

	return nil
}

func checkWorkflowJustCommands(name string, source []byte) error {
	var workflow struct {
		Jobs map[string]struct {
			Steps []struct {
				Run string `yaml:"run"`
			} `yaml:"steps"`
		} `yaml:"jobs"`
	}

	if err := yaml.Unmarshal(source, &workflow); err != nil {
		return fmt.Errorf("%s: parse workflow YAML: %w", name, err)
	}

	for _, jobID := range slices.Sorted(maps.Keys(workflow.Jobs)) {
		for _, step := range workflow.Jobs[jobID].Steps {
			var script strings.Builder
			for line := range strings.Lines(step.Run) {
				if !strings.HasPrefix(strings.TrimSpace(line), "#") {
					script.WriteString(line)
				}
			}

			joined := strings.ReplaceAll(script.String(), "\\\n", " ")
			for _, match := range directCommand.FindAllStringSubmatch(joined, -1) {
				command := normalizeWorkflowCommand(match[1])
				if !slices.Contains(directCommandExceptions[name+"/"+jobID], command) {
					return fmt.Errorf("%s: job %q runs %q directly; use a just recipe or document an exact exception", name, jobID, command)
				}
			}
		}
	}

	return nil
}

func checkOperatorTestsWorkflow(source []byte) error {
	var workflow struct {
		Jobs map[string]struct {
			If              any `yaml:"if"`
			ContinueOnError any `yaml:"continue-on-error"`
			Steps           []struct {
				If              any    `yaml:"if"`
				ContinueOnError any    `yaml:"continue-on-error"`
				Run             string `yaml:"run"`
			} `yaml:"steps"`
		} `yaml:"jobs"`
	}

	if err := yaml.Unmarshal(source, &workflow); err != nil {
		return fmt.Errorf("parse workflow YAML: %w", err)
	}

	unitReachable, integrationReachable := false, false
	job, ok := workflow.Jobs[operatorTestsJobID]
	if ok && job.If == nil && job.ContinueOnError == nil {
		for _, step := range job.Steps {
			if step.If != nil || step.ContinueOnError != nil {
				continue
			}
			switch normalizeWorkflowCommand(step.Run) {
			case operatorTestsCommand:
				unitReachable = true
			case operatorIntegrationCommand:
				integrationReachable = true
			}
		}
	}

	if !unitReachable {
		return fmt.Errorf(
			"operator unit tests must remain reachable from the unconditional %q job through the pinned command %q",
			operatorTestsJobID,
			operatorTestsCommand,
		)
	}
	if !integrationReachable {
		return fmt.Errorf(
			"all operator integration tests must remain reachable from the unconditional %q job through the pinned command %q",
			operatorTestsJobID,
			operatorIntegrationCommand,
		)
	}

	return nil
}

func checkOperatorIntegrationRecipe(source []byte) error {
	if !matchesOperatorRecipe(source, "operator-test-integration", operatorIntegrationRecipe) {
		return errors.New("operator-test-integration must run the complete unfiltered race suite with pinned Kubernetes 1.32.x envtest assets")
	}

	return nil
}

func checkOperatorUnitRecipe(source []byte) error {
	if !matchesOperatorRecipe(source, "operator-test", operatorUnitRecipe) {
		return errors.New("operator-test must run the complete untagged operator package suite")
	}

	return nil
}

func matchesOperatorRecipe(source []byte, recipe, expected string) bool {
	var body []string
	active := false
	definitions := 0
	for line := range strings.Lines(string(source)) {
		line = strings.TrimSuffix(line, "\n")
		if line == recipe+":" {
			definitions++
			active = true

			continue
		}
		if active && line != "" && !strings.HasPrefix(line, " ") && !strings.HasPrefix(line, "\t") {
			active = false
		}
		if active {
			body = append(body, line)
		}
	}

	return definitions == 1 &&
		strings.Join(nonemptyRecipeLines(strings.Join(body, "\n")), "\n") == strings.Join(nonemptyRecipeLines(expected), "\n")
}

func nonemptyRecipeLines(source string) []string {
	var lines []string
	for line := range strings.Lines(source) {
		line = strings.TrimSpace(line)
		if line != "" {
			lines = append(lines, line)
		}
	}

	return lines
}

func normalizeWorkflowCommand(command string) string {
	return strings.Join(strings.Fields(command), " ")
}
