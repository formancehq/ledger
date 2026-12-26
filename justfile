set dotenv-load

pre-commit: check-markdown-links doc-issue-keys-check test-go-test-results test-e2e-cluster-runner fuzz-inventory-check generate generate-proto test-rpcauth-generator test-reader-generator test-buf-plugin lint-proto operator-generate test-dashboards tidy lint
pc: pre-commit

# Check local Markdown links and heading anchors without network access.
check-markdown-links:
    #!/usr/bin/env bash
    set -euo pipefail
    glob_character='^([^][?*]*)([][?*])(.*)$'
    git ls-files -z --cached --others --exclude-standard --deduplicate -- \
        ':(glob,icase)docs/**/*.md' ':(glob,icase)**/README.md' \
        ':(glob,icase)**/AGENTS.md' ':(glob,icase)**/CLAUDE.md' |
        while IFS= read -r -d '' path; do
            # Git still lists tracked Markdown files deleted in the worktree.
            [[ -f "$path" ]] || continue
            # Lychee interprets input paths as globs. Escape metacharacters
            # so each argument selects the exact file listed by Git.
            literal=''
            while [[ "$path" =~ $glob_character ]]; do
                literal+="${BASH_REMATCH[1]}[${BASH_REMATCH[2]}]"
                path=${BASH_REMATCH[3]}
            done
            printf './%s%s\0' "$literal" "$path"
        done |
        xargs -0 lychee --offline --include-fragments=anchor-only --root-dir "$PWD" --no-ignore --no-progress --

doc-issue-keys-check:
    bash scripts/check-repo-invariants --doc-issue-keys

# Refresh the current worktree's initialized CodeGraph index.
codegraph-refresh:
    #!/usr/bin/env bash
    set -euo pipefail
    # CodeGraph can otherwise resolve an uninitialized worktree to an indexed parent.
    if ! codegraph status . --json | jq -e --arg root "$(pwd -P)" '.initialized and .projectPath == $root' >/dev/null; then
        echo 'No CodeGraph index for this worktree. Run: codegraph init . </dev/null' >&2
        exit 1
    fi
    codegraph sync .

# Compare the service contract with the current PR or merge-queue target.
check-protocol-version:
    go -C scripts run ./checkprotocolversion --base "$PROTOCOL_BASE_SHA" --base-ref "${PROTOCOL_BASE_REF:-}"

# Run the advisory OCR review from the checked-out, trusted base.
review-proto base head:
    bash scripts/review-proto {{quote(base)}} {{quote(head)}}

# Regenerate the Grafana dashboards (otel + prom variants) from Jsonnet
# sources under misc/devenv/monitoring-dashboards/jsonnet/. The output
# is written under misc/devenv/monitoring-dashboards/config/dashboards/
# and is consumed by Pulumi at deploy time.
generate-dashboards:
    #!/usr/bin/env bash
    set -euo pipefail
    cd misc/devenv/monitoring-dashboards
    (
        cd jsonnet
        installed=vendor/.ledger-inputs
        if ! cmp -s jsonnetfile.json "$installed/jsonnetfile.json" ||
            ! cmp -s jsonnetfile.lock.json "$installed/jsonnetfile.lock.json"; then
            hash_inputs() {
                if command -v sha256sum >/dev/null 2>&1; then
                    cat jsonnetfile.json jsonnetfile.lock.json | sha256sum | awk '{print $1}'
                else
                    cat jsonnetfile.json jsonnetfile.lock.json | shasum -a 256 | awk '{print $1}'
                fi
            }
            cache_hit=false
            cache_entry=""
            deps_key_before=$(hash_inputs)
            if [[ -n "${LEDGER_AI_CACHE_ROOT:-}" && -d "${LEDGER_AI_CACHE_ROOT}" && ! -L "${LEDGER_AI_CACHE_ROOT}" ]]; then
                cache_dir="${LEDGER_AI_CACHE_ROOT}/jsonnet-vendor"
                cache_entry="${cache_dir}/${deps_key_before}"
                if [[ ! -L "$cache_dir" && -f "$cache_entry/.ledger-ready" && ! -L "$cache_entry" ]]; then
                    echo "==> restoring grafonnet vendor from shared cache"
                    rm -rf vendor
                    cp -a "$cache_entry/vendor" vendor
                    cache_hit=true
                fi
            fi
            if [[ "$cache_hit" != true ]]; then
                echo "==> jb install (fetching grafonnet)"
                rm -rf vendor
                jb install
                mkdir -p "$installed"
                cp jsonnetfile.json jsonnetfile.lock.json "$installed/"
                deps_key_after=$(hash_inputs)
                # Only publish to the shared cache when jb install did not rewrite
                # jsonnetfile.lock.json; otherwise another checkout with the same
                # stale lockfile would restore vendor without surfacing lockfile drift.
                if [[ -n "$cache_entry" && "$deps_key_after" == "$deps_key_before" && ! -L "${LEDGER_AI_CACHE_ROOT}/jsonnet-vendor" ]]; then
                    mkdir -p "${LEDGER_AI_CACHE_ROOT}/jsonnet-vendor"
                    tmp_cache="${cache_entry}.tmp.$$.${RANDOM}"
                    mkdir -p "$tmp_cache"
                    cp -a vendor "$tmp_cache/vendor"
                    touch "$tmp_cache/.ledger-ready"
                    if mkdir "${cache_entry}.lock" 2>/dev/null; then
                        if [[ ! -f "$cache_entry/.ledger-ready" ]]; then
                            rm -rf "$cache_entry"
                            mv "$tmp_cache" "$cache_entry"
                        else
                            rm -rf "$tmp_cache"
                        fi
                        rmdir "${cache_entry}.lock" 2>/dev/null || true
                    else
                        rm -rf "$tmp_cache"
                    fi
                fi
            fi
        fi
    )
    echo "==> jsonnet -m config/dashboards jsonnet/main.jsonnet"
    rm -f config/dashboards/ledger-metrics*.json
    jsonnet -m config/dashboards -J jsonnet/vendor jsonnet/main.jsonnet

# Regenerate and validate the committed Grafana dashboard variants.
test-dashboards: generate-dashboards
    cd misc/devenv/monitoring-dashboards && go test ./...

lint-root:
    #!/usr/bin/env bash
    set -euo pipefail
    if [[ "${LEDGER_SKIP_TESTIFY_CALLBACKS:-0}" != "1" ]]; then
        bash scripts/check-repo-invariants --testify-callbacks
    fi
    # golangci-lint otherwise takes a lock in $TMPDIR and fails after 5s when
    # another run holds it. Validation shares one TMPDIR across concurrent
    # worktrees, and the shared lint cache is safe for parallel runners.
    echo "==> golangci-lint (.)"
    golangci-lint run --allow-parallel-runners --fix --build-tags it,local,antithesis,enable_antithesis_sdk,formal,{{all_tags}} --timeout 20m

lint-scripts:
    #!/usr/bin/env bash
    set -euo pipefail
    echo "==> golangci-lint (scripts)"
    (cd scripts && golangci-lint run --allow-parallel-runners --fix --timeout 5m)

lint-operator:
    #!/usr/bin/env bash
    set -euo pipefail
    echo "==> golangci-lint (operator)"
    (cd misc/operator && golangci-lint run --allow-parallel-runners --fix --timeout 5m)

lint-workload:
    #!/usr/bin/env bash
    set -euo pipefail
    echo "==> golangci-lint (model workload)"
    (cd tests/antithesis/workload && golangci-lint run --allow-parallel-runners --fix --build-tags enable_antithesis_sdk --timeout 5m)

lint:
    #!/usr/bin/env bash
    set -euo pipefail
    if [[ "${LEDGER_SKIP_TESTIFY_CALLBACKS:-0}" != "1" ]]; then
        bash scripts/check-repo-invariants --testify-callbacks
    fi
    # Each linter uses the runner's CPUs. Run modules in sequence so they do
    # not compete for CPU and memory on the 4-vCPU Dirty runner.
    status=0
    for recipe in lint-root lint-scripts lint-operator lint-workload; do
        LEDGER_SKIP_TESTIFY_CALLBACKS=1 just --no-dotenv --justfile "{{justfile()}}" --working-directory "$PWD" "$recipe" || status=1
    done
    exit "$status"

# Go modules kept tidy by `just tidy` (and checked by the Dirty CI job).
tidy_modules := ". scripts misc/operator tests/antithesis/workload tests/perf"

tidy-root:
    @echo "==> go mod tidy (.)"
    go -C . mod tidy

tidy-scripts:
    @echo "==> go mod tidy (scripts)"
    go -C scripts mod tidy

tidy-operator:
    @echo "==> go mod tidy (misc/operator)"
    go -C misc/operator mod tidy

tidy-workload:
    @echo "==> go mod tidy (tests/antithesis/workload)"
    go -C tests/antithesis/workload mod tidy

tidy-perf:
    @echo "==> go mod tidy (tests/perf)"
    go -C tests/perf mod tidy

tidy: tidy-root tidy-scripts tidy-operator tidy-workload tidy-perf

# Download every Go module CI needs, plus the pinned controller-gen, into
# GOMODCACHE without modifying any file. CI runs this in Setup Env so every job
# commits the full module set to the shared Namespace cache volume: the last
# job to commit on a node decides what the next job forks, so modules only one
# job needs would otherwise be lost.
go-mod-download:
    #!/usr/bin/env bash
    set -euo pipefail
    work=$(mktemp -d)
    trap 'rm -rf "$work"' EXIT
    i=0
    for dir in {{tidy_modules}} misc/devenv/monitoring-dashboards tools/*/; do
        dir=${dir%/}
        echo "==> go mod download ($dir)"
        # Without arguments, `go mod download` may rewrite inconsistent
        # requirements in go.mod and add checksums to go.sum. Point it at
        # copies so the checkout stays exactly as committed.
        i=$((i + 1))
        cp "$dir/go.mod" "$work/$i.mod"
        if [ -f "$dir/go.sum" ]; then
            cp "$dir/go.sum" "$work/$i.sum"
        fi
        go -C "$dir" mod download -modfile="$work/$i.mod"
    done
    # `go mod tidy` also loads the tests of dependencies, whose modules
    # `go mod download` skips. `go mod tidy -diff` resolves the same set without
    # writing go.mod/go.sum. It exits 1 and prints the diff on stdout when a
    # module is untidy, which the Dirty job reports, so only that case is not
    # fatal here.
    for dir in {{tidy_modules}}; do
        echo "==> go mod tidy -diff ($dir)"
        status=0
        go -C "$dir" mod tidy -diff >"$work/tidy.diff" || status=$?
        if [ "$status" -eq 1 ] && [ -s "$work/tidy.diff" ]; then
            echo "$dir is not tidy; run 'just tidy'"
        elif [ "$status" -ne 0 ]; then
            exit "$status"
        fi
    done
    echo "==> controller-gen (download and build)"
    {{controller-gen}} --version

# Trim the shared Namespace CI cache volume; run nightly by the Cache Expiry
# workflow. Outside GitHub Actions it only runs as a preview:
# DRY_RUN=1 just ci-expire-caches
ci-expire-caches:
    bash scripts/ci-expire-caches

# All optional feature build tags
all_tags := "kafka,nats,clickhouse,databricks,s3,azure,pyroscope"

# Docker image repository (registry + name). Override via env var to push
# to a different GHCR location. Default targets the canonical
# `formancehq/ledger` published image.
image_repository := env_var_or_default("IMAGE_REPOSITORY", "ghcr.io/formancehq/ledger")

test-perf:
    go -C tests/perf test -race ./...

# Build the server application (light: no optional deps)
build:
    go build -o ./build/ledger-server .

# Build the server with all optional features (Kafka, NATS, ClickHouse, S3, Pyroscope)
build-full:
    go build -tags "{{all_tags}}" -o ./build/ledger-server-full .

# Build the client application
build-client:
    go build -o ./build/ledgerctl ./cmd/ledgerctl
    go build -o ./build/ledger-pebble ./cmd/ledger-pebble

# Run the application locally (single node)
run:
    go run . run --node-id 1 --cluster-id local-dev --bootstrap --bind-addr 127.0.0.1:7777 --grpc-port 8888 --wal-dir ./wal/node-1 --data-dir ./data/node-1

# Run the client application
run-client *ARGS:
    go run ./cmd/ledgerctl {{ARGS}}

# Install ledgerctl into $(go env GOPATH)/bin
install: install-client

install-client:
    go build -o $(go env GOPATH)/bin/ledgerctl ./cmd/ledgerctl
    #todo: make optional or configurable or whatever
    ledgerctl completion zsh > ~/.oh-my-zsh/custom/completions/_ledgerctl

# Run unit tests for the root module (light build)
test:
    go test -race ./... -timeout 20m

# Compile the packages that hold guarded code with the Antithesis SDK armed and
# run the assertion-emission contract tests. The trees below are the target's
# reach, and check-repo-invariants fails any `if assert.Enabled` outside them,
# so adding a guard elsewhere means widening this list.
#
# The SDK is pinned to the fork's default-no-op build, which compiles to no-ops
# unless enable_antithesis_sdk is set, so the default suite above cannot
# observe a single assertion emit.
#
# It carries a coverage profile because the guarded assertion branches are
# reachable only in this shape: without it those lines are missing from every
# uploaded profile and the patch-coverage gate fails on code this suite does
# execute. coverage-merge folds antithesis.out in with the rest.
#
# It runs every test in the packages that hold guarded code, not just
# TestAntithesis*: the emission tests do their work in a re-exec'd subprocess,
# whose coverage never reaches this profile, so the guarded lines are only
# counted when ordinary tests execute them in-process against an armed build.
test-antithesis-assertions:
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p {{coverage_dir}}
    scripts/go-test-coverage {{coverage_dir}}/antithesis.out \
        -race -tags enable_antithesis_sdk -coverpkg={{coverage_pkgs}} -timeout 20m \
        ./internal/infra/state/... ./internal/infra/node/... \
        ./internal/domain/processing/... ./internal/query/... \
        ./internal/application/ctrl/...

# Run unit tests with all optional features
test-full:
    go test -race -tags "{{all_tags}}" ./... -timeout 20m

# Run all tests across all modules (unit + integration + e2e)
test-all: test test-e2e test-scenarios

# Run end-to-end tests (light build)
test-e2e:
    go test -race -tags e2e -p 1 ./tests/e2e/business/... ./tests/e2e/cluster/... -timeout 20m

# Run the local light Cluster suite in separate Ginkgo processes
test-e2e-cluster-local processes="2" seed="":
    python3 "{{justfile_directory()}}/scripts/test-e2e-cluster-local.py" --processes {{quote(processes)}} --seed {{quote(seed)}}

# Run the complete local light E2E gate used by agents
test-e2e-local processes="2" seed="":
    python3 "{{justfile_directory()}}/scripts/test-e2e-cluster-local.py" --business --processes {{quote(processes)}} --seed {{quote(seed)}}

# Check local Cluster orchestration without starting Ledger
test-e2e-cluster-runner:
    python3 -B -m unittest discover -s scripts -p test_e2e_cluster_local.py

# Run end-to-end tests with all optional features
test-e2e-full:
    go test -race -tags "e2e,{{all_tags}}" -p 1 ./tests/e2e/business/... ./tests/e2e/cluster/... -timeout 20m

# Run financial scenario tests
test-scenarios:
    go test -race -tags scenario ./tests/scenarios/... -timeout 300s

# Check TLA+ models and Gobra idempotency proofs, including negative controls.
# Always executes inside the pinned Nix `.#formal` shell with `-race -count=1` so Go test
# caching cannot serve stale results for source files read by external verifiers and the Go
# parallel runner is checked by the race detector.
# Pass optional `go test` arguments (for example: `just test-formal -run TestTLA/Idempotency`).
[positional-arguments]
test-formal *ARGS:
    #!/usr/bin/env bash
    set -euo pipefail
    if [[ "${LEDGER_FORMAL_SHELL:-}" == "1" ]]; then
        go test -race -tags formal -count=1 -timeout 10m -v ./tests/formal/... "$@"
    else
        nix develop .#formal --command go test -race -tags formal -count=1 -timeout 10m -v ./tests/formal/... "$@"
    fi

# Run the in-memory model checker (singleton_driver_model) against a local
# single node for DURATION seconds. Validates FSM determinism / cache-Pebble
# consistency on every committed bulk. Exits non-zero on any finding.
test-model duration="60":
    tests/antithesis/run_model_test.sh {{duration}}

# Run the model checker against a 3-node cluster with rolling restarts —
# exercises leadership change, snapshot install and follower restore. This is
# the CI gate (the Tests-Model job runs it for 3 minutes); timing-sensitive.
test-model-cluster duration="180":
    tests/antithesis/run_model_test.sh --cluster {{duration}}

# Build both pinned revisions and exercise the maintenance-gated binary upgrade.
[positional-arguments]
test-rolling-upgrade source_ref target_ref:
    tests/upgrade/run.sh "$1" "$2"

# Validate an adjacent v3.0 RC -> exact release/v3.0 HEAD using the operator.
test-release-operator-upgrade:
    tests/upgrade/run_operator.sh "$RELEASE_BRANCH"

# Run all fuzz tests (seed corpus replay, no active fuzzing — fast CI check)
fuzz-check:
    #!/usr/bin/env bash
    set -euo pipefail
    echo "==> Replaying fuzz seed corpora..."
    go test ./internal/proto/commonpb/ -run 'Fuzz' -timeout 60s
    go test ./internal/proto/servicepb/ -run 'Fuzz' -timeout 60s
    go test ./internal/proto/rafttransportpb/ -run 'Fuzz' -timeout 60s
    go test ./internal/proto/raftcmdpb/ -run 'Fuzz' -timeout 60s
    go test ./internal/proto/signaturepb/ -run 'Fuzz' -timeout 60s
    go test ./internal/proto/snapshotpb/ -run 'Fuzz' -timeout 60s
    go test ./internal/pkg/filterexpr/ -run 'Fuzz' -timeout 60s
    go test ./internal/pkg/semver/ -run 'Fuzz' -timeout 60s
    echo "All fuzz seed corpora passed."

# Verify the active fuzz runner inventory matches Go fuzz declarations.
fuzz-inventory-check:
    bash scripts/check-repo-invariants --fuzz-inventory

# Run active fuzzing on all targets (default: 30s each)
fuzz duration="30s": fuzz-inventory-check
    #!/usr/bin/env bash
    set -euo pipefail
    while read -r pkg name || [[ -n "${pkg:-}${name:-}" ]]; do
        echo "==> Fuzzing $name ({{duration}})..."
        if ! go test "$pkg" -run '^$' -fuzz="^${name}$" -fuzztime="{{duration}}" -timeout 600s; then
            echo "FAIL: $name"
            exit 1
        fi
    done < scripts/fuzz-targets.txt
    echo "All fuzz targets passed."

# Run active fuzzing on a single target
fuzz-one target duration="30s":
    go test ./... -run '^$' -fuzz="^{{target}}$" -fuzztime="{{duration}}" -timeout 600s

# Coverage output directory
coverage_dir := "build/coverage"

# Packages to instrument for coverage (exclude generated proto, test infra, misc)
coverage_pkgs := "github.com/formancehq/ledger/v3/internal/..."

# Run unit tests with coverage
test-coverage:
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p {{coverage_dir}}
    echo "==> Unit tests with coverage..."
    scripts/go-test-coverage {{coverage_dir}}/unit.out -race -coverpkg={{coverage_pkgs}} -timeout 20m ./...

# Execute internal assertions behind optional feature tags (requires Docker).
test-internal-coverage:
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p {{coverage_dir}}
    echo "==> Internal tests with optional features and coverage..."
    scripts/go-test-coverage {{coverage_dir}}/internal.out -race -tags "{{all_tags}}" -coverpkg={{coverage_pkgs}} -timeout 20m ./internal/...

# Run the optional-feature offline bootstrap assertions in a separate CI job.
test-store-coverage:
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p {{coverage_dir}}
    echo "==> Store command tests with optional features and coverage..."
    scripts/go-test-coverage {{coverage_dir}}/store.out -race -tags "{{all_tags}}" -coverpkg={{coverage_pkgs}} -timeout 20m ./cmd/ledgerctl/store

# Run PostgreSQL mirror integration regressions (requires Docker or LEDGER_TEST_POSTGRES_DSN).
test-postgres-mirror-coverage:
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p {{coverage_dir}}
    scripts/go-test-coverage {{coverage_dir}}/postgres-mirror.out \
        -race -tags integration -coverpkg={{coverage_pkgs}} \
        -run Postgres -count=1 -timeout 5m \
        ./internal/adapter/v2 ./internal/application/mirror

# Run E2E tests with coverage. The CI gates invoke this recipe once for each
# isolated Business/Cluster job. Every invocation uses the full tag set: the
# feature-gated suites (s3, azure, clickhouse, nats, ...) are only compiled
# when their tag is present, and running them here is what stops them rotting
# unnoticed. Suites needing external credentials, such as databricks, skip
# themselves when the environment is not configured. With no arguments the
# recipe retains the combined, serial local coverage run.
test-e2e-coverage packages="./tests/e2e/business/... ./tests/e2e/cluster/..." profile="e2e.out":
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p {{coverage_dir}}
    echo "==> E2E tests with coverage..."
    scripts/go-test-coverage {{coverage_dir}}/{{profile}} -race -tags "e2e,{{all_tags}}" -p 1 -coverpkg={{coverage_pkgs}} -timeout 30m {{packages}}

# Same tags, race instrumentation, metadata and outcome recorder as serial CI.
# Ordinary Go tests run once; only Ginkgo containers use parallel workers.
test-e2e-cluster-coverage processes="4":
    GO_TEST_GINKGO=TestCluster GO_TEST_GINKGO_PROCESSES={{quote(processes)}} just test-e2e-coverage ./tests/e2e/cluster e2e-cluster.out

# Run scenario tests with coverage
test-scenarios-coverage:
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p {{coverage_dir}}
    echo "==> Scenario tests with coverage..."
    scripts/go-test-coverage {{coverage_dir}}/scenario.out -race -tags scenario -coverpkg={{coverage_pkgs}} -timeout 300s ./tests/scenarios/...

# Run fuzz seed replay with coverage
fuzz-check-coverage:
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p {{coverage_dir}}
    fuzz_pkgs=(
        ./internal/proto/commonpb/
        ./internal/proto/servicepb/
        ./internal/proto/rafttransportpb/
        ./internal/proto/raftcmdpb/
        ./internal/proto/signaturepb/
        ./internal/proto/snapshotpb/
        ./internal/pkg/filterexpr/
        ./internal/pkg/semver/
    )
    echo "==> Fuzz seed replay with coverage..."
    scripts/go-test-coverage {{coverage_dir}}/fuzz.out -coverpkg={{coverage_pkgs}} -run 'Fuzz' -timeout 60s "${fuzz_pkgs[@]}"

# Merge all coverage profiles into a single report
coverage-merge:
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p {{coverage_dir}}
    profiles=()
    for f in {{coverage_dir}}/unit.out {{coverage_dir}}/internal.out {{coverage_dir}}/store.out {{coverage_dir}}/postgres-mirror.out {{coverage_dir}}/antithesis.out {{coverage_dir}}/e2e.out {{coverage_dir}}/scenario.out {{coverage_dir}}/fuzz.out; do
        [ -f "$f" ] && profiles+=("$f")
    done
    if [ ${#profiles[@]} -eq 0 ]; then
        echo "No coverage profiles found in {{coverage_dir}}/"
        exit 1
    fi
    echo "==> Merging ${#profiles[@]} coverage profiles..."
    # Take the mode line from the first profile, then all data lines from all profiles
    head -1 "${profiles[0]}" > {{coverage_dir}}/merged.out
    for f in "${profiles[@]}"; do
        tail -n +2 "$f" >> {{coverage_dir}}/merged.out
    done
    echo "==> Merged profile: {{coverage_dir}}/merged.out"
    go tool cover -func={{coverage_dir}}/merged.out | tail -1
    echo ""
    echo "To view HTML report: go tool cover -html={{coverage_dir}}/merged.out -o {{coverage_dir}}/coverage.html"

# Generate HTML coverage report from merged profile
coverage-html: coverage-merge
    go tool cover -html={{coverage_dir}}/merged.out -o {{coverage_dir}}/coverage.html
    echo "HTML report: {{coverage_dir}}/coverage.html"

# Run all tests with coverage and merge
coverage-all: test-coverage test-internal-coverage test-store-coverage test-postgres-mirror-coverage test-antithesis-assertions test-e2e-coverage test-scenarios-coverage fuzz-check-coverage coverage-merge

# Run Schemathesis API conformity and fuzzing tests
test-schemathesis:
    bash tests/schemathesis/run.sh

# Release (official, triggered by tag)
release:
    goreleaser release --clean

# Release CI (nightly, triggered by main push)
release-ci:
    goreleaser release --nightly --clean

release-validate-sboms:
    #!/usr/bin/env bash
    set -euo pipefail
    failed=0
    for sbom in build/release/*.spdx.json; do
        [ -f "$sbom" ] || continue
        if ! jq -e '.packages | length > 0' "$sbom" > /dev/null 2>&1; then
            echo "error: SBOM has no packages: $sbom" >&2
            failed=1
        fi
        if ! jq -e '.spdxVersion' "$sbom" > /dev/null 2>&1; then
            echo "error: invalid SPDX document: $sbom" >&2
            failed=1
        fi
    done
    for cdx in build/release/*.cdx.json; do
        [ -f "$cdx" ] || continue
        if ! jq -e '.components | length > 0' "$cdx" > /dev/null 2>&1; then
            echo "error: CycloneDX SBOM has no components: $cdx" >&2
            failed=1
        fi
        if ! jq -e '.bomFormat' "$cdx" > /dev/null 2>&1; then
            echo "error: invalid CycloneDX document: $cdx" >&2
            failed=1
        fi
    done
    exit $failed

release-extract-digests:
    #!/usr/bin/env bash
    set -euo pipefail
    jq -re '
        [.[] | select(.type=="Docker Manifest") | select(.name == "ghcr.io/formancehq/ledger")]
        | if length != 1 then error("expected exactly one ledger manifest, got \(length)") else .[0].extra.Digest end
    ' build/release/artifacts.json
    jq -r '
        [.[] | select(.type=="Docker Manifest") | select(.name == "ghcr.io/formancehq/ledger-operator")]
        | if length == 1 then .[0].extra.Digest elif length == 0 then "" else error("expected 0 or 1 operator manifest, got \(length)") end
    ' build/release/artifacts.json

release-sign-images ledger_digest operator_digest='':
    #!/usr/bin/env bash
    set -euo pipefail
    cosign version
    cosign sign --yes "ghcr.io/formancehq/ledger@{{ ledger_digest }}"
    if [ -n "{{ operator_digest }}" ]; then
        cosign sign --yes "ghcr.io/formancehq/ledger-operator@{{ operator_digest }}"
    fi

release-sign-sboms:
    #!/usr/bin/env bash
    set -euo pipefail
    for sbom in build/release/*.spdx.json build/release/*.cdx.json; do
        [ -f "$sbom" ] || continue
        cosign sign-blob --yes --bundle "${sbom}.bundle" "$sbom"
    done

release-upload-bundles tag:
    #!/usr/bin/env bash
    set -euo pipefail
    for bundle in build/release/*.bundle; do
        [ -f "$bundle" ] || continue
        gh release upload "{{ tag }}" "$bundle" --clobber
    done

# Clean build artifacts
clean:
    rm -rf ledgerctl ledger
    rm $(find ./ -name '*.test') || true

clean-benchmarks-data:
    rm -rf build

generate:
    #!/usr/bin/env bash
    set -euo pipefail
    echo "==> go generate (., parallel)"
    LEDGER_REPO_ROOT="$PWD" go -C "{{justfile_directory()}}/scripts" run ./genmocks

# Generate gRPC code from protobuf files
generate-proto:
    #!/usr/bin/env bash
    set -euo pipefail
    echo "Generating gRPC code from proto files..."
    rm -f internal/proto/rafttransportpb/*.pb.go internal/proto/commonpb/*.pb.go internal/proto/servicepb/*.pb.go internal/proto/raftcmdpb/*.pb.go internal/proto/snapshotpb/*.pb.go internal/proto/clusterpb/*.pb.go internal/proto/clusterbootstrappb/*.pb.go internal/proto/auditpb/*.pb.go internal/proto/signaturepb/*.pb.go internal/proto/eventspb/*.pb.go internal/proto/restorepb/*.pb.go || true
    mkdir -p build internal/proto/clusterpb internal/proto/clusterbootstrappb internal/proto/rafttransportpb internal/proto/auditpb internal/proto/signaturepb internal/proto/eventspb internal/proto/restorepb
    pids=()
    for plugin in protoc-gen-dethash protoc-gen-reader protoc-gen-skippable protoc-gen-queryfilter-validity protoc-gen-ledger-log-category protoc-gen-ledger-json protoc-gen-rpcauth; do
        (cd "tools/$plugin" && go build -o "../../build/$plugin" .) &
        pids+=($!)
    done
    build_status=0
    for pid in "${pids[@]}"; do
        wait "$pid" || build_status=1
    done
    if (( build_status != 0 )); then
        exit "$build_status"
    fi
    protoc --go_out=. --go_opt=module=github.com/formancehq/ledger/v3 \
        --go-grpc_out=. \
        --go-grpc_opt=module=github.com/formancehq/ledger/v3 \
        --go-vtproto_out=. \
        --go-vtproto_opt=module=github.com/formancehq/ledger/v3 \
        --go-vtproto_opt=features=marshal+unmarshal+size+clone+equal+pool \
        --go-vtproto_opt=pool=github.com/formancehq/ledger/v3/internal/proto/raftcmdpb.Proposal \
        --go-vtproto_opt=pool=github.com/formancehq/ledger/v3/internal/proto/raftcmdpb.ExecutionBatch \
        --go-vtproto_opt=pool=github.com/formancehq/ledger/v3/internal/proto/raftcmdpb.ExecutionPlan \
        --go-vtproto_opt=pool=github.com/formancehq/ledger/v3/internal/proto/raftcmdpb.AttributeValue \
        --go-vtproto_opt=pool=github.com/formancehq/ledger/v3/internal/proto/raftcmdpb.AttributePlan \
        --go-vtproto_opt=pool=github.com/formancehq/ledger/v3/internal/proto/raftcmdpb.Order \
        --go-vtproto_opt=pool=github.com/formancehq/ledger/v3/internal/proto/raftcmdpb.TechnicalUpdate \
        --go-vtproto_opt=pool=github.com/formancehq/ledger/v3/internal/proto/raftcmdpb.EventsSinkUpdate \
        --go-vtproto_opt=pool=github.com/formancehq/ledger/v3/internal/proto/raftcmdpb.MirrorSyncUpdate \
        --go-vtproto_opt=pool=github.com/formancehq/ledger/v3/internal/proto/auditpb.AuditEntry \
        --plugin=protoc-gen-dethash=build/protoc-gen-dethash \
        --dethash_out=. \
        --dethash_opt=module=github.com/formancehq/ledger/v3 \
        --plugin=protoc-gen-reader=build/protoc-gen-reader \
        --reader_out=. \
        --reader_opt=module=github.com/formancehq/ledger/v3 \
        --plugin=protoc-gen-skippable=build/protoc-gen-skippable \
        --skippable_out=. \
        --skippable_opt=module=github.com/formancehq/ledger/v3 \
        --plugin=protoc-gen-queryfilter-validity=build/protoc-gen-queryfilter-validity \
        --queryfilter-validity_out=. \
        --queryfilter-validity_opt=module=github.com/formancehq/ledger/v3 \
        --plugin=protoc-gen-ledger-log-category=build/protoc-gen-ledger-log-category \
        --ledger-log-category_out=. \
        --ledger-log-category_opt=module=github.com/formancehq/ledger/v3 \
        --plugin=protoc-gen-ledger-json=build/protoc-gen-ledger-json \
        --ledger-json_out=. \
        --ledger-json_opt=module=github.com/formancehq/ledger/v3 \
        --plugin=protoc-gen-rpcauth=build/protoc-gen-rpcauth \
        --rpcauth_out=. \
        --rpcauth_opt=module=github.com/formancehq/ledger/v3 \
        -I misc/proto \
        misc/proto/raft_transport.proto \
        misc/proto/common.proto \
        misc/proto/account_incarnation.proto \
        misc/proto/cluster.proto \
        misc/proto/cluster_bootstrap.proto \
        misc/proto/bucket.proto \
        misc/proto/raft_cmd.proto \
        misc/proto/snapshot.proto \
        misc/proto/audit.proto \
        misc/proto/signature.proto \
        misc/proto/events.proto \
        misc/proto/restore.proto
    raft_module_dir=$(go mod download -json go.etcd.io/raft/v3 | jq -er .Dir)
    cmp misc/proto/raftpb/raft.proto "$raft_module_dir/raftpb/raft.proto"
    protoc --go_out=. --go_opt=module=github.com/formancehq/ledger/v3 \
        -I misc/proto misc/proto/wal_membership.proto
    go run ./scripts/fix-vtproto-capability-length.go

test-rpcauth-generator:
    go -C tools/protoc-gen-rpcauth test ./...

test-reader-generator:
    go -C tools/protoc-gen-reader test -race ./...

# Initial-layout conventions for new protobuf types via the buf check plugin
# in tools/buf-plugin-ledger; existing types retain their published numbers.
lint-proto:
    go -C scripts run ./lintproto

test-buf-plugin:
    go -C tools/buf-plugin-ledger test -race ./...

# --- Operator (Kubernetes) ---

# controller-gen binary for CRD/RBAC generation
controller-gen := "go run sigs.k8s.io/controller-tools/cmd/controller-gen@v0.21.0"

# Generate operator CRDs, RBAC, and sync Helm chart
operator-generate:
    #!/usr/bin/env bash
    set -euo pipefail
    echo "==> controller-gen (operator)"
    cd misc/operator
    {{controller-gen}} object:headerFile="" paths=./api/... \
        crd output:crd:dir=config/crd/bases \
        rbac:roleName=ledger-operator output:rbac:dir=config/rbac paths=./...
    go run ./scripts/generate-json-schemas
    ./scripts/sync-chart-rbac.sh
    cp config/crd/bases/*.yaml helm/crds/templates/

# Build the operator binary
operator-build:
    cd misc/operator && go build -o build/operator ./cmd/operator

# Build the kubectl-ledger plugin
operator-build-plugin:
    cd misc/operator && go build -o build/kubectl-ledger ./cmd/kubectl-ledger

# Install the kubectl-ledger plugin into $GOPATH/bin
operator-install-plugin:
    cd misc/operator && go build -o $(go env GOPATH)/bin/kubectl-ledger ./cmd/kubectl-ledger

# Run operator unit tests
operator-test:
    env -u GOROOT python3 scripts/go-test-results.py capture operator-unit go -C misc/operator test ./...

# Run operator admission, trace-sampling, and backup recovery regressions in the operator-tests Nix shell.
operator-test-admission:
    #!/usr/bin/env bash
    set -euo pipefail
    unset GOROOT
    KUBEBUILDER_ASSETS=$(setup-envtest use 1.32.x -p path)
    export KUBEBUILDER_ASSETS
    python3 scripts/go-test-results.py capture operator-admission go -C misc/operator test -race -tags integration ./internal/controller -run '^(TestLedgerAdmission|TestClusterPolicyRevisionAdmission|TestTraceSampling|TestExtraEnv|TestBackupRunAdmission|TestBackupRunParentSelectorIntegration$|TestBackupRunCommittedCreateLostResponseIntegration$|TestBackupRunManualAssociationIntegration$)' -count=1 -timeout 3m

# Run all operator API-server integration regressions in the operator-tests Nix shell.
operator-test-integration:
    #!/usr/bin/env bash
    set -euo pipefail
    unset GOROOT
    KUBEBUILDER_ASSETS=$(setup-envtest use 1.32.x -p path)
    export KUBEBUILDER_ASSETS
    python3 scripts/go-test-results.py capture operator-integration go -C misc/operator test -race -tags integration ./... -count=1 -parallel 4 -timeout 20m

# Run operator pre-commit checks (generate + tidy + build)
operator-pre-commit: operator-generate
    #!/usr/bin/env bash
    set -euo pipefail
    cd misc/operator
    echo "==> operator: go mod tidy"
    go mod tidy
    echo "==> operator: go build"
    go build ./...

# Package and publish operator Helm charts to GHCR. Args are positional: version then suffix.
operator-helm-publish version='' suffix='':
    cd misc/operator && just helm-publish '{{ version }}' '{{ suffix }}'

# Build and push multi-arch Docker image
docker-build *ARGS:
    docker buildx build -t '{{ image_repository }}' --platform linux/amd64,linux/arm64 --push --build-arg BUILD_TAGS=kafka,nats,clickhouse,s3,azure,pyroscope {{ARGS}} .

# Build and push the PR docker image with GoReleaser under an explicit
# `<repository>:pr-<num>-<sha7>[-run-<id>-<attempt>]` tag. With DEV_VERSION set
# (RFC-0013 development version of the same commit, without the leading v), the
# image is also tagged `v<DEV_VERSION>` and binaries report that version. It never
# touches `:latest`, `:nightly`, a release tag, a GitHub release or the Helm
# charts. Needs GORELEASER_KEY and a Docker login to the registry. Used by the
# `Build-PR-Image` workflow job.
#
# Pass true to also publish the operator under the commit-scoped PR tag.
# The perf workflow omits it because it only needs Ledger.
[positional-arguments]
docker-build-pr image with_operator='false': (_assert-pr-image image)
    #!/usr/bin/env bash
    set -euo pipefail
    image="$1"
    with_operator="$2"
    export IMAGE_REPOSITORY="${image%:*}"
    export PR_IMAGE_TAG="${image##*:}"
    unset PR_OPERATOR_TAG
    case "$with_operator" in
        true) export PR_OPERATOR_TAG="${PR_IMAGE_TAG%-run-*}" ;;
        false) ;;
        *) echo 'error: with_operator must be true or false' >&2; exit 1 ;;
    esac
    # A development version always ends in .dev.<N>.g<sha>, so it can never be a
    # release tag, and its commit must be the one in the PR tag.
    if [[ -n "${DEV_VERSION:-}" ]]; then
        sha7="${PR_IMAGE_TAG#pr-*-}"
        sha7="${sha7:0:7}"
        if ! [[ "$DEV_VERSION" =~ ^[0-9]+\.[0-9]+\.[0-9]+-([0-9A-Za-z-]+\.)*dev\.[0-9]+\.g[0-9a-f]{7,}$ ]] ||
            [[ "${DEV_VERSION##*.g}" != "$sha7"* ]]; then
            echo "error: DEV_VERSION '$DEV_VERSION' is not a development version of commit $sha7" >&2
            exit 1
        fi
    fi
    export IMAGE_PROVENANCE=mode=min
    # GITHUB_TOKEN is removed on purpose: a PR build must never reach the GitHub
    # releases API, even if a release step were enabled by mistake.
    env -u GITHUB_TOKEN -u GH_TOKEN \
        goreleaser release --nightly --clean --skip=archive

# Accept PR image tags with an optional build-attempt suffix, so a
# PR build cannot move `latest`, `nightly` or a release tag.
[private]
[positional-arguments]
_assert-pr-image image:
    #!/usr/bin/env bash
    set -euo pipefail
    image="$1"
    last="${image##*/}"
    tag="${last#*:}"
    if [[ "$last" != *:* ]] || ! [[ "$tag" =~ ^pr-[0-9]+-[0-9a-f]{7}(-run-[1-9][0-9]*-[1-9][0-9]*)?$ ]]; then
        echo "error: '$image' is not <repository>:pr-<num>-<sha7>[-run-<id>-<attempt>]" >&2
        exit 1
    fi

# Docker builds are handled via Pulumi

k8s-install:
    cd misc/devenv && pulumi up

k8s-destroy:
    cd misc/devenv && pulumi destroy

k8s-watch:
    watch -n 1 kubectl get pods -l app.kubernetes.io/name=ledger-exp

k8s-logs:
    kubectl logs -f statefulset/ledger-exp

k8s-describe-ss:
    kubectl describe statefulset/ledger-exp

k8s-describe-pod:
    kubectl describe pods/ledger-exp-0

k8s-rollout-restart:
    kubectl rollout restart statefulsets/ledger-exp
    kubectl rollout status statefulset/ledger-exp

# Regenerate the real TypeScript SDK and exercise it against Ledger HTTP handlers.
# Requires Speakeasy authentication; separate from default CI validation.
# Run inside the sdk shell: nix develop .#sdk --command just test-sdk-bigint
test-sdk-bigint:
    #!/usr/bin/env bash
    set -euo pipefail
    for tool in speakeasy node npm; do
        if ! command -v "$tool" >/dev/null 2>&1; then
            echo "$tool not found: run inside the sdk shell (nix develop .#sdk)" >&2
            exit 1
        fi
    done
    sdk_dir="{{justfile_directory()}}/build/sdk-bigint"
    rm -rf "$sdk_dir"
    mkdir -p "$sdk_dir"
    speakeasy generate sdk --schema openapi.yml --out "$sdk_dir" --lang typescript --auto-yes
    cp tests/sdk/package.json tests/sdk/package-lock.json "$sdk_dir/"
    cp tests/sdk/bigint.ts "$sdk_dir/src/ledger-bigint-test.ts"
    npm --prefix "$sdk_dir" ci --ignore-scripts --no-audit --no-fund
    (cd "$sdk_dir" && node node_modules/typescript/bin/tsc)
    LEDGER_SDK_TEST="$sdk_dir/esm/ledger-bigint-test.js" go test -tags sdk ./internal/adapter/http -run ^TestBigintOperations$ -count=1 -timeout=2m

# Summarize test outcomes from attempt-specific GitHub Actions artifacts.
go-test-flakes directory attempt:
    python3 scripts/go-test-results.py report "{{directory}}" "{{attempt}}"

# Run the Antithesis oracle, numscriptgen, and harness unit tests.
test-antithesis-unit:
    python3 scripts/go-test-results.py capture antithesis-unit go test -race -tags antithesis ./tests/oracle/... ./tests/numscriptgen/... ./tests/antithesis

# Run the repository scripts module tests with race detection.
test-scripts:
    python3 scripts/go-test-results.py capture scripts go -C scripts test -race ./... -timeout 10m

# Run the instrumented workload tests with the CI test outcome recorder.
test-antithesis-workload:
    python3 scripts/go-test-results.py capture workload go -C tests/antithesis/workload test -race -tags enable_antithesis_sdk ./...

test-go-test-results:
    python3 scripts/test_go_test_results.py
