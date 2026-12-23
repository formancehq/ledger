# Getting Started

## Prerequisites

- **Nix with Flakes enabled** (required) - provides Go 1.27.3, Just, golangci-lint, protoc, Atlassian CLI (`acli`), and all other repository CLI dependencies
- **direnv** - [Installation](https://direnv.net/) and [shell hook](https://direnv.net/docs/hook.html)

## Setup

```bash
# Clone the repository
git clone https://github.com/formancehq/ledger.git
cd ledger

# Allow direnv to load the Nix environment (first time only)
direnv allow
```

Use the committed `flake.lock`; `nix flake update` changes dependency versions
and is not a setup step. If you do not use direnv, enter the environment with
`nix develop`.

After setup, `direnv` automatically loads the Nix development environment whenever you `cd` into the project directory.

Repository scripts and contributor workflows must not rely on host-installed CLIs. When adding a CLI dependency, add it to `flake.nix` so its version is pinned by `flake.lock`. External service authentication, such as `acli` credentials, remains an explicit operator setup step and is not managed by Nix.

### Development shells

`flake.nix` defines several shells so that heavy, rarely used tools are not downloaded every time a shell starts:

| Shell | Command | Contents |
|---|---|---|
| `default` | `nix develop` (loaded by direnv) | `ci` plus everyday local tools: `trufflehog` and `uv` (pre-commit hooks set up by `.envrc`), `gh`, `grpcurl`, `acli` (Jira publication) and `setup-envtest`. Operator integration recipes resolve `KUBEBUILDER_ASSETS` on demand so shell startup stays fast. |
| `ci` | `nix develop .#ci` | Only the tools CI jobs run: Go, Just, golangci-lint, protoc and its plugins, mockgen, jsonnet, `jq`, Python, Helm, GoReleaser Pro, `ginkgo`, Lychee and pre-commit. |
| `release` | `nix develop .#release --command just release` | `ci` plus Syft for tagged release archive SBOMs. |
| `sdk` | `nix develop .#sdk --command just test-sdk-bigint` | `ci` plus Speakeasy and Node.js. |
| `perf` | `nix develop .#perf` | `ci` plus `k6`, Pulumi, `kubectl`, AWS CLI, Docker CLI, Node.js for workflow tests and `benchstat` (goperf). See [performance benchmarks](performance-benchmarks.md). |
| `operator-tests` | `nix develop .#operator-tests` | `ci` plus pinned `setup-envtest` for Docker-free operator admission tests; select Kubernetes 1.32.x with `setup-envtest use 1.32.x -p path`. |
| `codegraph` | `nix develop .#codegraph` | Optional local code index. See [CodeGraph setup](local-validation.md#optional-codegraph-index). |
| `formal` | `nix develop .#formal` | Go, Just, TLC and Gobra for the [formal suites](testing.md#formal-verification-tests-tla--tlc-and-gobra). `just test-formal` enters this shell automatically. |
| `upgrade` | `nix develop .#upgrade` | `ci` plus Chainsaw, kind, `kubectl`, Docker CLI, `gh` and `grpcurl` for the [binary upgrade harness](testing.md#pinned-binary-rolling-upgrade-chainsaw). |

Add a tool to `ci` only when a workflow step, or a recipe or script that a workflow step runs, executes it. Every CI job downloads the `ci` closure when its Nix cache is cold. A tool needed only by one local workflow goes in a task shell, not in `default`. To reproduce a CI step with exactly CI's tools, run it with `nix develop .#ci --command …`.

Go uses the upstream `go_1_27` package from the locked stable `nixpkgs` input,
so CI can reuse its binary cache instead of rebuilding an imported compiler
recipe. Mockgen uses the same Go 1.27 builder so it can load the root module.
Both flakes install golangci-lint `v2.16.0+sylr.1`, built with Go 1.27, from the
release archives of the [sylr/golangci-lint](https://github.com/sylr/golangci-lint)
fork. The fork bumps `golang.org/x/tools` so that goimports runs `go env` only
when it has to add an import. Each flake pins the version and the
per-platform SHA-256 from the release's `checksums.txt`, so the linter is
never compiled locally or in CI. To upgrade, change `golangciLintVersion` and
the three hashes in both `flake.nix` and `misc/operator/flake.nix`.
The locked stable input provides 2.12.2, whose shared-cache behavior is unsafe
across worktrees; see [local validation](local-validation.md#golangci-lint-cross-worktree-safety).
Neither flake supports `x86_64-darwin`. Mockgen retains its Go 1.27 builder and
can still require compilation when its store path is absent from the cache.
Updating stable also updates the other tools selected from that input; check
generated outputs with `just pre-commit`. The unstable and NUR inputs remain
independently pinned.

The standalone `misc/operator` flake uses the same stable Go 1.27.3 package
and the same golangci-lint package selection. Its unstable
input remains independently pinned, and its module language minimum remains
Go 1.26.0. Both flakes set `GOTOOLCHAIN=local` to use the selected compiler.

## Project Structure

```
ledger/
├── main.go                    # Entry point
├── cmd/
│   ├── server/                # Server command
│   └── ledgerctl/             # CLI tool (sub-packages per command)
├── internal/
│   ├── adapter/               # Transport layer (grpc/, http/, json/, auth/, v2/)
│   ├── application/           # Use cases (admission/, ctrl/, events/, check/, indexbuilder/, mirror/)
│   ├── bootstrap/             # Composition root (fx wiring, config, TLS)
│   ├── domain/                # Business domain (processing/, crypto/, accounttype/, analysis/, replay/)
│   ├── infra/                 # Infrastructure (node/, state/, cache/, attributes/, transport/, health/, monitoring/, backup/, bloom/, preload/)
│   ├── pkg/                   # Internal utilities (kv/, signal/, futures/, commands/, bitset/, bytesize/, filterexpr/, semver/, tarutil/, vtmarshal/, worker/)
│   ├── proto/                 # Generated protobuf code
│   ├── query/                 # CQRS read-side queries
│   └── storage/               # Pebble persistence (dal/, wal/, spool/, readstore/, pebblecfg/)
├── pkg/                       # Public packages (actions/, scenario/, testserver/)
├── tests/                     # Test suites (e2e/, scenarios/, antithesis/, perf/, schemathesis/)
├── misc/
│   ├── proto/                 # Protocol Buffer definitions
│   ├── numscript/examples/    # Numscript examples
│   └── devenv/                # Development environment
└── docs/                      # Documentation
```

## Build and Run

```bash
# Build the server and client
bash scripts/agent-validation-env --ephemeral nix develop --command just build build-client

# Start a single node locally
bash scripts/agent-validation-env --ephemeral nix develop --command just run

# Or manually
bash scripts/agent-validation-env --ephemeral nix develop --command go run . run \
  --node-id 1 \
  --cluster-id local-dev \
  --bootstrap \
  --bind-addr 127.0.0.1:7777 \
  --grpc-port 8888 \
  --wal-dir ./wal/node-1 \
  --data-dir ./data/node-1
```

## Run Tests

```bash
# Unit tests
bash scripts/agent-validation-env --ephemeral nix develop --command just test

# Docker-free in-process business and cluster tests
bash scripts/agent-validation-env --ephemeral nix develop --command just test-e2e-local
```

## Development Workflow

1. Make your changes
2. For early feedback, run the fast baseline with `bash scripts/agent-check`.
3. Run focused tests for the changed package or subsystem
4. For validation without publishing, run
   `AI_REVIEW_BASE_SHA=<base-sha> bash scripts/agent-check-pr`.

Keep implementation, validation, and publication in the same dedicated
worktree. For an ordinary agent push, use
`AI_REVIEW_BASE_SHA=<base-sha> bash scripts/agent-push origin <branch>`.
For the first push before a PR exists, also set `AI_REVIEW_BASE_REF=<base-branch>`
and use the current SHA of that branch on `origin`. The target branch must not
already exist on the remote. Once the PR exists, the command checks the SHA
against the PR base instead.
The command runs PR validation with the pinned Nix tools before each push and requires
a clean worktree before and after normalization. If the tools are unavailable
or normalization changes files, the command stops before `git push`. Commit
the generated changes and rerun it. Conflict rebases use their separate
force-with-lease procedure.

The PR command includes the baseline and selects normalization and focused
tests from the exact diff. Use `agent-check-pr --normalize` with the exact base
when you need to prepare generated changes for a commit. The final validation
run includes the applicable normalization. Use `bash scripts/agent-check-full`
only as an explicit broad fallback. See [Local validation](local-validation.md).

Use a descriptive name for a change in repository documentation; keep ticket
references in the PR or tracker. The repository invariant checker scans text
files under `docs/` for the configured tracker prefixes. It reports the file,
line, and column. The scan includes examples and links. Changelogs named
`CHANGELOG.md` can retain ticket references for release history.

The [historical exceptions](../../../scripts/doc-issue-key-exceptions.txt)
allow only the recorded count of each key in each file. Remove the matching
exception when cleaning up a historical reference. Architecture and decision
record headings cannot reuse those exceptions. Run the focused check with
`just doc-issue-keys-check`; `just pre-commit` runs it automatically.

## Dependency Injection with fx

The application uses Uber's `fx` for dependency injection, following the same patterns as `github.com/formancehq/ledger`.

### Module Pattern

Each module exports a `Module()` function returning `fx.Option`:

```go
func Module() fx.Option {
    return fx.Options(
        fx.Provide(NewMyComponent),
        fx.Invoke(StartMyComponent),
    )
}
```

### Lifecycle Management

Components register `OnStart`/`OnStop` hooks via `fx.Lifecycle`:

```go
func NewComponent(lc fx.Lifecycle) *Component {
    c := &Component{}
    lc.Append(fx.Hook{
        OnStart: func(ctx context.Context) error { return c.Start(ctx) },
        OnStop:  func(ctx context.Context) error { return c.Stop(ctx) },
    })
    return c
}
```

### Application Startup

The server uses `github.com/formancehq/go-libs/v5/pkg/service` for lifecycle management:
- `service.Execute()` binds environment variables to flags (e.g., `NODE_ID` -> `--node-id`)
- `service.NewWithLogger(logger, opts...).Run(cmd)` handles startup, signal handling (SIGTERM/SIGINT), and graceful shutdown

## Formance Libraries

| Library | Purpose |
|---------|---------|
| `go-libs/v5/pkg/service` | Application lifecycle, env-to-flag binding |
| `go-libs/v5/pkg/observe` | OpenTelemetry configuration |
| `go-libs/v5/pkg/observe/traces` | Trace exporter configuration |
| `go-libs/v5/pkg/transport/httpserver` | HTTP server lifecycle with `serverport` |

## Debugging

| Method | How |
|--------|-----|
| Debug logs | `DEBUG=true` environment variable |
| Tracing | Configure `OTEL_TRACES_EXPORTER_OTLP_ENDPOINT` |
| Profiling | `/debug/pprof/profile` endpoint or Pyroscope |

## Next Steps

- Read [conventions.md](./conventions.md) for coding standards
- Explore [architecture/overview.md](../architecture/overview.md) for the system design
- See [testing.md](./testing.md) for testing guidelines
