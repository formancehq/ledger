# Code Conventions

## File Organization

### One file per command (CLI)

Each CLI sub-command has its own file in a sub-package under `cmd/ledgerctl/`:
- `cmd/ledgerctl/ledgers/command.go` - Parent command
- `cmd/ledgerctl/ledgers/create.go` - `ledgers create`
- `cmd/ledgerctl/ledgers/list.go` - `ledgers list`
- `cmd/ledgerctl/ledgers/get.go` - `ledgers get`

### One file per HTTP handler

Each HTTP handler has its own file in `internal/adapter/http/`:
- `handlers_create_ledger.go` - `POST /{ledgerName}`
- `handlers_get_ledger.go` - `GET /{ledgerName}`
- `handlers_create_transaction.go` - `POST /{ledgerName}/transactions`

### Struct methods colocation

All methods (receiver functions) for a given struct must be defined in the **same file** as the struct definition. Standalone functions (constructors, helpers) may live in separate files within the same package. If a file grows large because its struct has many methods, extract sub-types (composition) rather than splitting methods across files.

## Naming

- **Packages**: lowercase, single word
- **Types**: PascalCase
- **Public functions**: PascalCase
- **Private functions**: camelCase
- **JSON properties**: camelCase (e.g., `ledgerName`, `nextLogId`, `createdAt`)

## Variable Declarations

Group variable declarations in a block:

```go
// Good
var (
    address      string
    metadataJSON string
    volumesJSON  string
)

// Bad
var address string
var metadataJSON string
var volumesJSON string
```

## Error Handling

Always handle errors explicitly:

```go
// Good
data, err := json.Marshal(obj)
if err != nil {
    return fmt.Errorf("failed to marshal: %w", err)
}

// Good - explicit discard with reason
_ = file.Close() // Best effort cleanup

// Bad - silent ignore
data, _ := json.Marshal(obj)
```

## Method Design

Prefer adding parameters to existing methods over creating separate methods. When adding a boolean mode (dry run, force, preview), add it as a parameter to the existing method rather than creating a new method.

## Dependency Injection

Inject stable dependencies through constructors so an object is ready to use
when it is returned. Do not use setters to finish wiring a newly constructed
object. Reserve methods that change fields for genuine runtime state changes
(for example, reacting to a leadership transition). Keep test construction
aligned with production construction.

When a function or constructor has optional arguments, prefer typed functional
options (`With...`) over a variadic list of values. Keep required dependencies
as explicit parameters. Each option should state what it configures, and callers
should not need to pass placeholder values for omitted arguments. Use a variadic
list of values only when the values themselves form the input collection.

## No Type Aliases

Never use type aliases (`type X = Y`). Always use the original type directly.

## No Global Variables

Avoid global variables for command flags. Use a struct to hold options and extract values in the `RunE` function.

## Pre-commit Checks

The direnv setup installs the Git hooks automatically in the primary checkout
when Git uses its default hooks directory. Linked worktrees share these hooks
and do not reinstall them with their disposable Python environments. If you do
not use direnv, run `uv run --locked bash scripts/install-git-hooks` from the
Nix development shell in the primary checkout.
Shared hooks skip worktrees without `.pre-commit-config.yaml`, including older
release branches. Worktrees with a configuration still enforce its checks.
If you set `core.hooksPath`, keep using your custom hook setup. The commit hooks
use staged paths to select subsystem checks.

Once installed, local hooks can run from a shell without direnv. They load
the pinned Nix development tools when needed, and YAML lint uses the locked
Python dependencies. Keep `nix` on `PATH` when running Git outside the shell.
The Protobuf lint and generation hooks and the dashboard test hook use the
[shared validation caches](local-validation.md#shared-external-caches) for Go
commands.

The Go formatter receives the staged Go paths and groups them by their nearest
`go.mod`. It runs from each owning module's directory so import grouping agrees
with that module's CI lint recipe. It does not run full Go normalization or
package tests at commit time.

Both Protobuf hooks run when you stage changes to a `.proto` file under `misc/proto/`.
Changes to generator sources or the vtprotobuf postprocessor also trigger
generation. Changes to Buf configuration, the Buf plugin, or its lint runner
trigger linting. Each selected hook runs its `just` recipe for the whole module.
The Protobuf and dashboard hooks refuse to run generation if an untracked
output is already present. Stage or move that file before retrying. If
generation then updates tracked outputs or creates new files, review and
stage those changes before committing.

The dashboard hook runs `just test-dashboards` when you stage `.jsonnet` or
`.libsonnet` sources, the Jsonnet dependency manifest or lockfile, or a
generated dashboard JSON file. Generation refreshes its local Jsonnet
dependencies when the manifest or lockfile changes. Review and stage any updated
outputs before retrying the commit.

Git pre-commit hooks do not receive deleted files. Run
`just generate-proto lint-proto` after deleting a schema and
`just test-dashboards` after deleting a dashboard input or output.
`just pre-commit` still runs all checks in CI regardless of which paths changed.

Before completing a PR candidate, run the base-sensitive local selector:

```bash
AI_REVIEW_BASE_SHA=<base-sha> bash scripts/agent-check-pr
```

Unlike commit hooks, this selects checks from the complete diff against the PR
base, including deletions. Ordinary Go changes run Go normalization and
focused race tests; documentation-only changes skip Go normalization. The
pinned Nix entry point clears inherited `GOROOT` and does not use a login
shell. See [Local validation](local-validation.md).

## Mock Generation

After any change to interfaces annotated with `//go:generate mockgen`, regenerate mocks:

```bash
bash scripts/agent-validation-env --ephemeral nix develop --command go generate ./...
```

Do not maintain a static interface inventory here; annotations are the source
of truth and new interfaces are added regularly. Discover them with:

```bash
rg -n '^//go:generate mockgen' --glob '*.go'
```

Always run `go generate ./...` rather than generating only the interface you
remember changing, so every annotated package stays synchronized.

Use mockgen source mode (`-source <file>`) for interfaces declared in this
repository, including interfaces from another package (`-source
../../infra/backup/storage.go`). Package mode (an import path or `.` followed
by interface names) type-checks the whole dependency graph from source on every
call and costs roughly a second per directive; source mode parses one file
in about 0.1 seconds.

Source mode mocks every interface in the file and ignores trailing interface
names. Exclude the others with `-exclude_interfaces`, for example the server
interfaces in a `*_grpc.pb.go` file. Keep package mode only where source mode
cannot produce the mock: interfaces from external modules, such as
`google.golang.org/grpc` streams, and type aliases of generic instantiations,
such as `readstore.EntityIterator`. Generate several interfaces from one
package-mode import path in a single directive so the package loads once.

## Adding a New CLI Command

1. Create `cmd/ledgerctl/<group>/<action>.go` with a
   `New<Action>Command() *cobra.Command` constructor returning a fresh command.
   Set `Use`, help text, an explicit `Args` validator, and `RunE` for execution.
   Keep flags and options local to the constructor or an options struct;
   do not use global command or flag variables.

2. Define positional completion with `ValidArgsFunction` (use
   `cobra.NoFileCompletions` when appropriate), and register completion for
   flags that offer known choices or resource names. Reuse `cmdutil` helpers
   for shared flags, connections, completion, and error handling. Return errors
   from `RunE`; follow the existing `cmdutil.CLIError` convention for errors
   already displayed so the root does not print them twice.

3. Explicitly call `cmd.AddCommand(New<Action>Command())` in the parent's
   `NewCommand()` in `cmd/ledgerctl/<group>/command.go`. For a new top-level
   group, also register its constructor in `newRootCommand()` in
   `cmd/ledgerctl/main.go`. Constructors and `AddCommand` assemble the tree;
   there is no automatic `init()` registration.

4. Test the command's behavior and add root-level contract coverage where
   registration matters: resolve the full command path, check argument
   validation and relevant flags/completion, and exercise error propagation
   through the real command tree. Keep assertions independent of exact help
   or error wording.

5. Apply the [documentation ownership rules](documentation.md#choose-the-owning-source) to the command help and any affected guide.

## Adding a New HTTP Handler

1. Create `internal/adapter/http/handlers_<action>.go` with the handler function
2. Register the route in `internal/adapter/http/handler.go`

## PR Checklist

- [ ] Code compiles without errors
- [ ] Tests pass (unit, integration, e2e)
- [ ] Changed contracts documented at their [owning source](documentation.md#choose-the-owning-source)
- [ ] Protobufs regenerated if modified
- [ ] No `time.Sleep` in tests outside a `testing/synctest` bubble
- [ ] Errors handled appropriately
