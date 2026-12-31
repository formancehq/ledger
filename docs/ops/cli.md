# CLI Reference (ledgerctl)

`ledgerctl` is the command-line client for interacting with Ledger v3 servers via gRPC.

Run `ledgerctl <command> --help` for syntax, aliases, flags, and defaults in your
installed version. The [prepared query guide](#queries) uses that help as its
flag reference and documents examples and behavior here.

The separate [`kubectl ledger` plugin](../../misc/operator/README.md#kubectl-plugin)
manages Kubernetes Cluster resources. When `kubectl ledger create` omits
`--set image.tag`, the Cluster inherits the Ledger image tag configured on its
Operator. Use `--set image.tag=<release-tag>` to pin a specific release; a
release Operator requires a semantic release tag no newer than its own version.
The plugin's `--set` paths use dotted keys and zero-based array indices from
`0` through `65536`. Escape literal dots with `\.` or quote the key segment.
Malformed paths return an error instead of applying a truncated path.
Plugin commands report progress and operation outcomes synchronously, without
background spinners, including while waiting for a backup run to finish.
Read commands (`list`, `get`, `credentials list`, `backup list`, and
`backup runs`) suppress progress with `-o json` or `-o yaml`, so successful
stdout contains only the requested resource document.
When a resource name is omitted, structured output silently selects the only
matching resource. If multiple resources match, provide an explicit name;
`-o json` and `-o yaml` reject ambiguous selection without an interactive prompt.

`kubectl ledger get` and `logs --all` discover Pods through the live
Cluster-owned StatefulSet selector, including custom labels and selector
expressions. They exclude Pods controlled by another StatefulSet. `get`
lists Services by the Cluster's controller UID, not label matches.
The PVC list in `get` and the `delete` confirmation associates claims by live
claim-template names and StatefulSet ordinal names. If the StatefulSet is
missing, it uses the `wal` and `data` claim names for the fetched Cluster.
An existing StatefulSet with no claim templates produces an empty PVC preview.
Retained claims need no owner reference or workload labels for this preview.
Name association is not proof of ownership or authority to delete PVCs; the
plugin deletes only the Cluster CR, leaving claim removal to retention policy.

## Getting Started

### Installation

#### Download a prebuilt binary

Releases publish platform archives on
[GitHub](https://github.com/formancehq/ledger/releases):

- Linux/macOS: `ledger_<version>_linux-amd64.tar.gz`, `ledger_<version>_darwin-arm64.tar.gz`, and the corresponding architectures. These archives contain `ledger-server`, `ledgerctl`, and `ledger-pebble`.
- Windows: `ledger_<version>_windows-amd64.zip` and `ledger_<version>_windows-arm64.zip`. These archives contain `ledgerctl.exe` and `ledger-pebble.exe`.

`<version>` is the release tag, for example `ledger_v3.0.0-beta.0_darwin-arm64.tar.gz`,
or, for nightly builds, the SemVer development version of the commit, for example
`ledger_v3.1.0-0.dev.12.g1a2b3c4_darwin-arm64.tar.gz` (see RFC-0013). Each archive extracts into a
directory with the same name, so several versions can sit side by side.

Extract the archive and put `ledgerctl` or `ledgerctl.exe` on your `PATH`. Prefer
the CLI distributed with the deployed server build. `ledgerctl upgrade` selects
the latest release in a channel, which may use a different protocol from that
server.

#### Build from source

```bash
bash scripts/agent-validation-env --ephemeral nix develop --command just build-client

# Or through the pinned development environment and shared caches
bash scripts/agent-validation-env --ephemeral nix develop --command go build -o build/ledgerctl ./cmd/ledgerctl
bash scripts/agent-validation-env --ephemeral nix develop --command go build -o build/ledger-pebble ./cmd/ledger-pebble
```

## Offline Pebble inspection

`ledger-pebble` exposes the Pebble tool's `db`, `find`, `lsm`, `manifest`,
`remotecat`, `sstable`, `wal`, and `blob` commands. For example, run
`ledger-pebble db lsm <data-directory>/live` to inspect the offline main database.
For Ledger's secondary databases, use `<data-directory>/read-indexes/readindex`
with the default read-index directory, or `<configured-read-index-dir>/readindex`
when `--read-index-dir` is set. The usage database path is
`<data-directory>/usage/usagedb`.
Run `ledger-pebble --help` or a nested command's `--help` for its flags.

The tool opens databases read-only by default, but some subcommands explicitly
modify files or databases. Use a copy or checkpoint for investigation, and
inspect the selected subcommand before running it against live data. These
commands operate on local files; they do not connect to a Ledger server or load
connection profiles.

## Server compatibility

`ledgerctl` sends its compiled protocol revision on every gRPC call. The server
blocks business RPCs when the revision is absent, invalid, or different, returning
`FailedPrecondition` before executing the operation. This includes streaming and
restore commands. There is no flag to bypass the check.

Run `ledgerctl version` locally to see the CLI's protocol revision. In normal
server mode, `GET /_info` and gRPC Discovery expose the server's `protocolVersion`.
Discovery, gRPC health, and reflection are exempt from the gate. Restore mode has
no Discovery service; a rejected restore call reports the required protocol
revision and metadata key directly.

On a mismatch, use the CLI distributed with the server or build a client that
implements the same protocol. A newer release is not necessarily compatible with
an older server. Release versions and commit IDs can differ when the protocol
matches; source builds reporting `dev` still carry a defined protocol revision.
See the [service protocol contract](../technical/architecture/subsystems/api/protocol-compatibility.md)
for SDKs, custom gRPC clients, and internal forwarding.

## Server byte-size flags

Server byte-size flags accept non-negative integer bytes with optional binary
(`Ki` through `Ei`) or decimal (`k`, `M`, `G`, `T`, `P`, `E`) suffixes. The
expanded size must fit in an int64. Negative values and overflow are rejected;
zero keeps the flag's documented default or disabled meaning. See the
[server configuration contract](deployment.md#configuration) for details.

## Server termination

SIGTERM and interrupt request graceful server shutdown. During learner
registration, the signal cancels only the registration child context so Fx can
roll back previously started hooks with a live startup context. A positive
`--total-stop-timeout` also arms a deadline measured from the signal for startup
unwind and deferred log-export `ForceFlush`/`Shutdown`. Zero leaves this waiting
unlimited. Expiry returns failure and may leave cleanup unfinished.

If startup completes, the queued Fx notification still triggers normal
shutdown. Normal Fx stop hooks, including `--grace-period`, retain their existing
separate `--total-stop-timeout` budget; this is not one shared budget across
startup unwind, successful startup, and normal stopping. Signal-time log-export
finalization uses only the time remaining before the signal deadline. Without a termination
signal, deferred log-export errors retain their existing log-only behavior.

Intentional registration cancellation exits successfully only after rollback
and finalization succeed within the applicable deadline. Fatal registration
errors, marker-write failures, rollback failures, deadline expiry, and
signal-time finalization failures remain unsuccessful exits. A deadline return
or PID exit is not evidence that every resource closed cleanly. See
[learner registration](cluster-operations.md#phase-3-learner-registration-preflight)
for the remote membership ambiguity after cancellation.

## Global Flags

These flags are available for all commands:

| Flag | Default | Description |
|------|---------|-------------|
| `--profile` | | Connection profile name (env: `LEDGERCTL_PROFILE`) |
| `--server` | `localhost:8888` | gRPC server address |
| `--insecure` | `false` | Use insecure connection (no TLS) |
| `--tls-ca-cert` | | Path to CA certificate file (PEM) for server verification |
| `--tls-server-name` | | Hostname to verify against the server certificate SANs, overriding the `--server` host. Use when dialing by IP or a name the certificate does not cover (env: `LEDGERCTL_TLS_SERVER_NAME`) |
| `--signing-key` | | Path to Ed25519 private key file (seed: 32 bytes raw or hex-encoded) |
| `--signing-key-id` | `default` | Key ID for request signatures |
| `--response-verify-key` | | Path to Ed25519 public key file for verifying server response signatures |
| `--consistency` | | Read consistency level: `stale` or `linearizable` (default) |
| `--auth-token` | | Bearer token for authentication (JWT string or `@path-to-file`) |
| `--rescale` | | Re-express amounts at a given scale in human-readable output, summing same-currency balances across precisions. Absent = no rescaling; `--rescale` alone = scale 0; `--rescale=N` = scale N. Does not affect `--json`/`--yaml` output. See [Amount Rescaling](#amount-rescaling). |

### TLS server name (verifying by name while dialing by IP)

TLS verification matches the hostname in `--server` against the server
certificate's Subject Alternative Names (SANs). When the two cannot line up, use
`--tls-server-name` to override the verification hostname independently of the
dial address.

The common case is running `ledgerctl` **from inside a TLS cluster pod**. The
operator-issued certificate covers the in-cluster DNS names only
(`<pod>.<cluster>-headless.<namespace>.svc.cluster.local`,
`<cluster>.<namespace>.svc.cluster.local`) and deliberately never `localhost`
or `127.0.0.1`. Dialing the default `localhost:8888` therefore fails with a
certificate name mismatch. Two ways to fix it:

```bash
# Option A — dial the in-cluster FQDN directly (matches the cert SANs)
ledgerctl \
  --server "$HOSTNAME.ledger-<cluster>-headless.$POD_NAMESPACE.svc.cluster.local:8888" \
  --tls-ca-cert "$TLS_CA_CERT_FILE" \
  ledgers list

# Option B — dial by IP/loopback, verify against the cert name
ledgerctl \
  --server 127.0.0.1:8888 \
  --tls-server-name "ledger-<cluster>.<namespace>.svc.cluster.local" \
  --tls-ca-cert "$TLS_CA_CERT_FILE" \
  ledgers list
```

`--tls-server-name` is rejected together with `--insecure` (conflicting intent —
no TLS vs. verify against this name), matching the `--tls-ca-cert` behavior. It
can also be pinned in a profile (`tlsServerName`) so it does not have to be
repeated on every invocation.

### Read Consistency

Most live business reads default to **linearizable** consistency: reads routed
through `RoutedController.readCtrl` perform a ReadIndex barrier before reading
from the local store. This establishes a quorum-confirmed applied-state horizon
for FSM-backed data and the certified read or audit projections used by the
request. The usage counters reported by ledger stats remain eventual and are
not part of that horizon. The barrier can block during maintenance windows
(e.g. mirror sync or snapshot creation) when the FSM is frozen.

One alternative consistency level is available:

- **`stale`** — Skip the Raft ReadIndex barrier and read from local state, which
  may lag behind the latest committed index. A read backed by a certified read
  or audit projection still aligns that projection to the fixed horizon of the
  local main-store snapshot; usage counters remain eventual. Useful for
  monitoring, dashboards, and non-critical queries where quorum-confirmed
  freshness is unnecessary.

Filtered `audit list` has an endpoint-specific asynchronous-index caveat; see
its consistency note below.

```bash
# Stale read (no Raft barrier; may lag)
ledgerctl --consistency stale ledgers get my-ledger

# Default linearizable read
ledgerctl ledgers list
```

### Distributed Tracing (OpenTelemetry)

With tracing enabled, `ledgerctl` opens a root span named after the command path (e.g. `ledgerctl transactions get`) and records gRPC calls as child spans. It propagates W3C `traceparent` context to the server even when client spans are not exported, so server spans can join the same trace. `OTEL_SDK_DISABLED=true` disables both recording and propagation; shell completion also skips tracing setup.

Tracing uses the standard [OpenTelemetry SDK environment variables](https://opentelemetry.io/docs/specs/otel/configuration/sdk-environment-variables/) and can fall back to the Ledger server's tracing settings inside a pod. By default, `ledgerctl` exports spans only when an endpoint is configured.

| Environment variable | Default | Description |
|----------------------|---------|-------------|
| `OTEL_EXPORTER_OTLP_ENDPOINT` | | OTLP endpoint (e.g. `http://collector:4317`). Setting it enables span export. `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` takes precedence for traces. |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | `grpc` | Transport: `grpc` or `http/protobuf`. `OTEL_EXPORTER_OTLP_TRACES_PROTOCOL` takes precedence for traces. |
| `OTEL_EXPORTER_OTLP_HEADERS` | | Extra headers sent to the collector (e.g. auth tokens). |
| `OTEL_EXPORTER_OTLP_INSECURE` | `false` | Disable TLS for the OTLP connection. |
| `OTEL_TRACES_EXPORTER` | | Set to `otlp` to enable export even without a configured endpoint, in which case the SDK default applies. Set to `none` to disable export. Pod fallback settings still apply. |
| `OTEL_SERVICE_NAME` | `ledgerctl` | Service name reported on spans. |
| `OTEL_RESOURCE_ATTRIBUTES` | | Extra resource attributes (e.g. `deployment.environment=prod`). |
| `OTEL_SDK_DISABLED` | `false` | Set to `true` to disable tracing entirely (no spans, no propagation). |

**Inside a ledger pod.** The operator configures the server's tracing with the go-libs variables `OTEL_TRACES`, `OTEL_TRACES_EXPORTER_OTLP_ENDPOINT`, `OTEL_TRACES_EXPORTER_OTLP_INSECURE`, and `OTEL_TRACES_EXPORTER_OTLP_MODE` (`grpc` or `http`). It does not set the standard endpoint variables. When neither `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` nor `OTEL_EXPORTER_OTLP_ENDPOINT` is set, `ledgerctl` uses these variables instead, so a `kubectl exec` run exports to the same collector as the server. `OTEL_TRACES=false` then disables export. The standard variables always take precedence: `OTEL_EXPORTER_OTLP_PROTOCOL` over the go-libs mode, and `OTEL_EXPORTER_OTLP_INSECURE` over the go-libs insecure flag. Unlike the server, `ledgerctl` also accepts an `http://` or `https://` prefix on the go-libs endpoint; the scheme then selects plaintext or TLS.

If an export is configured but the collector is unreachable, each invocation waits up to the 5s flush timeout before it exits. Set `OTEL_SDK_DISABLED=true` to skip tracing in that case.

```bash
# Export traces to a local OpenTelemetry Collector over gRPC
export OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317
export OTEL_EXPORTER_OTLP_INSECURE=true
ledgerctl transactions list --ledger my-ledger

# Export over HTTP to a remote collector with an auth header
export OTEL_EXPORTER_OTLP_ENDPOINT=https://otlp.example.com
export OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf
export OTEL_EXPORTER_OTLP_HEADERS="authorization=Bearer <token>"
export OTEL_SERVICE_NAME=ledgerctl-ci
ledgerctl ledgers list
```

Buffered spans are flushed (with a 5s timeout) before the process exits — on both success and error paths — so short-lived invocations still deliver their traces.

### Amount Rescaling

`--rescale` is a global, display-only flag that re-expresses ledger amounts at a
chosen scale in the human-readable tables/text, summing same-currency balances
that were recorded at different precisions (e.g. `USD/2` and `USD/3`) into a
single base-currency figure.

| Form | Meaning |
|---|---|
| flag absent | No rescaling. Amounts render exactly as stored, one row per `CUR/precision`. |
| `--rescale` (no value) | Rescale to scale `0` — whole units, dropping the precision suffix (e.g. `1234 USD/2` → `12.34 USD`). |
| `--rescale=N` | Rescale to scale `N` (e.g. `--rescale=2` → `6912.9 USD/2`). `N` is a `uint8`; values above `255` are rejected at parse time. |

Same-currency rows are first summed at the group's highest precision, then
re-expressed at the requested scale; scaling to a coarser scale yields a decimal
fraction, a finer scale pads with zeros.

**Structured output is never rescaled.** `--json` / `--yaml` always emit the raw
integer amounts and full `CUR/precision` asset strings so scripts stay stable,
regardless of `--rescale`. Rescaling applies only to the rendered tables/text.

Applies to the volume/balance columns of `accounts list`, `accounts get`,
`accounts aggregate-volumes`, `transactions` post-commit volumes, and
`queries execute` aggregate results.

Server-issued amounts are always canonical integer strings, and assets always
valid. If `--rescale` meets an amount or volume that does not parse as one
(including a volume entry whose input/output sub-message is absent), or an
invalid asset such as `USD/x` or `USD/256`, the command fails with an
`invariant:` error naming the offending asset instead of dropping that row or
displaying it in the wrong unit. An empty volume list is not an error.

### Shared Flag Contract

All read subcommands (`list`, `get`, `inspect`) follow a uniform set of flags
provided by helpers in `cmd/ledgerctl/cmdutil/flags.go`. This contract makes
scripting against the CLI predictable across resources.

| Category | Flag | Type | Notes |
|---|---|---|---|
| Pagination | `--page-size` | uint32 | Number of items per page (clamped server-side; default `10`). |
| Pagination | `--cursor` | string | Page token printed by a previous page (`next_cursor` or `previous_cursor`). Pass the same `--reverse` and `--filter` on every page of a walk. See [Page tokens](#page-tokens). |
| Pagination | `--reverse` | bool | Reverse iteration order. Available on commands whose server endpoint supports it. |
| Pagination | `--all` | bool | Fetch every page at once (no interactive pagination). Available on `accounts`, `transactions` and `queries execute`. |
| Filter | `--filter` | string | Boolean filter expression — textual `filterexpr` grammar OR the structured JSON `QueryFilter` DSL (dual-format). |
| Filter | `--prefix` | string | Account-address prefix shortcut. Only on `accounts list` (server-side `HardcodedPrefix` optimization). |
| Consistency | `--checkpoint-id` | uint64 | Read from a named query checkpoint instead of the live store. |
| Output | `--json` | bool | Emit JSON to stdout. Mutually exclusive with `--yaml`. |
| Output | `--yaml` | bool | Emit YAML to stdout. Mutually exclusive with `--json`. |
| Output | `--result-file` | string | Also write the JSON payload to this file (for kubelet `/dev/termination-log` or CI scripts). |
| Aliases | `list` | — | `ls`, `l` |
| Aliases | `get` | — | `g`, `show`, `describe` |
| Aliases | `inspect` | — | `i` |

When stdin is not a terminal, commands that need an interactive value or confirmation fail immediately. Supply the required arguments and flags (including `--var` for Numscript variables and `--yes` for confirmations). Interactive pagers stop after the first page; account and transaction lists still print their cursor hints, while `queries execute` prints a reminder to use `--all`. Use `--all` to fetch all pages in scripts.

Structured JSON and YAML output preserve the full precision of integer metadata,
transaction IDs, and posting amounts, including values greater than `2^53`.
YAML uses numeric scalars for JSON numbers and retains strings as strings. Both
formats use the same public JSON projection and camelCase field names, including
when responses are wrapped in lists or maps. For example, metadata values
`9007199254740993` and `-9007199254740993` remain exact in either format.
Use an integer-aware parser when consuming this output. The ledger-log projection
is an output format, not an audit replay or backup format; it does not restore
internal type distinctions omitted by the JSON projection.

#### Unpaginated endpoints

A few endpoints intentionally do not expose pagination because the underlying
collection is bounded by design:

| Command | Why unpaginated |
|---|---|
| `account-types list` | Embedded in `LedgerInfo`; cardinality bounded by ledger config. |
| `indexes list` | Streamed in full from the `SubAttrIndex` registry; cardinality bounded by ledger config (per-ledger / bucket-scope). |
| `events list` | Raft-state cluster-wide sink config; cardinality bounded by deployment topology. |
| `queries list` | Raft-state per-ledger prepared queries; cardinality bounded by ledger config. |
| `querycheckpoint list` | Replicated state; cardinality bounded by retention policy. |
| `backup list` | Terminal backup jobs retained by cluster policy (100 by default). |

These commands still honor `--json` / `--yaml`.

#### Default pagination behaviour

Paginated `list` commands fall into three groups depending on what happens when
neither `--page-size` nor `--cursor` is set:

| Group | Commands | Default behaviour |
|---|---|---|
| Interactive page walk | `accounts list`, `transactions list` | Prompt between pages on terminal stdin. On non-terminal stdin, print the first page and cursor hints, then stop. Use `--all` to fetch every page in scripts. |
| Drain-by-default | `ledgers list`, `numscripts list`, `signing keys list` | Follow the trailer chain to the end and print every page in one shot. Set `--page-size` or `--cursor` to request a single page and print its cursor hints. |
| Single-page-only | `audit list`, `logs list` | Always print one page and its page hints, even with no flags set. Resume with `--cursor <token>`. These resources commonly hold tens of thousands of rows; defaulting to a single page avoids accidentally streaming the whole history. |

All groups expose `--page-size` and `--cursor`; the flagless behavior differs.

#### Page tokens

After a single page, a list command prints the tokens of the adjacent pages.
In human mode:

```
Previous page — go back with --cursor <token>
More results available — resume with --cursor <token>
```

With `--json` or `--yaml`, the hints go to stderr as `previous_cursor=<token>`
and `next_cursor=<token>` lines, so stdout stays a lossless payload. A hint is
omitted when there is no such page: the first page has no previous page, and
the last page has no next page.

A token is the server's page token: base64url of `{"key": …, "back": …}`,
where `key` is the position (a decimal id, an address, a name, …) and `back`
selects the page ending before it. Both directions return rows in the
requested order. Tokens are normally copied from a hint; the full format is
documented on the `PageToken` schema in `openapi.yml`.

### Request Signing

All write commands (create/delete ledger, create/revert transaction, set/delete metadata) support Ed25519 request signing. When `--signing-key` is provided, each request is signed before being sent to the server.

```bash
# Sign requests with a key file
ledgerctl --signing-key /path/to/seed.key ledgers create my-ledger

# Sign with a specific key ID
ledgerctl --signing-key /path/to/seed.key --signing-key-id admin-key-1 transactions create --ledger my-ledger --posting "world,bank,1000,USD"
```

The key file should contain a 32-byte Ed25519 seed, either as raw binary or hex-encoded text.

## Commands

### ledgers

Manage ledgers in the cluster.

**Aliases:** `ledger`, `lg`

#### ledgers list

List active ledgers in the cluster. Use `--filter` to select ledger names and
metadata before pagination, for example when finding customer ledgers in a
particular environment. The command accepts the same textual and JSON forms as
the [ledger list filter contract](../technical/architecture/subsystems/read-path/query-filter.md#8-ledger-list-filters).
See `ledgerctl ledgers list --help` for syntax and examples. Keep the same filter
when resuming a page walk with `--cursor`.

**Aliases:** `ls`, `l`

```bash
ledgerctl ledgers list [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--json` | `false` | Output as JSON |
| `--timeout` | `10s` | Request timeout |

**Example:**

```bash
# List all ledgers
ledgerctl ledgers list

# Output as JSON
ledgerctl ledgers list --json
```

#### ledgers get

Get detailed information about a ledger.

**Aliases:** `g`, `show`, `describe`

```bash
ledgerctl ledgers get <name> [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--json` | `false` | Output as JSON |
| `--timeout` | `10s` | Request timeout |

**Behavior:**
- Displays ledger name, creation timestamp, and mode (NORMAL or MIRROR)
- For mirror ledgers, displays the mirror source configuration (type, URL/DSN)
- For mirror ledgers, displays sync progress (state, cursor, source count, remaining, percentage)
- If the ledger has a metadata schema, it is displayed as tables (Account Fields, Transaction Fields) with KEY and TYPE columns

**Example:**

```bash
# Get a normal ledger
ledgerctl ledgers get my-ledger

# Get a mirror ledger (shows sync progress)
ledgerctl ledgers get my-mirror-ledger
```

#### ledgers create

Create a new ledger.

**Aliases:** `new`, `add`

```bash
ledgerctl ledgers create [name] [flags]
```

The ledger name is a positional argument for `ledgers create`, `ledgers delete`, and `ledgers promote`. A name that starts with `-` must follow a `--` terminator so it is not parsed as a flag, for example `ledgerctl ledgers create -- -orders`.

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--schema` | | Metadata schema in `target:key:type` format (repeatable; keys may contain colons) |
| `--index` | | Initial ledger index name such as `transaction:reference` or `account:metadata:category` (repeatable) |
| `--index-controller-id` | | Controller identity stored on each initial index; empty for manually created indexes |
| `--idempotency-key` | | Idempotency key for the whole creation batch, including its indexes |
| `--mode` | `normal` | Ledger mode: `normal` or `mirror` |
| `--mirror-source-type` | `http` | Mirror source type: `http` or `postgres` |
| `--mirror-ledger-name` | | Source ledger name in the v2 system (defaults to ledger name) |
| `--mirror-base-url` | | Base URL of the v2 API (required for `http` source) |
| `--mirror-oauth2-client-id` | | OAuth2 client ID for the v2 API (for `http` source) |
| `--mirror-oauth2-client-secret` | | OAuth2 client secret for the v2 API (for `http` source) |
| `--mirror-oauth2-token-endpoint` | | OAuth2 token endpoint URL (for `http` source) |
| `--mirror-oauth2-scopes` | | OAuth2 scopes (for `http` source, repeatable) |
| `--mirror-dsn` | | Source URL (required for `postgres` source; admission checks generic URL shape and rejects keyword DSNs; the worker supports `postgres://` or `postgresql://` and validates driver options/IAM TLS) |
| `--mirror-aws-iam-region` | | When set, enables AWS RDS IAM authentication for the `postgres` source. Credentials are taken from the ambient AWS chain (IRSA, instance profile, env vars, profile). |
| `--mirror-aws-iam-assume-role-arn` | | Optional STS role ARN to assume before minting the RDS IAM token (cross-account / multi-tenant mirrors). Requires `--mirror-aws-iam-region`. |
| `--mirror-batch-size` | `0` | Max logs per batch (0 = server default, capped by `--mirror-max-batch-size`) |
| `--mirror-rewrite-file` | | Path to a YAML/JSON list of `MirrorRewriteRule` objects applied to every mirror log entry during translation. Each rule sets exactly one scope (`createdTransaction`, `revertedTransaction`, `savedMetadata`, `deletedMetadata` or `anyVariant`) holding an optional CEL `match` predicate, typed `actions` and an optional `stop`. See [CEL rewrite rules](../technical/architecture/subsystems/events-mirror/cel-rewrite.md) |
| `--mirror-rewrite-rule` | | A single `MirrorRewriteRule` as a YAML/JSON object, for example `{"anyVariant":{"actions":[{"rewriteAddress":{"pattern":":worker:\\d+","replacement":""}}]}}` (repeatable; appended after any `--mirror-rewrite-file` rules) |
| `--mirror-asset-mapping` | | Asset mapping `SOURCE=ASSET[:COLOR]`: the v2 asset `SOURCE`, matched exactly, is mirrored as the v3 `ASSET` with optional `COLOR` (repeatable; appended after any `--mirror-asset-mapping-file` entries). See [asset mappings](../technical/architecture/subsystems/events-mirror/mirror.md#asset-mappings) |
| `--mirror-asset-mapping-file` | | Path to a YAML/JSON list of `{sourceAsset, asset, color}` asset mappings |
| `--json` | `false` | Output as JSON |
| `--timeout` | `10s` | Request timeout |

**Schema format:** `target:key:type` where target is `account`, `transaction`, or `ledger`, and type is one of: `string`, `int64`, `bool`, `uint64`, `int8`, `int16`, `int32`, `uint8`, `uint16`, `uint32`, `datetime`.

**Behavior:**
- In interactive mode (no `--schema` flags), prompts "Add metadata schema?" and loops through target/key/type selection
- Initial schema and indexes are committed atomically with ledger creation. A mirror cannot ingest history between these declarations. An invalid index rejects the entire batch.
- Initial indexes use the names from [indexes create](#indexes-create). Include the key in metadata names and provide its matching `--schema` declaration.
- Retry an identical creation command with the same `--idempotency-key` to recover its original result within the server's idempotency retention window.
- If the ledger is created with a schema, the schema is displayed in the output
- For mirror mode, displays the mirror source configuration in the output

**Example:**

```bash
# Create a normal ledger
ledgerctl ledgers create my-ledger

# Set ledger metadata after creation (a separate write)
ledgerctl ledgers set-metadata --ledger my-ledger -m description="My ledger" -m env=prod

# Create with typed metadata schema
ledgerctl ledgers create my-ledger --schema account:age:int64 --schema account:active:bool

# Create a mirror with its query indexes before ingestion starts
ledgerctl ledgers create indexed-mirror \
  --mode mirror --mirror-base-url https://v2-api.example.com \
  --schema transaction:external:id:string \
  --index transaction:reference --index account:asset \
  --index transaction:metadata:external:id \
  --idempotency-key indexed-mirror-provisioning

# Create a mirror ledger from an HTTP v2 source with OAuth2
ledgerctl ledgers create my-mirror \
  --mode mirror \
  --mirror-base-url https://v2-api.example.com \
  --mirror-oauth2-client-id my-client-id \
  --mirror-oauth2-client-secret my-client-secret \
  --mirror-oauth2-token-endpoint https://auth.example.com/token

# Create a mirror ledger from a PostgreSQL v2 source
ledgerctl ledgers create my-mirror \
  --mode mirror \
  --mirror-source-type postgres \
  --mirror-dsn "postgres://user:pass@host:5432/ledger?sslmode=disable"

# Create a mirror ledger with CEL rewrite rules (rewrite.yaml holds a list of
# MirrorRewriteRule objects applied to every mirror log entry)
ledgerctl ledgers create my-mirror \
  --mode mirror \
  --mirror-base-url https://v2-api.example.com \
  --mirror-rewrite-file rewrite.yaml

# Create a mirror ledger that maps v2 colored and underscore assets to v3
ledgerctl ledgers create my-mirror \
  --mode mirror \
  --mirror-base-url https://v2-api.example.com \
  --mirror-asset-mapping USDT_ETHEREUM/6=USDT/6:ETHEREUM \
  --mirror-asset-mapping EUR_LEGACY/2=EUR/2

# Create a mirror ledger from an AWS RDS v2 source using IAM authentication
ledgerctl ledgers create my-mirror \
  --mode mirror \
  --mirror-source-type postgres \
  --mirror-dsn "postgres://iam-user@db.region.rds.amazonaws.com:5432/ledger?sslmode=require" \
  --mirror-aws-iam-region eu-west-1

# Mirror with a different source ledger name
ledgerctl ledgers create my-mirror \
  --mode mirror \
  --mirror-base-url https://v2-api.example.com \
  --mirror-ledger-name original-ledger-name

# Interactive mode (will prompt for name, metadata schema)
ledgerctl ledgers create
```

#### ledgers delete

Delete a ledger (soft-delete).

**Aliases:** `rm`, `del`, `remove`

```bash
ledgerctl ledgers delete [name] [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `-y, --yes` | `false` | Skip confirmation prompt |
| `--json` | `false` | Output as JSON |
| `--timeout` | `10s` | Request timeout |

**Example:**

```bash
# Delete a ledger (will prompt for confirmation)
ledgerctl ledgers delete my-ledger

# Delete without confirmation
ledgerctl ledgers delete my-ledger -y

# Interactive mode (will prompt for ledger selection)
ledgerctl ledgers delete
```

#### ledgers promote

Promote a mirror ledger to normal mode. This stops mirror replication and converts the ledger to a regular read-write ledger.

The confirmation shows the mirror cursor, observed source head and remaining
logs when the optional progress read succeeds. With an explicit ledger name, a
caller can still confirm if that read fails, including when the caller has
`ledger:WriteLedger` but not `ledger:ReadLedger`; the progress display is omitted.
The server rejects promotion while the head is unknown, the cursor is
behind it, or synchronization reports an error. `--yes` skips only the prompt;
it does not bypass the server check. Stop source writes, read the final head
directly from the source, verify the mirror's applied position with the
checker, and confirm the sync worker is healthy before promoting. The checker
does not verify the mirror's stored source-head or sync-status observations.

```bash
ledgerctl ledgers promote [name] [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `-y, --yes` | `false` | Skip confirmation prompt |
| `--json` | `false` | Output as JSON |
| `--timeout` | `10s` | Request timeout |

**Example:**

```bash
# Promote a mirror ledger (will prompt for confirmation)
ledgerctl ledgers promote my-mirror-ledger

# Promote without confirmation
ledgerctl ledgers promote my-mirror-ledger -y

# Interactive mode (will prompt for ledger selection)
ledgerctl ledgers promote
```

#### ledgers stats

Get FSM-backed transaction/log counts and asynchronous usage counters for a
ledger.

On a default live read, `transactionCount` and `logCount` share the request's
applied-state horizon. `postingCount`, `revertCount`, `numscriptExecutionCount`,
`referenceCount`, `volumeCount` come from one per-node
asynchronous usage-store snapshot. They may lag even after a ReadIndex barrier.
See the [usagebuilder pipeline](../technical/architecture/subsystems/usage/usagebuilder.md).

**Aliases:** `st`

```bash
ledgerctl ledgers stats [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--ledger` | *(required)* | Name of the ledger |
| `--json` | `false` | Output as JSON |
| `--timeout` | `10s` | Request timeout |

**Example:**

```bash
# Get stats for a specific ledger
ledgerctl ledgers stats --ledger my-ledger

# Get stats as JSON
ledgerctl ledgers stats --ledger my-ledger --json
```

#### ledgers set-metadata

Set metadata key-value pairs on a ledger. Metadata is stored separately from ledger configuration and is returned in `GET /ledger` responses.

**Aliases:** `set-meta`, `sm`

```bash
ledgerctl ledgers set-metadata [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--ledger` | *(required)* | Name of the ledger |
| `-m, --metadata` | | Metadata key=value pairs (can be repeated) |
| `--json` | `false` | Output as JSON |
| `--timeout` | `10s` | Request timeout |

**Example:**

```bash
# Set metadata on a ledger
ledgerctl ledgers set-metadata --ledger my-ledger -m environment=production -m team=payments

# Set multiple metadata pairs
ledgerctl ledgers set-metadata --ledger my-ledger -m region=eu-west-1 -m version=v3

# Interactive mode (will prompt for metadata)
ledgerctl ledgers set-metadata --ledger my-ledger
```

#### ledgers delete-metadata

Delete a metadata key from a ledger.

**Aliases:** `del-meta`, `dm`, `rm-meta`

```bash
ledgerctl ledgers delete-metadata [key] [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--ledger` | *(required)* | Name of the ledger |
| `-y, --yes` | `false` | Skip confirmation prompt |
| `--timeout` | `10s` | Request timeout |

**Example:**

```bash
# Delete a metadata key
ledgerctl ledgers delete-metadata region --ledger my-ledger

# Delete without confirmation
ledgerctl ledgers delete-metadata region --ledger my-ledger -y

# Interactive mode
ledgerctl ledgers delete-metadata --ledger my-ledger
```

#### ledgers set-metadata-type

Declare a typed metadata field on a ledger. The declared type tells the indexer which canonical encoding to use for queries on this field. Metadata writes are neither validated nor converted by the declaration. Existing primary values remain unchanged, and entity reads return the stored typed values verbatim. If an index is attached to the field, its encoding is rebuilt asynchronously.

**Aliases:** `set-type`, `smt`

```bash
ledgerctl ledgers set-metadata-type [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--ledger` | *(required)* | Name of the ledger |
| `--target` | | Target type: `account`, `transaction`, or `ledger` |
| `--key` | | Metadata key name |
| `--type` | | Metadata type: `string`, `int64`, `bool`, `uint64`, `int8`, `int16`, `int32`, `uint8`, `uint16`, `uint32`, `datetime` |
| `--timeout` | `10s` | Request timeout |

**Behavior:**
- Missing flags will be prompted interactively
- Always O(1): stored metadata values and log payloads are immutable. The
  declared type only affects the forward-index encoding. Type changes —
  including back-to-back retypes — apply immediately. Range-query indexes
  are rebuilt asynchronously; `ledgerctl indexes list --ledger <name>` shows
  `READY (vN, rewriting → vM)` while a replica rebuilds, and the new
  encoding is fully indexed there once its `currentVersion` has advanced
  past the pre-retype value with no rewrite pending (per-replica version
  numbers are local — they are not comparable to
  `forwardEncodingVersion`).

**Example:**

```bash
# Set a field type with all flags
ledgerctl ledgers set-metadata-type --ledger my-ledger --target account --key age --type int64

# Set a transaction field type
ledgerctl ledgers smt --ledger my-ledger --target transaction --key priority --type uint64

# Interactive mode (will prompt for all inputs)
ledgerctl ledgers set-metadata-type --ledger my-ledger
```

#### ledgers remove-metadata-type

Remove a typed metadata field declaration from a ledger. Stored metadata values remain unchanged. If an index is attached to the field, it is dropped.

**Aliases:** `rm-type`, `rmt`

```bash
ledgerctl ledgers remove-metadata-type [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--ledger` | *(required)* | Name of the ledger |
| `--target` | | Target type: `account`, `transaction`, or `ledger` |
| `--key` | | Metadata key name to remove |
| `-y, --yes` | `false` | Skip confirmation prompt |
| `--timeout` | `10s` | Request timeout |

**Behavior:**
- Prompts for confirmation before removing (use `-y` to skip)
- Missing flags will be prompted interactively
- The declared type is removed from the schema atomically without scanning entity values;
  stored values are left as-is and subsequent reads return them in their
  original type.

**Example:**

```bash
# Remove a field type
ledgerctl ledgers remove-metadata-type --ledger my-ledger --target account --key age

# Remove without confirmation
ledgerctl ledgers rmt --ledger my-ledger --target account --key age -y

# Interactive mode
ledgerctl ledgers remove-metadata-type --ledger my-ledger
```

#### ledgers get-schema

Display the metadata schema for a ledger. Shows tables (Account Fields, Transaction Fields, Ledger Fields) with KEY and TYPE columns.

**Aliases:** `schema`, `gs`

```bash
ledgerctl ledgers get-schema <name> [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--json` | `false` | Output as JSON |
| `--timeout` | `10s` | Request timeout |

**Behavior:**
- Shows account, transaction, and ledger field declared types
- If no schema is defined, displays "(no schema defined)"

**Example:**

```bash
# Get schema status
ledgerctl ledgers get-schema my-ledger

# Output as JSON
ledgerctl ledgers get-schema my-ledger --json

# Using alias
ledgerctl ledgers schema my-ledger
```

### indexes

Commands for creating, dropping, listing, and inspecting indexes on ledgers.

**Aliases:** `index`, `idx`

#### indexes create

Create an opt-in index on a ledger or an audit index on the bucket. A new
bucket has no secondary audit indexes. Each replica builds its own indexes
in the background. Queries that need an index are rejected until that replica
can serve them. Unrelated queries remain available.

**Aliases:** `c`

```bash
ledgerctl indexes create [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--ledger` | | Required for ledger index types. Omit for `audit:<field>`. |
| `--type` | | Index type from the table below. Prompts for a type if omitted. |
| `--key` | | Metadata key when the type does not already include it. |
| `--idempotency-key` | | Optional batch idempotency key, also included in signed batches and audit evidence |
| `--controller-id` | | Controller identity stored on a new ledger index. Omit for manual creation and for bucket audit indexes. |
| `--timeout` | `10s` | Request timeout |

**Index types:**

| Type | Description |
|------|-------------|
| `transaction:address` | Account-to-transaction mapping for any posting role |
| `transaction:source-address` | Source account-to-transaction mapping |
| `transaction:destination-address` | Destination account-to-transaction mapping |
| `account:metadata`, `transaction:metadata` | Metadata field index. Add `--key` or append `:<key>` to the type. |
| `transaction:reference` | Transaction reference exact-match index |
| `transaction:timestamp` | Transaction timestamp (effective date) range-scan index |
| `transaction:inserted-at` | Transaction creation date (`inserted_at`) range-scan index |
| `transaction:reverted-at` | Transaction reversion date (`reverted_at`) range-scan index |
| `account:balance` | Numeric account balance predicates for every asset and color |
| `account:asset` | Inverted index of accounts by asset; enables the `has asset` filter on account queries |
| `log:date` | Per-ledger log date range index |
| `audit:<field>` | Bucket-wide index for one [audit filter field](../technical/architecture/subsystems/indexer/audit-indexes.md) |

> **Note:** Filtering by transaction ID (`id`) does not require any index — it is always available via a direct range scan.

**Behavior:**
- The local index builder backfills existing business history asynchronously. If the ledger has no business history, it activates the index directly without a backfill.
- Queries using the index are rejected until it reaches READY status on the serving replica. See the [build lifecycle](../technical/architecture/subsystems/indexer/indexes.md#build--rewrite-lifecycle).
- Creating an index that already exists fails with `INDEX_ALREADY_EXISTS` (gRPC `AlreadyExists`), whether it is building, ready, or being retyped. The existing registry row and build progress remain unchanged.
- Replaying an identical batch with its retained idempotency key returns the original result; a new create request or a different key is subject to the existence check.

**Example:**

```bash
# Create address index (any role)
ledgerctl indexes create --ledger my-ledger --type transaction:address

# Create source-only address index
ledgerctl indexes create --ledger my-ledger --type transaction:source-address

# Create metadata index
ledgerctl indexes create --ledger my-ledger --type account:metadata --key category

# Create reference index (enables filtering transactions by reference)
ledgerctl indexes create --ledger my-ledger --type transaction:reference

# Create timestamp index (enables filtering transactions by effective date range)
ledgerctl indexes create --ledger my-ledger --type transaction:timestamp

# Create inserted-at index (enables filtering transactions by creation date range)
ledgerctl indexes create --ledger my-ledger --type transaction:inserted-at

# Create account-asset index (enables 'has asset' filter on account queries)
ledgerctl indexes create --ledger my-ledger --type account:asset

# Enable the timestamp filter for the bucket audit log
ledgerctl indexes create --type audit:timestamp

# Interactive mode
ledgerctl indexes create --ledger my-ledger
```

#### indexes drop

Drop an opt-in index from a ledger or an audit index from the bucket. This
stops the index from being updated.

**Aliases:** `d`

```bash
ledgerctl indexes drop [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--ledger` | | Required for ledger index types. Omit for `audit:<field>`. |
| `--type` | | Same index types as [indexes create](#indexes-create), including `audit:<field>`. Prompts for a type if omitted. |
| `--key` | | Metadata key when the type does not already include it. |
| `--timeout` | `10s` | Request timeout |

**Behavior:**
- Queries that require a dropped index are rejected. Unfiltered and sequence-only audit reads remain available after an audit index is dropped.
- Dropping an absent index succeeds for a supported bucket audit index or an index on an existing ledger. Ledger index drops record a `DROP_INDEX` log entry. Use [indexes list](#indexes-list) to verify the configured indexes.
- Metadata index names follow the same rules as [indexes create](#indexes-create).

**Example:**

```bash
# Drop address index
ledgerctl indexes drop --ledger my-ledger --type transaction:address

# Drop metadata index
ledgerctl indexes drop --ledger my-ledger --type account:metadata:category

# Drop reference index
ledgerctl indexes drop --ledger my-ledger --type transaction:reference

# Remove the bucket audit timestamp index
ledgerctl indexes drop --type audit:timestamp
```

#### indexes list

List configured indexes and their local build status. Choose exactly one
scope with `--ledger <name>` or `--bucket`.

**Aliases:** `ls`

```bash
ledgerctl indexes list [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--ledger` | | List indexes for the named ledger. |
| `--bucket` | `false` | List bucket-scoped indexes, including configured audit indexes. |
| `--controller-id` | | With `--ledger`, select indexes with this stored controller identity. |
| `--json` | `false` | Output as JSON. |
| `--yaml` | `false` | Output as YAML. |
| `--timeout` | `10s` | Request timeout |

**Behavior:**
- Shows copyable index names and local build status. A bucket audit index reports its indexed audit sequence while building and shows READY after its first certificate. Structured JSON and YAML output retains the typed registry entries.
- If no indexes are configured, shows a hint to create one

The ledger-only controller identity filter reads current registry rows
without querying audit secondary indexes.

**Example:**

```bash
# List indexes for one ledger
ledgerctl indexes list --ledger my-ledger

# List bucket indexes and their build status
ledgerctl indexes list --bucket
```

**Sample output:**

```
INDEX                        STATUS
account:metadata:category    READY
transaction:address          READY
transaction:reference        READY
transaction:source-address   BUILDING (42%)
transaction:timestamp        BUILDING (starting...)
```

#### indexes inspect

Inspect a metadata index to see distinct values, facets (value + count), or a summary (cardinality, min, max, existence counts).

**Aliases:** `i`

```bash
ledgerctl indexes inspect [flags]
```

**Flags:**

| Flag | Description | Default |
|------|-------------|---------|
| `--ledger` | Name of the ledger (required) | |
| `--type` | Metadata index name such as `transaction:metadata:external:id` | |
| `--key` | Metadata key when the name omits it | |
| `--mode` | Mode: `summary`, `distinct-values`, `facets` | `summary` |
| `--page-size` | Page size for distinct-values/facets | `20` |
| `--cursor` | Page token printed by a previous page (`Previous page: use --cursor …` or `More results available. Use --cursor …`) | |
| `--timeout` | Request timeout | `10s` |

**Examples:**

```bash
# Get a summary of the "category" index
ledgerctl indexes inspect --ledger my-ledger --type account:metadata:category

# List distinct values
ledgerctl indexes inspect --ledger my-ledger --type account:metadata:category --mode distinct-values

# List facets (value + count)
ledgerctl indexes inspect --ledger my-ledger --type transaction:metadata:status --mode facets

# Paginate through distinct values
ledgerctl indexes inspect --ledger my-ledger --type account:metadata:category --mode distinct-values --page-size 10

# Next (or previous) page, with a token printed by the previous call
ledgerctl indexes inspect --ledger my-ledger --type account:metadata:category --mode distinct-values --page-size 10 --cursor <token>
```

**Sample output (summary mode):**

```
Index: category on account (ledger: my-ledger)
─────────────────────────────────
Cardinality:       3
Min:               "basic"
Max:               "premium"
Entities with key: 150
Entities null:     12
```

**Sample output (facets mode):**

```
VALUE          COUNT
"premium"      80
"basic"        58
"enterprise"   12
```

#### ledgers configuration

Show a ledger's full configuration: chart of accounts, indexes, prepared queries, and numscript library.

**Aliases:** `config`, `conf`

```bash
ledgerctl ledgers configuration <name> [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--expand` | `false` | Show full content of numscripts and prepared query filters |
| `--json` | `false` | Output editable configuration as JSON (apply-compatible) |
| `--yaml` | `false` | Output editable configuration as YAML (apply-compatible) |
| `--timeout` | `10s` | Request timeout |

With `--json` or `--yaml`, the command emits the editable configuration in the same shape consumed by `configuration apply`, so inspect → file → apply round-trips cleanly. Read-only status fields (`createdAt`, mirror progress, …) are omitted; use `ledgers get` for the full proto.

**Subcommands:**

| Subcommand | Description |
|------------|-------------|
| `export` | Equivalent to `configuration <name> --yaml/--json` (defaults to JSON) |
| `apply` | Apply a configuration from a file to a ledger |

##### configuration export

Emit the editable configuration to stdout. Equivalent to `configuration <name> --yaml` (or `--json`).

```bash
ledgerctl ledgers configuration export <name> [flags]
```

##### configuration apply

Apply a configuration from a file to a ledger.

JSON and YAML configuration imports reject non-null account-type `persistence`
settings, including an empty string. Remove the setting before importing; all
account volumes, metadata, and dates are retained at zero balance.


```bash
ledgerctl ledgers configuration apply <name> [flags]
```

| Flag | Default | Description |
|------|---------|-------------|
| `--file` | | Path to the configuration file (required) |
| `--dry-run` | `false` | Preview changes without applying |
| `--yes` | `false` | Skip confirmation prompt |
| `--timeout` | `10s` | Request timeout |

**Example:**

```bash
# Summary view (default)
ledgerctl ledgers configuration myledger

# Expanded view with numscript source code and query filters
ledgerctl ledgers configuration myledger --expand

# Export configuration (both forms below produce the same apply-compatible output)
ledgerctl ledgers configuration myledger --yaml > config.yaml
ledgerctl ledgers configuration export myledger > config.yaml

# Apply configuration (preview first)
ledgerctl ledgers configuration apply myledger --file config.yaml --dry-run

# Apply configuration (with confirmation)
ledgerctl ledgers configuration apply myledger --file config.yaml

# Apply configuration (skip confirmation)
ledgerctl ledgers configuration apply myledger --file config.yaml --yes
```

**Sample output:**

```
Configuration for ledger: myledger
═════════════════════════════════════

 Chart of Accounts (STRICT)

  bank
    main  (account)
  users
    :id [a-z0-9]+  (account)
      wallets
        :currency [A-Z]{3}  (account)

 Indexes

TYPE             TARGET       KEY
address          -            -
metadata         account      category

 Prepared Queries

NAME           TARGET
active-users   accounts

 Numscript Library

NAME       VERSION   CREATED AT
transfer   2.0.0     2025-01-15T10:30:00Z
refund     1.0.0     2025-01-15T10:30:00Z
```

---

### accounts

Manage accounts in a ledger.

**Aliases:** `account`, `acc`, `a`

#### accounts list

List accounts in a ledger with pagination.

**Aliases:** `ls`, `l`

```bash
ledgerctl accounts list [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--ledger` | *(required)* | Name of the ledger |
| `--page-size` | `10` | Number of accounts per page |
| `--prefix` | | Filter accounts by address prefix (e.g. `users:`) |
| `--filter` | | Filter expression (see [Filter Expression Syntax](#filter-expression-syntax)) |
| `--reverse` | `false` | Reverse iteration order (Z→A instead of A→Z) |
| `--all` | `false` | Fetch all accounts at once (no pagination) |
| `--json` | `false` | Output as JSON |
| `--timeout` | `10s` | Request timeout |

**Behavior:**
- Accounts are listed in alphabetical order by default; use `--reverse` for reverse-alphabetical (Z→A)
- Each account row includes a **balances** column showing one balance (`input − output`) per `(asset, color)` bucket the account holds. Colored buckets are labelled `ASSET[COLOR]`; the uncolored bucket is labelled by its asset alone
- The global `--rescale` flag re-expresses those balances at a chosen scale in the table (see [Amount Rescaling](#amount-rescaling)); it does not affect `--json`/`--yaml` output. Colors stay segregated: only precisions of the same color are summed
- Use `--prefix` to filter by address prefix (e.g. `users:` lists only accounts starting with `users:`)
- Use `--filter` for rich boolean filter expressions on metadata and addresses
- If both `--prefix` and `--filter` are provided, they are combined with AND

**Example:**

```bash
# List accounts with explicit ledger
ledgerctl accounts list --ledger my-ledger

# Filter by prefix
ledgerctl accounts list --ledger my-ledger --prefix users:

# Filter by metadata
ledgerctl accounts list --ledger my-ledger --filter "metadata[category] == premium"

# Complex filter expression
ledgerctl accounts list --ledger my-ledger --filter 'metadata[active] == true and address ^= "users:"'

# Combine prefix and filter (equivalent to AND)
ledgerctl accounts list --ledger my-ledger --prefix users: --filter "metadata[tier] == gold"

# Fetch all accounts at once
ledgerctl accounts list --ledger my-ledger --all

# Output as JSON
ledgerctl accounts list --ledger my-ledger --json
```

##### Filter Expression Syntax

The `--filter` flag accepts a human-readable boolean expression that maps to the underlying `QueryFilter` model.

> **Two interchangeable forms.** `--filter` also accepts the structured
> JSON `QueryFilter` DSL, e.g. `--filter '{"$match":{"metadata[category]":"premium"}}'`.
> The textual grammar below and the JSON DSL cover the same fields under the same
> names, parse to the same filter and are validated against the same per-target
> rules, so either form works everywhere `--filter` is accepted (the same
> dual-format contract every server-side filtered endpoint honors). Only the
> prefix operators `^=` without a trailing `:` (and `idempotency_key ^=` on audit)
> are textual-only. The textual form is the recommended, more concise one for CLI
> use.

**Grammar:**

```
expression     := or_expr
or_expr        := and_expr ("or" and_expr)*
and_expr       := unary_expr ("and" unary_expr)*
unary_expr     := "not" unary_expr | primary
primary        := "(" expression ")" | condition
condition      := metadata_cond | address_cond | has_asset_cond | balance_cond | field_cond
metadata_cond  := "metadata" "[" KEY "]" ("==" VALUE | "!=" VALUE | ">" VALUE | ">=" VALUE | "<" VALUE | "<=" VALUE | "between" VALUE "and" VALUE | "exists" | "in" "(" VALUE ("," VALUE)* ")")
address_cond   := ("address" | "source" | "destination") ("==" VALUE | "^=" VALUE | "in" "(" VALUE ("," VALUE)* ")")
has_asset_cond := "has" "asset" ASSET_BASE ["/" PRECISION]
balance_cond   := "balance" "[" ASSET_BASE ["/" PRECISION] ["," COLOR] "]" ("==" VALUE | "!=" VALUE | ">" VALUE | ">=" VALUE | "<" VALUE | "<=" VALUE | "between" VALUE "and" VALUE)
field_cond     := FIELD ("==" VALUE | "^=" VALUE | ">" VALUE | ">=" VALUE | "<" VALUE | "<=" VALUE | "between" VALUE "and" VALUE | "in" "(" VALUE ("," VALUE)* ")")
```

`FIELD` is a bare field name resolved against the command's query target; each
field accepts only the operators listed in the conditions table below (or, for
the audit fields, in [audit list](#audit-list)).

A bare `KEY` or `VALUE` is a plain-alphanumeric identifier (`[a-zA-Z_][a-zA-Z0-9_]*`).
Any key or value that contains a special character — `-`, `:`, `.`, `/`, spaces, etc.
— **must be quoted** (e.g. `metadata["x-request-id"] == "user:42"`,
`address ^= "users:"`, `ledger == "my-ledger"`). The one exception is the
asset reference in `has asset BASE/PRECISION`, whose `/` is part of the grammar
(e.g. `has asset USD/2`).

On `audit list`, the bare fields `outcome`, `ledger`, `seq`, `proposal_id`,
`timestamp`, `log_seq`, `caller_subject`, `order_type`, and `idempotency_key`
resolve against the audit query target (see [audit list](#audit-list) for the
field/operator matrix). They have no namespace prefix. Some names,
such as `timestamp` and `ledger`, also have meanings on other query targets;
audit-only conditions are rejected on other list endpoints.

**Conditions:**

| Syntax | Description |
|--------|-------------|
| `metadata[key] == value` | Metadata equality (auto-typed: `true`/`false` → bool, integer → int64, else → string) |
| `metadata[key] != value` | Metadata inequality (desugars to `not (metadata[key] == value)`) |
| `metadata[key] > value` | Metadata greater than (integer values only) |
| `metadata[key] >= value` | Metadata greater than or equal (integer values only) |
| `metadata[key] < value` | Metadata less than (integer values only) |
| `metadata[key] <= value` | Metadata less than or equal (integer values only) |
| `metadata[key] between low and high` | Bounded range, inclusive on both ends (integer values only) — `between X and Y` is equivalent to `>= X and <= Y` but compiles to a single bounded index scan |
| `metadata[key] exists` | Metadata key existence check |
| `address == value` | Exact address match (any role: source or destination) |
| `address ^= value` | Address prefix match (any role: source or destination) |
| `source == value` | Exact source address match (transactions only) |
| `source ^= value` | Source address prefix match (transactions only) |
| `destination == value` | Exact destination address match (transactions only) |
| `destination ^= value` | Destination address prefix match (transactions only) |
| `has asset BASE` | Accounts holding a retained volume cell of asset `BASE` with precision 0, in any color, including zero-balance cells (requires `account:asset` index) |
| `has asset BASE/PRECISION` | Accounts holding a volume cell of asset `BASE` with the given precision, under the same rules (requires `account:asset` index) |
| `balance[BASE/PRECISION,COLOR] OP value` | Exact signed integer balance comparison for an asset and color (accounts only; requires `account:balance`). Omit `COLOR` for the default color or precision for 0. Missing cells do not match; retained zero cells do. See the [balance filter contract](../technical/architecture/subsystems/read-path/query-filter.md#account-balance-predicates). |
| `reference == value` / `reference in (v1, v2)` | Transaction reference exact match (transactions only; requires `reference` index). JSON: `{"$match":{"reference":"…"}}` |
| `reverted == true` / `reverted == false` | Transaction revert status (transactions only). JSON: `{"$match":{"reverted":true}}` |
| `id OP value` | Transaction ID for transaction queries, ledger-local log ID for log queries: `==`, `>`, `>=`, `<`, `<=`, `between` on raw unsigned integers. JSON: `{"$match":{"id":3}}`, `{"$gte":{"id":3}}` |
| `timestamp OP value` | Transaction effective date (transactions only; requires `timestamp` index). Same operators; RFC3339 (quoted) or raw unix microseconds |
| `insertedAt OP value` / `revertedAt OP value` | Transaction insertion / revert date (transactions only; requires `inserted-at` / `reverted-at` index). Same operators and values as `timestamp` |
| `logId OP value` | Legacy spelling for log ID ranges (logs only); prefer `id`. JSON: `{"$match":{"logId":7}}` |
| `date OP value` | Log date (logs only). Same operators and values as `timestamp` |
| `ledger == value` | Ledger name (logs only) |

**Boolean operators** (precedence: `not` > `and` > `or`):

| Operator | Description |
|----------|-------------|
| `and` | Both conditions must match |
| `or` | At least one condition must match |
| `not` | Negation |
| `(expr)` | Grouping to override precedence |

**Values:**

| Format | Example | Type |
|--------|---------|------|
| Bare word (plain-alphanumeric only) | `premium` | string |
| Quoted string (required for special chars `-`, `:`, `.`, `/`, spaces) | `"hello world"`, `"user:42"` | string |
| Integer | `42`, `-5` | int64 |
| Boolean | `true`, `false` | bool |

**Schema validation:** When a ledger declares a metadata schema (e.g., `account:age:int64`), filter conditions are validated against the declared types at compile time. Type mismatches produce clear error messages (e.g., using a string condition on an `int64` field). Integer conditions on unsigned fields (e.g., `uint64`) are automatically coerced to unsigned conditions. The `exists` condition is always valid regardless of schema type.

**Examples:**

```bash
# Simple metadata match
--filter "metadata[category] == premium"

# Quoted value with spaces
--filter 'metadata[name] == "John Doe"'

# Boolean metadata
--filter "metadata[active] == true"

# Integer metadata
--filter "metadata[age] == 42"

# Integer range (greater than)
--filter "metadata[age] > 18"

# Integer range, inclusive on both ends (preferred over `>= X and <= Y` —
# a single bounded condition compiles to one bounded index scan instead of
# intersecting two unbounded half-range scans)
--filter "metadata[score] between 50 and 100"

# `>= X and <= Y` still works and is auto-coalesced by the planner.
--filter "metadata[score] >= 50 and metadata[score] <= 100"

# Metadata existence
--filter "metadata[category] exists"

# Address prefix
--filter 'address ^= "users:"'

# Exact address
--filter 'address == "users:alice"'

# Source address (transactions only)
--filter 'source ^= "merchants:"'

# Destination address (transactions only)
--filter 'destination == "users:alice"'

# Source AND destination combined
--filter 'source ^= "merchants:" and destination ^= "users:"'

# AND (both must match)
--filter 'metadata[active] == true and address ^= "users:"'

# OR (either must match)
--filter "metadata[category] == premium or metadata[category] == gold"

# NOT
--filter "not metadata[blocked] == true"

# Grouping
--filter '(metadata[a] == x or metadata[b] == y) and address ^= "users:"'

# Has asset (precision 0) — requires account:asset index
--filter "has asset USD"

# Has asset with explicit precision — requires account:asset index
--filter "has asset USD/2"

# Combine has asset with other conditions
--filter 'has asset USD and address ^= "users:"'

# Transaction reference, revert status and id window (transactions only)
--filter 'reference == "order-123"'
--filter 'reverted == false and id > 1000'
--filter 'insertedAt >= "2023-11-14T22:13:20Z"'

# The same reference filter in the structured JSON form
--filter '{"$match":{"reference":"order-123"}}'

# Log ID range (logs only)
--filter 'id between 100 and 200'
```

##### Filter fields by target

The server validates every condition against the query target and rejects a
condition the target does not support (for example `metadata` on logs). The
textual grammar and the JSON DSL cover the same fields under the same names:

| Target | Fields (textual and JSON DSL) |
|--------|-------------------------------|
| accounts (`accounts list`, `accounts aggregate-volumes`) | `metadata[key]`, `address`, `has asset` (JSON: `$exists` on `asset`), `balance[asset,color]` |
| transactions (`transactions list`) | `metadata[key]`, `address`, `source`, `destination`, `reference`, `reverted`, `id`, `timestamp`, `insertedAt`, `revertedAt` |
| logs (`logs list`) | `id`, `date`, `ledger`; legacy `logId` ranges remain accepted |
| audit (`audit list`) | the bare audit fields, see [audit list](#audit-list) |

Only two operators exist in one form alone: an `address ^=` prefix that does
not end in `:` and the audit `idempotency_key ^=` prefix are textual-only (the
JSON DSL has no prefix operator). Range bounds on `id`, `logId` and the date
fields may be `$param` values in both forms (`id >= $from` or
`{"$gte":{"id":{"$param":"from"}}}`), resolved when a prepared query executes.

```bash
# The same transaction filters in both forms
ledgerctl transactions list --ledger my-ledger --filter 'reference == "order-42"'
ledgerctl transactions list --ledger my-ledger --filter '{"$match":{"reference":"order-42"}}'
ledgerctl transactions list --ledger my-ledger --filter 'reverted == true and insertedAt >= "2026-01-01T00:00:00Z"'
ledgerctl transactions list --ledger my-ledger --filter '{"$and":[{"$match":{"reverted":true}},{"$gte":{"insertedAt":"2026-01-01T00:00:00Z"}}]}'
```

`queries create` and `queries update` accept both formats. Transaction amounts
are not filterable.

#### accounts get

Get detailed information about an account including its volumes.

**Aliases:** `g`, `show`, `describe`

```bash
ledgerctl accounts get [address] [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--ledger` | *(required)* | Name of the ledger |
| `--json` | `false` | Output as JSON |
| `--timeout` | `10s` | Request timeout |

**Behavior:**
- If address is not provided, you will be prompted to enter it

**Example:**

```bash
# Get account with explicit ledger
ledgerctl accounts get bank --ledger my-ledger

# Prompt for the address
ledgerctl accounts get --ledger my-ledger
```

#### accounts set-metadata

Set metadata on an account.

**Aliases:** `set-meta`, `sm`

```bash
ledgerctl accounts set-metadata [address] [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--ledger` | *(required)* | Name of the ledger |
| `-m, --metadata` | | Metadata key=value pairs (can be repeated) |
| `--json` | `false` | Output as JSON |
| `--timeout` | `10s` | Request timeout |

**Example:**

```bash
# Set single metadata
ledgerctl accounts set-metadata bank --ledger my-ledger --metadata type=asset

# Set multiple metadata
ledgerctl accounts set-metadata users:alice -m role=admin -m tier=premium --ledger my-ledger

# Interactive mode (will prompt for metadata)
ledgerctl accounts set-metadata bank --ledger my-ledger
```

#### accounts delete-metadata

Delete a metadata key from an account.

**Aliases:** `del-meta`, `dm`, `rm-meta`

```bash
ledgerctl accounts delete-metadata [address] [key] [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--ledger` | *(required)* | Name of the ledger |
| `-y, --yes` | `false` | Skip confirmation prompt |
| `--timeout` | `10s` | Request timeout |

**Example:**

```bash
# Delete metadata key
ledgerctl accounts delete-metadata bank type --ledger my-ledger

# Delete without confirmation
ledgerctl accounts delete-metadata users:alice role -y --ledger my-ledger

# Interactive mode
ledgerctl accounts delete-metadata --ledger my-ledger
```

#### accounts analyze

Analyze all accounts in a ledger and suggest a Chart of Accounts based on discovered address patterns. Useful after a mirror import (v2 to v3) to understand account structure.

**Aliases:** `analyse`

```bash
ledgerctl accounts analyze [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--ledger` | *(required)* | Name of the ledger |
| `--threshold` | `0` | Variable threshold (0 = default 10): max distinct children before classifying as variable |
| `--json` | `false` | Output full response as JSON |
| `--timeout` | `10s` | Request timeout |

**Behavior:**
- Scans all accounts and builds a trie from colon-separated address segments
- Classifies segments as fixed (constant labels) or variable (IDs, numbers)
- Infers regex patterns for variable segments (UUID, numeric, alphanumeric)
- Outputs a suggested Chart of Accounts tree, discovered patterns, and statistics

**Example:**

```bash
# Analyze accounts with rich terminal output
ledgerctl accounts analyze --ledger my-ledger

# Increase variable threshold for ledgers with many fixed sub-accounts
ledgerctl accounts analyze --ledger my-ledger --threshold 20

# Output as JSON (for programmatic consumption)
ledgerctl accounts analyze --ledger my-ledger --json
```

---

### transactions

Manage transactions in a ledger.

**Aliases:** `transaction`, `tx`, `t`

#### transactions list

List transactions in a ledger with pagination.

**Aliases:** `ls`, `l`

```bash
ledgerctl transactions list [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--ledger` | *(required)* | Name of the ledger |
| `--page-size` | `10` | Number of transactions per page |
| `--filter` | | Filter expression (e.g. `"metadata[category] == premium"`) |
| `--reverse` | `false` | Reverse iteration order (oldest first instead of newest first) |
| `--all` | `false` | Fetch all transactions at once (no pagination) |
| `--json` | `false` | Output as JSON |
| `--timeout` | `10s` | Request timeout |

**Behavior:**
- Transactions are displayed **newest first** by default; use `--reverse` for oldest first
- Interactive pagination: press Enter to load the next page, or 'q' to quit
- In JSON mode, only the first page is output (no interactive pagination)

**Example:**

```bash
# List transactions with interactive pagination
ledgerctl transactions list --ledger my-ledger

# Custom page size
ledgerctl transactions list --ledger my-ledger --page-size 20

# Oldest first
ledgerctl transactions list --ledger my-ledger --reverse

# Fetch all transactions at once
ledgerctl transactions list --ledger my-ledger --all

# Output as JSON
ledgerctl transactions list --ledger my-ledger --json
```

#### transactions get

Get detailed information about a transaction.

**Aliases:** `g`, `show`, `describe`

```bash
ledgerctl transactions get [transaction-id] [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--ledger` | *(required)* | Name of the ledger |
| `--json` | `false` | Output as JSON |
| `--timeout` | `10s` | Request timeout |

**Example:**

```bash
# Get transaction by ID
ledgerctl transactions get 42 --ledger my-ledger

# Interactive mode
ledgerctl transactions get --ledger my-ledger

# JSON output
ledgerctl transactions get 42 --ledger my-ledger --json
```

#### transactions create

Create a new transaction.

**Aliases:** `new`, `add`

```bash
ledgerctl transactions create [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--ledger` | *(required)* | Name of the ledger |
| `--posting` | | Posting in format: `source,destination,amount,asset[,color]` (can be repeated) |
| `--reference` | | Transaction reference |
| `--idempotency-key` | | Optional batch key for retries and audit lookup |
| `--metadata` | | Metadata key=value pairs |
| `--force` | `false` | Bypass balance checks (allow accounts to go negative) |
| `--json` | `false` | Output as JSON |
| `--timeout` | `10s` | Request timeout |

Posting flag amounts must be decimal integers between `0` and `2^256 - 1`
(inclusive). Interactive amounts must be positive and obey the same upper
bound. Negative and overflowing amounts return a validation error before any
Apply RPC; accepted amounts retain their exact value, including uint256 maximum.

**Creating transactions with postings:**

```bash
# Single posting
ledgerctl transactions create --ledger my-ledger --posting "world,bank,1000,USD"

# Multiple postings
ledgerctl transactions create --ledger my-ledger \
  --posting "world,bank,1000,USD" \
  --posting "bank,user,500,USD"

# With reference and metadata
ledgerctl transactions create --ledger my-ledger \
  --posting "world,bank,1000,USD" \
  --reference "order-123" \
  --metadata type=deposit --metadata source=api

# Force transaction (bypass balance check, allow negative balance)
ledgerctl transactions create --ledger my-ledger \
  --posting "empty-account,destination,1000,USD" \
  --force

# Colored postings (segregated balances per (account, asset, color)).
# Color must match ^[A-Z]*$. An empty/missing color is the uncolored bucket
# and is itself segregated from every colored bucket.
ledgerctl transactions create --ledger my-ledger \
  --posting "world,treasury,1000,USD/2,GRANTS"

# Mixed colored and uncolored postings in a single transaction
ledgerctl transactions create --ledger my-ledger \
  --posting "world,treasury,500,USD/2" \
  --posting "world,treasury,500,USD/2,OPS"
```

**Inspecting colored balances:**

`ledgerctl accounts get` lists one row per `(asset, color)` tuple. To sum
every colored bucket of the same asset into a single uncolored entry, pass
`?collapseColors=true` on the HTTP endpoint (the CLI surfaces the raw,
segregated view by design).

**Interactive mode:**

Run `ledgerctl transactions create --ledger my-ledger` without postings to enter them interactively.

**Migration:** `transactions create --script` and `--var` were removed. Use
`numscripts execute --file` to run a Numscript (see below).

#### transactions revert

Revert a transaction by creating a counter-transaction that reverses all postings.

**Aliases:** `undo`, `reverse`

```bash
ledgerctl transactions revert [transaction-id] [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--ledger` | *(required)* | Name of the ledger |
| `--force` | `false` | Force revert even if funds have been spent |
| `--idempotency-key` | | Batch key recorded in the audit entry; reuse it when retrying |
| `--at-effective-date` | `false` | Use the original transaction timestamp for the revert |
| `--metadata` | | Metadata for the revert transaction (key=value) |
| `-y, --yes` | `false` | Skip confirmation prompt |
| `--json` | `false` | Output as JSON |
| `--timeout` | `10s` | Request timeout |

**Behavior:**
- Creates a new transaction that reverses all postings from the original
- By default, prompts for confirmation before reverting
- Use `-y` or `--yes` to skip the confirmation prompt
- Use `--force` to revert even if funds have already been spent from receiving accounts

**Example:**

```bash
# Revert a transaction (will prompt for confirmation)
ledgerctl transactions revert 42 --ledger my-ledger

# Force revert even if funds have been spent
ledgerctl transactions revert 42 --ledger my-ledger --force

# Revert at the original transaction timestamp
ledgerctl transactions revert 42 --ledger my-ledger --at-effective-date

# Skip confirmation prompt
ledgerctl transactions revert 42 --ledger my-ledger -y

# Add metadata to the revert transaction
ledgerctl transactions revert 42 --ledger my-ledger \
  --metadata reason="customer refund" \
  --metadata ticket="refund-review"

# Interactive mode (will prompt for transaction ID)
ledgerctl transactions revert --ledger my-ledger
```

#### transactions set-metadata

Set metadata on a transaction.

**Aliases:** `set-meta`, `sm`

```bash
ledgerctl transactions set-metadata [transaction-id] [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--ledger` | *(required)* | Name of the ledger |
| `-m, --metadata` | | Metadata key=value pairs (can be repeated) |
| `--idempotency-key` | | Optional batch key for retries and audit lookup |
| `--json` | `false` | Output as JSON |
| `--timeout` | `10s` | Request timeout |

**Example:**

```bash
# Set single metadata
ledgerctl transactions set-metadata 42 --ledger my-ledger --metadata status=processed

# Set multiple metadata
ledgerctl tx sm 42 -m reason="refund" -m ticket=refund-review --ledger my-ledger

# Interactive mode (will prompt for metadata)
ledgerctl transactions set-metadata 42 --ledger my-ledger
```

#### transactions delete-metadata

Delete a metadata key from a transaction.

**Aliases:** `del-meta`, `dm`, `rm-meta`

```bash
ledgerctl transactions delete-metadata [transaction-id] [key] [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--ledger` | *(required)* | Name of the ledger |
| `-y, --yes` | `false` | Skip confirmation prompt |
| `--timeout` | `10s` | Request timeout |

**Example:**

```bash
# Delete metadata key
ledgerctl transactions delete-metadata 42 status --ledger my-ledger

# Delete without confirmation
ledgerctl tx dm 42 reason -y --ledger my-ledger

# Interactive mode
ledgerctl transactions delete-metadata --ledger my-ledger
```

#### transactions analyze

Analyze all transactions in a ledger and discover flow patterns by normalizing account addresses. Shows statistics per flow type including temporal distribution and volume metrics.

**Aliases:** `analyse`

```bash
ledgerctl transactions analyze [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--ledger` | *(required)* | Name of the ledger |
| `--threshold` | `0` | Variable threshold (0 = default 10): max distinct children before classifying as variable |
| `--json` | `false` | Output as JSON |
| `--timeout` | `10s` | Request timeout |

**Example:**

```bash
# Analyze transactions with rich terminal output
ledgerctl transactions analyze --ledger my-ledger

# Increase variable threshold
ledgerctl transactions analyze --ledger my-ledger --threshold 20

# Output as JSON (for programmatic consumption)
ledgerctl transactions analyze --ledger my-ledger --json
```

---

### account-types

Manage account types (pattern-based account validation).

Account types define address structure. They do not
populate default metadata; set it explicitly with Numscript `set_account_meta`
or the transaction's `accountMetadata`. Those writes are explicit business
operations, not automatic first-use initialization.

**Aliases:** `at`, `types`

#### account-types add

Add a new account type to a ledger.

```bash
ledgerctl account-types add <name> <pattern> --ledger <ledger>
```

**Arguments:**
- `name` — Unique name for the account type (e.g., `user-checking`)
- `pattern` — Address pattern with optional variables (e.g., `users:{id}:checking`)

**Flags:**
| Flag | Default | Description |
|------|---------|-------------|
| `--ledger` | *(required)* | Name of the ledger |
**Pattern syntax:**
- Fixed segments: `users`, `bank`, `checking`
- Variable segments: `{id}`, `{name}`
- Regex-constrained: `{iban:^[A-Z]{2}[0-9]{14}$}`

**Example:**
```bash
ledgerctl at add user-checking "users:{id}:checking" --ledger my-ledger
ledgerctl at add bank-main "banks:{iban:^[A-Z]{2}[0-9]{14}$}:main" --ledger my-ledger
```

#### account-types list

List all account types for a ledger.

```bash
ledgerctl account-types list --ledger <ledger>
```

**Example:**
```bash
ledgerctl at ls --ledger my-ledger
```

#### account-types get

Get details of a specific account type.

```bash
ledgerctl account-types get <name> --ledger <ledger>
```

Shows name and pattern.

#### account-types remove

Remove an account type from a ledger.

```bash
ledgerctl account-types remove <name> --ledger <ledger>
```

**Aliases:** `rm`, `delete`

#### account-types set-default-enforcement

Set the default enforcement mode for account types on a ledger.

```bash
ledgerctl account-types set-default-enforcement [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--ledger` | *(required)* | Name of the ledger |
| `--mode` | | Enforcement mode: `STRICT` (reject untyped accounts) or `AUDIT` (accept untyped accounts without reporting them) |

**Example:**

```bash
# Set strict enforcement
ledgerctl account-types set-default-enforcement --ledger my-ledger --mode STRICT

# Set audit-only enforcement
ledgerctl account-types set-default-enforcement --ledger my-ledger --mode AUDIT
```

---

### Adopting strict account validation

Configure account types while the ledger uses `AUDIT`, validate the addresses
your clients produce outside Ledger, update non-conforming clients, then use
`account-types set-default-enforcement --mode STRICT`. `AUDIT` accepts unmatched
addresses silently: it emits no violation report to drive that validation.
`world` remains allowed, and a ledger with no account types does not enforce
pattern matching. Configuration changes apply to subsequent processing; they
do not scan and certify every existing account. The current ledger
configuration determines validation, rather than a chart version selected by
each request. Account-type changes are retained in the audit/log history.

### accounts aggregate-volumes

Aggregate volumes for accounts matching a filter, grouped by asset.

**Aliases:** `agg`

```bash
ledgerctl accounts aggregate-volumes [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--ledger` | *(required)* | Name of the ledger |
| `--prefix` | | Filter accounts by address prefix |
| `--filter` | | Filter expression (same DSL as account list) |
| `--checkpoint-id` | `0` | Query checkpoint ID (0 = live data) |
| `--analyze` | `false` | Display the query profile: server-side phase timing (prepare/execute/barrier/deliver) plus iterator stats |
| `--json` | `false` | Output as JSON |
| `--timeout` | `10s` | Request timeout |

**Example:**

```bash
# Aggregate volumes for all accounts in a ledger
ledgerctl accounts aggregate-volumes --ledger my-ledger

# Aggregate volumes for accounts matching a prefix
ledgerctl accounts aggregate-volumes --ledger my-ledger --prefix users:

# Aggregate with filter
ledgerctl accounts aggregate-volumes --ledger my-ledger --filter "metadata[category] == premium"

# Sum same-currency rows across precisions and show whole units (display only)
ledgerctl accounts aggregate-volumes --ledger my-ledger --rescale

# Output as JSON (raw integer amounts and full CUR/precision assets; --rescale ignored)
ledgerctl accounts aggregate-volumes --ledger my-ledger --json
```

**Behavior:**
- With the global `--rescale` flag, same-currency rows that differ only in precision are merged server-side (`use_max_precision`) and re-expressed at the requested scale in the table (see [Amount Rescaling](#amount-rescaling))
- Structured output (`--json`/`--yaml`) is never rescaled or merged: it returns the raw per-precision volumes with integer amounts

---

### version

Print version information and the local service protocol revision for `ledgerctl`
without contacting a server. Release builds report the real version (injected at
link time via goreleaser ldflags into `internal/pkg/version`); a binary built
without ldflags reports `dev` but still reports its compiled protocol revision.

```bash
ledgerctl version
```

The **server** exposes the same build metadata over two unauthenticated channels:

- **HTTP** — `GET /_info` returns flat JSON (no `data` envelope): `{"version":"…","commit":"…","buildDate":"…","goVersion":"…","protocolVersion":"40"}`.
- **gRPC** — the `Discovery` RPC's `DiscoveryResponse` carries a `ServerInfo` message with the same information, including `protocol_version`.

This is useful for monitoring deployed nodes and spotting version skew across a cluster (the per-node `version` is also surfaced on each `NodeInfo` in `GetClusterState`).

---

### store dump

Decoded output includes stored log and audit records. Use the live log and
audit commands for their public API projections.


Offline dump of the Pebble store contents. This is a diagnostic tool that reads the store directly without starting a server.

```bash
ledgerctl store dump <data-dir> [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--prefix` | | Only dump keys with this physical hex prefix (e.g. `0900000000000000000401` for default-bucket logs or `09000000000000000001` for its attributes) |
| `--limit` | `0` | Maximum number of entries to print (0 = unlimited) |
| `--raw` | `false` | Print raw hex values instead of decoded output; the audit key remains redacted |

The audit key is redacted in both modes. Use a full backup to transfer it for restore.

**Example:**

```bash
# Dump all keys
ledgerctl store dump /path/to/data

# Dump logs from the default bucket
ledgerctl store dump /path/to/data --prefix 0900000000000000000401

# Dump first 100 entries
ledgerctl store dump /path/to/data --limit 100

# Raw output (for scripting)
ledgerctl store dump /path/to/data --raw
```

---

### store

Storage operations.

**Aliases:** `s`

#### store primary metrics

Get metrics from the primary Pebble storage engine.

Both store-metrics commands accept `--node-id` through `18446744073709551615`;
negative, malformed and overflowing values reject before dialing. For IDs above
`4294967295`, upgrade the CLI and every server on the forwarding path first:
older servers truncate request IDs. See the
[rollout limitation](../technical/architecture/subsystems/api/protocol-compatibility.md#cluster-node-id-width).

**Aliases:** `store p m`

```bash
ledgerctl store primary metrics [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--json` | `false` | Output as JSON |
| `--timeout` | `10s` | Request timeout |
| `--node-id` | `0` | Unsigned 64-bit target node ID (0 = local node) |

**Example:**

```bash
# Display formatted metrics
ledgerctl store primary metrics

# Output as JSON
ledgerctl store primary metrics --json

# Query a specific node
ledgerctl store primary metrics --node-id 2
```

#### store secondary metrics

Get metrics from the secondary (read index) Pebble store.

```bash
ledgerctl store secondary metrics [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--json` | `false` | Output as JSON |
| `--timeout` | `10s` | Request timeout |
| `--node-id` | `0` | Unsigned 64-bit target node ID (0 = local node) |

**Example:**

```bash
# Display formatted metrics
ledgerctl store secondary metrics

# Output as JSON
ledgerctl store secondary metrics --json

# Query a specific node
ledgerctl store secondary metrics --node-id 3
```

#### store check

Requires the [experimental store checker](correctness.md#enable-the-experimental-store-checker)
on the target node. A disabled node returns gRPC `FailedPrecondition`.

Verify store integrity by checking the hash chain and derived data consistency.

**Aliases:** `c`, `verify`

```bash
ledgerctl store check [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--json` | `false` | Output as JSON |
| `--timeout` | `50s` | Request timeout |

**Behavior:**
- Verifies the audit hash chain using each entry's recorded hash algorithm
- Replays audited orders to verify their business outcomes and system-log projections, then derives expected state
- Compares expected state against stored volumes, metadata, and other checker-covered projections
- Streams progress and errors in real-time
- Exits non-zero when integrity errors are found so it can gate scripts (structured `--json`/`--yaml` output instead reports `valid: false` and exits zero)

**Checks performed:**
- **SEQUENCE_GAP**: Missing log entries in the sequence
- **HASH_MISMATCH**: Audit entry hash does not match the expected hash chain value
- **VOLUME_MISMATCH**: Stored volume (input/output) does not match expected value from log replay
- **METADATA_MISMATCH**: Stored account metadata does not match expected value from log replay

**Example:**

```bash
# Check store integrity
ledgerctl store check

# Output as JSON (for scripting)
ledgerctl store check --json
```

#### store primary compact

Trigger a synchronous compaction of the primary Pebble store. Useful after bulk deletes or before taking a backup.

**Aliases:** `store p gc`

```bash
ledgerctl store primary compact [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--json` | `false` | Output as JSON |
| `--timeout` | `50s` | Request timeout |

**Behavior:**
- Runs a prefix-by-prefix compaction on the connected node (node-local, not forwarded to leader)
- Blocks until all prefixes are compacted
- Returns the wall-clock duration of the compaction

**Example:**

```bash
# Compact the primary store
ledgerctl store primary compact

# Output as JSON (for scripting)
ledgerctl store primary compact --json

# Short form
ledgerctl s p gc
```

#### store secondary compact

Trigger an online compaction of the secondary (read index) Pebble store.

```bash
ledgerctl store secondary compact [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--json` | `false` | Output as JSON |
| `--timeout` | `50s` | Request timeout |

**Behavior:**
- Compacts the read index Pebble store on the connected node
- Returns the wall-clock duration and size before/after

**Example:**

```bash
# Compact the secondary store
ledgerctl store secondary compact

# Output as JSON (for scripting)
ledgerctl store secondary compact --json
```

#### store backup

Back up the primary Pebble store and the selected executor’s read index to S3 or Azure Blob Storage. The request is forwarded to the cluster leader, which coordinates the Raft backup job. With server-side node affinity enabled, a follower may prepare both checkpoints for S3 or Azure; local SST file numbers remain node-specific.

`store backup` accepts static S3 credentials
through `S3_ACCESS_KEY_ID` and `S3_SECRET_ACCESS_KEY`, the existing environment
aliases of their storage flags. Explicit flags take precedence. Kubernetes
backup Jobs populate these variables from Secret references so S3 credential
values do not enter their command text or process arguments. With neither input,
the Ledger server uses its default AWS credential chain.

**Aliases:** `bk`

```bash
ledgerctl store backup [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--driver` | `s3` | Storage driver: `s3` or `azure` |
| `--bucket-id` | cluster-id | Namespace prefix for backup files |
| `--s3-bucket` | | S3 bucket name (required when `driver=s3`) |
| `--s3-region` | | AWS region for S3 bucket |
| `--s3-endpoint` | | Custom S3 endpoint (for MinIO) |
| `--s3-access-key-id` | | Static AWS access key ID (default: use default credential chain) |
| `--s3-secret-access-key` | | Static AWS secret access key (default: use default credential chain) |
| `--azure-account-name` | | Azure storage account name (required when `driver=azure`) |
| `--azure-account-key` | | Azure storage account key (omit to use `DefaultAzureCredential`) |
| `--azure-container` | | Azure Blob Storage container name (required when `driver=azure`) |
| `--azure-endpoint` | | Custom Azure endpoint (for Azurite) |
| `--timeout` | `100s` | CLI wait timeout for Start or `--sync` polling |
| `--sync` | `false` | Poll backup status until completion |

**Behavior:**
- Checkpoints the read index before the primary on the selected executor
- Flushes Pebble memtables and includes every checkpoint file, including Pebble WAL files if present
- Reuses content-addressed objects already present and uploads missing files
- Publishes the new manifest. S3 and Azure keep objects that the new manifest
  no longer references
- By default, returns the backup ID (the Raft Start applied index) as soon as
  Start is committed. The backup continues if the CLI disconnects.
- `--sync` polls status and returns the completed backup result, including
  `lastLogSequence`, `lastAuditSequence`, and `lastAppliedIndex`. The timeout
  bounds CLI waiting, not the server-side backup lifetime.

**Example:**

```bash
# Full backup to S3
ledgerctl store backup --driver s3 --s3-bucket my-bucket --s3-region us-east-1

# Full backup to MinIO
ledgerctl store backup --driver s3 --s3-bucket my-bucket --s3-endpoint http://minio:9000

# Full backup to Azure Blob Storage
ledgerctl store backup --driver azure --azure-account-name myaccount --azure-account-key <key> --azure-container backups

# Short form
ledgerctl s bk --driver s3 --s3-bucket my-bucket
```

For periodic backups that must observe completion, schedule
`ledgerctl store backup --sync` at the desired
frequency. Each run publishes a complete checkpoint and reuses unchanged
content-addressed objects.

For operator-managed backups, `kubectl ledger backup trigger [backup-name]`
creates a checkpoint `BackupRun`. The former `--type` flag is removed; set
`Backup.spec.schedule` to one cron string for scheduled checkpoints.


---

### store bootstrap

Build a data directory from a backup without starting a server. This is a purely offline operation useful for scripted disaster recovery or bootstrapping from backups. Supports S3 (default) and Azure Blob Storage backends.

New data and checkpoint directories grant access to the owner and group only.
If a different user runs the server, grant that user access to the restored directory.

```bash
ledgerctl store bootstrap --driver s3 --s3-bucket <bucket> --data-dir /path/to/data [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--driver` | `s3` | Storage driver: `s3` or `azure` |
| `--s3-bucket` | | S3 bucket containing the backup (required when `driver=s3`) |
| `--s3-region` | | AWS region for S3 bucket |
| `--s3-endpoint` | | Custom S3 endpoint (for MinIO) |
| `--s3-access-key-id` | | Static AWS access key ID (default: use default credential chain) |
| `--s3-secret-access-key` | | Static AWS secret access key (default: use default credential chain) |
| `--azure-account-name` | | Azure storage account name (required when `driver=azure`) |
| `--azure-account-key` | | Azure storage account key (omit to use `DefaultAzureCredential`) |
| `--azure-container` | | Azure Blob Storage container name (required when `driver=azure`) |
| `--azure-endpoint` | | Custom Azure endpoint (for Azurite) |
| `--bucket-id` | `default` | Source namespace prefix for backup files; set it explicitly when the backup used another cluster ID |
| `--data-dir` | | Target data directory (required, must be fresh) |
| `--rebuild-read-index` | `false` | Ignore the index inventory and rebuild from primary history on startup |
| `--max-manifest-bytes` | `33554432` (32 MiB) | Raise the byte limit for a trusted oversized backup |
| `-y, --yes` | `false` | Skip confirmation prompt |

**Behavior:**

1. Rejects a `RESTORED` marker, live database or incompatible checkpoint layout; reclaims a lone unmarked `checkpoints/0` left by interrupted finalization.
2. Creates or opens the selected data directory, rejects a symlink or non-directory at `restore-staging/`, removes any old real staging directory through the data-directory root, then creates a fresh staging directory. Downloads checkpoint files sequentially through rooted filesystem operations. Rejects non-local manifest filenames and symlink escapes. Each filename is checked before its parent directories are created or its object is read; file size and sha256 verification still apply.
3. Rejects manifests with legacy exports or cluster-policy overrides; the checkpoint already contains the complete persisted state
4. Opens the staging as a read-only Pebble database, requires a readable source persisted config with storage schema 5, and displays a preview (ledger count, timestamps). Earlier signing schemas are rejected before preparation; this does not verify business integrity
5. Prompts for confirmation (unless `--yes`)
6. Stages and verifies the matching read index when available. Clears source cluster identity, backup jobs and cache; drops persisted Bloom blocks; and writes the checkpoint's applied index as the destination genesis boundary (fallback 1 for a genesis checkpoint). Retained cluster governance state and bucket attributes remain intact. Normal startup initializes fresh membership in the destination WAL
7. Hard-links staging to `checkpoints/0`, writes `RESTORED` marker
8. Removes primary staging and retains the prepared read index for startup

Every attempt resets staging before downloading the checkpoint. This command
requires exclusive offline use of the target directory. Reset failure aborts
before publication and may leave old staging partly removed or absent.
Download root handles close before preview. Download failures
or confirmation EOF may leave partial or fully downloaded checkpoint staging;
the next attempt discards it so stale files cannot mix with the current
checkpoint. A successful finalization places the checkpoint before
writing the `RESTORED` commit marker, then removes primary staging. A marked restore
cannot be overwritten by retrying this command.

After bootstrap, start the server with `--bootstrap` and a fresh
`--read-index-dir` (default `<data-dir>/read-indexes`). The first boot installs
the prepared read index. See [read availability after restore](backup-restore.md#read-availability-after-restore).

If required, keep client traffic blocked and [enable the experimental checker](correctness.md#enable-the-experimental-store-checker) before running `ledgerctl store check` against
the normally started server before opening traffic. This check can use
substantial memory on large stores.

**Example:**

```bash
# Interactive (S3)
ledgerctl store bootstrap --driver s3 --s3-bucket my-bucket --s3-region us-east-1 --data-dir ./fresh-data

# Non-interactive (scripted)
ledgerctl store bootstrap --driver s3 --s3-bucket my-bucket --data-dir ./fresh-data --yes

# With MinIO
ledgerctl store bootstrap --driver s3 --s3-bucket my-bucket --s3-endpoint http://minio:9000 --data-dir ./fresh-data --yes

# From Azure Blob Storage
ledgerctl store bootstrap --driver azure --azure-account-name myaccount --azure-account-key <key> --azure-container backups --data-dir ./fresh-data --yes
```

---

### store rebuild-read-index

Use this offline command only after finalization and before Raft bootstrap.
Stop the server and supply its data and WAL directories. The command keeps
the finalized primary, replaces the staged read index with an empty generation,
and leaves the external index volume alone. Restart with a fresh writable
read-index directory. See [recovery steps](backup-restore.md#recover-without-the-read-index).

```bash
ledgerctl store rebuild-read-index --data-dir ./data --wal-dir ./wal
```

### store rebuild-audit-index

Rebuild the Pebble audit secondary index from the Audit zone. This is a purely offline operation — no server needed. Use this after corruption or a restore when the audit index is missing or out of date.

```bash
ledgerctl store rebuild-audit-index --data-dir /path/to/data [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--data-dir` | | Pebble data directory (required) |
| `--read-index-dir` | | Read index output directory (default: `<data-dir>/read-indexes/`) |
| `--audit-index-batch-size` | `1000` | Audit entries per Pebble batch commit (0 = default 1000) |

**Behavior:**

1. Opens the Pebble data directory in read-only mode
2. Opens or creates the Pebble read index database
3. Drops the existing audit secondary rows and rebuilds the fields declared in the primary registry
4. Flushes the rebuilt peer store before reporting success; a flush failure is returned as an error

**Example:**

```bash
# Rebuild with default read index location
ledgerctl store rebuild-audit-index --data-dir ./data

# Rebuild to a custom read index directory with a larger batch size
ledgerctl store rebuild-audit-index --data-dir ./data --read-index-dir ./custom-indexes --audit-index-batch-size 5000
```

---

### audit

View the replicated audit log. It captures committed business outcomes (successes and definitive failures) processed by the FSM. Retryable technical interruptions produce no audit entry.

**Aliases:** `a`

#### audit list

A new bucket has no secondary audit indexes. Use `ledgerctl indexes create
--type audit:timestamp` to enable a field, `ledgerctl indexes list --bucket`
to see its local build status, and `ledgerctl indexes drop --type
audit:timestamp` to remove it. Filters on missing fields return `INDEX_NOT_FOUND`.
Index creation returns before backfill completes. Until the field is ready,
its filters return `INDEX_BUILDING`. Unfiltered and sequence-only reads use
the primary audit. See the [audit index contract](../technical/architecture/subsystems/indexer/audit-indexes.md).

List audit log entries via gRPC streaming.

**Aliases:** `ls`, `l`

```bash
ledgerctl audit list [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--expand` | `false` | Show order positions and log sequences for each entry |
Each entry's header line ends with its batch signing key (`signing-key=<keyId>`)
or `unsigned`. With `--expand`, that marker moves to a line above the orders,
together with the batch `idempotency=<key>` when one is set.

Audit has **no dedicated filter flags** — there is no `--failures-only` and no
`--ledger`. Selecting failures or scoping to a ledger is done through the generic
`--filter` (e.g. `--filter 'outcome == failure'`,
`--filter 'ledger == main'`), exactly like every other list command.

Also honors the full [Shared Flag Contract](#shared-flag-contract) (`--page-size`, `--cursor`, `--reverse`, `--filter`, `--checkpoint-id`, `--json`, `--yaml`, `--timeout`).

**Audit filter grammar (`--filter`):** the audit trail is queried through its
secondary index, so `--filter` accepts bare `<field> <op> <value>` conditions
combined with `and` / `or`. The field names are written without any prefix and
are resolved against the audit query target. On this target, `timestamp`
means the audit-entry timestamp and `ledger` matches the ledgers referenced
by its orders; on other targets those names retain their target-specific
meanings. The audit fields and supported operators are:

| Field | Type | Operators | Notes |
|-------|------|-----------|-------|
| `seq` | uint | `==`, `>`, `>=`, `<`, `<=`, `between` | Audit sequence (served by an audit-zone key-range bound). |
| `proposal_id` | uint | `==`, `>`, `>=`, `<`, `<=`, `between` | |
| `timestamp` | datetime | `==`, `>`, `>=`, `<`, `<=`, `between` | RFC3339 (quoted, e.g. `"2023-11-14T22:13:20Z"`) or raw unix **microseconds**. |
| `log_seq` | uint | `==`, `>`, `>=`, `<`, `<=`, `between` | Match-any over the entry's item log sequences. |
| `outcome` | string | `==`, `in` | `success` or `failure`. |
| `ledger` | string | `==`, `in` | Match-any over the entry's ledgers. |
| `caller_subject` | string | `==`, `in` | Auth subject on the caller snapshot. |
| `order_type` | string | `==`, `in` | Order kind token (e.g. `create_transaction`, `revert_transaction`, `save_numscript`); match-any over the entry's items. |
| `idempotency_key` | string | `==`, `^=`, `in` | Batch idempotency key. Prefix matching is index-backed (textual form only); a reused key returns every historical audit entry. |
| | | | Bare alphanumeric values are accepted unquoted; values with `-`, `:`, spaces or other non-identifier characters must be single- or double-quoted. Keys containing both `"` and `'` cannot be expressed in the textual DSL: use the structured JSON form for exact and `in` lookups (`--filter '{"$match":{"idempotency_key":"…"}}'`, an `$or` of such leaves), and the gRPC API directly (`AuditCondition.string_prefix`) for prefix lookups. |

The structured JSON form uses the same bare field names, resolved against the
audit target the same way: `--filter '{"$match":{"outcome":"failure"}}'`,
`--filter '{"$and":[{"$gte":{"seq":1000}},{"$lte":{"seq":2000}}]}'`. It takes no
`$param` values and has no prefix operator.

Unsupported conditions are rejected with `InvalidArgument` rather than silently
ignored: `not`, `!=` (both need a complement the index cannot serve), and any
non-audit condition (`metadata[...]`, `address`, `source`, …). This keeps audit
reads first-class with every other list endpoint while never degrading to a
full-chain scan.

> **Consistency note.** A filter containing an indexed audit condition (for
> example `ledger` or `outcome`) waits for the local audit projection to certify
> the fixed main-store snapshot horizon before compiling the filter. Matching
> `AuditEntry` values are loaded from that same main snapshot. An unfiltered
> read, or a filter made only of `seq` bounds, scans the audit zone directly and
> does not wait for the audit projection.
>
> **Checkpoint reads.** Checkpoint creation waits for every promised projection,
> including the audit fields declared in the primary checkpoint. The frozen
> read store certifies those fields before publishing readiness. A caller can
> cancel or set a deadline on the wait.

**Behavior:**
- Streams audit entries from the server, oldest first by default / chronological (`--reverse` for newest first)
- Each entry shows: sequence number, timestamp, proposal ID, and outcome (OK/FAIL)
- By default, shows the order count summary; use `--expand` to show order positions and log sequences
- With `--expand`, lists each public order summary's position and committed log sequence. Original order types, payloads, and signatures are not exposed by the public audit view
- After the page, the command prints the [page hints](#page-tokens): `Previous page — go back with --cursor <token>` when an earlier page exists and `More results available — resume with --cursor <token>` when a later one does

**Example:**

```bash
# List audit entries (oldest first, chronological)
ledgerctl audit list

# Newest first
ledgerctl audit list --reverse

# Show only failures (via the generic filter — no dedicated flag)
ledgerctl audit list --filter 'outcome == failure'

# Scope to a ledger (via the generic filter — no dedicated flag)
ledgerctl audit list --filter 'ledger == "my-ledger"'

# Combine outcome and ledger
ledgerctl audit list --filter 'outcome == failure and ledger == main'

# Filter by order type
ledgerctl audit list --filter 'order_type in (create_transaction, revert_transaction)'

# Find every historical use of one idempotency-key namespace
ledgerctl audit list --filter 'idempotency_key ^= "import-2026-"'

# Sequence range
ledgerctl audit list --filter 'seq between 1000 and 2000'

# Read from a query checkpoint instead of the live store
ledgerctl audit list --checkpoint-id 7

# Next or previous page, with a token printed by the previous call
ledgerctl audit list --page-size 20 --cursor <token>

# Expand orders within entries
ledgerctl audit list --expand

# Output as JSON
ledgerctl audit list --json
```

**Sample output:**

```
  #1      2025-01-01T00:00:00Z  proposal=1    OK  logs=[1]  unsigned
    └─ 1 orders
  #2      2025-01-01T00:00:01Z  proposal=2    OK  logs=[2]  signing-key=admin-key
    └─ 1 orders
  #3      2025-01-01T00:00:02Z  proposal=3    FAIL  [INSUFFICIENT_FUNDS] ...  signing-key=admin-key
    └─ 1 orders
```

With `--expand`:

```
  #2      2025-01-01T00:00:01Z  proposal=2    OK  logs=[2]
    signing-key=admin-key  idempotency=ik-1
    └─ [0] log=2
```

#### audit get

Get a single audit entry by its sequence number.

```bash
ledgerctl audit get <sequence> [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--json` | `false` | Output as JSON |
| `--timeout` | `10s` | Request timeout |

**Behavior:**
- Retrieves a single audit entry by sequence number
- Displays the same tree format as `audit list --expand` for the single entry, including the batch `signing-key=<keyId>` / `unsigned` line and the `idempotency=<key>` when set
- Returns an error if the entry does not exist

**Example:**

```bash
# Get audit entry #5
ledgerctl audit get 5

# Get as JSON
ledgerctl audit get 5 --json
```

---

### logs

View system logs: the ordered projections of successful business and governance operations, including ledger creation/deletion, transactions, metadata, and signing keys. Failed business outcomes are recorded in the separate audit trail. Technical Raft updates do not all produce system logs.

`logs list` and `logs get` use the public JSON codec for `--json`, `--yaml`,
and `--result-file`. Within each system log's `payload.apply.log`, `type`
uniquely identifies the ledger-log variant and `data` contains its payload
directly. For example, read a created transaction at
`payload.apply.log.data.transaction`; metadata targets use `targetType` and
`targetId`. This is the same
[ledger-log JSON contract](../technical/architecture/subsystems/api/http-api.md#ledger-log-json-output)
as HTTP responses and JSON events. The transport remains gRPC and the enclosing
system-log fields remain present in structured output.

**Aliases:** `log`

#### logs list

List system log entries via gRPC streaming.

**Aliases:** `ls`, `l`

```bash
ledgerctl logs list [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--ledger` | *(required)* | Name of the ledger |
| `--expand` | `false` | Expand details within each log entry |

Also honors the [Shared Flag Contract](#shared-flag-contract) (`--page-size`, `--cursor`, `--reverse`, `--filter`, `--checkpoint-id`, `--json`, `--yaml`, `--timeout`).

**Behavior:**
- Streams system log entries for a specific ledger from the server, oldest first (ascending ledger-local log id); `--reverse` lists newest first
- Each entry shows: sequence number, log type, ledger name, and details
- The `--ledger` flag is required
- After the page, the command prints the [page hints](#page-tokens): `Previous page — go back with --cursor <token>` when an earlier page exists and `More results available — resume with --cursor <token>` when a later one does

**Example:**

```bash
# List logs for a ledger
ledgerctl logs list --ledger my-ledger

# Newest first
ledgerctl logs list --ledger my-ledger --reverse

# Next or previous page, with a token printed by the previous call
ledgerctl logs list --ledger my-ledger --page-size 20 --cursor <token>

# Filter by date and log ID (textual grammar or JSON DSL). Logs accept only
# id, date and ledger conditions (with logId as a legacy range spelling); metadata, address, source and
# destination conditions are rejected on logs.
ledgerctl logs list --ledger my-ledger --filter 'date >= "2026-01-01T00:00:00Z"'
ledgerctl logs list --ledger my-ledger --filter 'id >= 100'

# The same log ID range in the JSON DSL
ledgerctl logs list --ledger my-ledger --filter '{"$gte":{"id":100}}'

# Output as JSON
ledgerctl logs list --ledger my-ledger --json
```

#### logs get

Get a single system log entry by sequence number.

```bash
ledgerctl logs get <sequence> [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--json` | `false` | Output as JSON |
| `--timeout` | `10s` | Request timeout |

**Example:**

```bash
# Get log #42
ledgerctl logs get 42

# Get log as JSON
ledgerctl logs get 42 --json
```

---

### cluster

Manage and inspect the Raft cluster.

**Aliases:** `cl`

#### cluster status

`--node-id` accepts unsigned 64-bit IDs; zero routes to the leader. Node lists,
leader/local IDs and peer details preserve the full identity. In JSON/YAML
output, protobuf uint64 identity fields are decimal JSON numbers.

Display the current state of the Raft cluster, including node information and replication status.

**Aliases:** `st`

```bash
ledgerctl cluster status [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--node-id` | `0` | Query specific node by ID (0 = route to leader) |
| `--timeout` | `10s` | Request timeout |

**Behavior:**
- By default (`--node-id=0`), the request is automatically routed to the cluster leader
- Specify `--node-id` to query a specific node's state
- Displays cluster overview, Raft status, node list, and replication progress (if leader)

**Example:**

```bash
# Get cluster status from leader (default)
ledgerctl cluster status

# Get status from specific node (e.g., node 1)
ledgerctl cluster status --node-id 1

# Get status from node 2
ledgerctl cluster status --node-id 2
```

**Output sections:**
- **Cluster Overview**: State, local node ID, leader ID, total nodes
- **Raft Status**: Term, applied index, commit index, last index
- **Cluster Nodes**: List of all nodes with ID, address, suffrage, and status
- **Replication Progress**: Replication status for each follower (only shown when querying leader)

The operator uses three hidden transport commands: `cluster begin-drain <epoch>
--json` calls the authenticated Raft cutoff RPC, `cluster end-drain <epoch>
--json` releases the same epoch through Raft after a canceled shutdown, and
`cluster drain-status --json` reads the current Pod's local cursor. A status
response certifies durability only when its active drain index, or its last
release index when there is no active drain, is nonzero and at or below the
reported persisted index; that response includes a Pebble WAL
fsync. These commands are not a
user-facing shutdown workflow. See [controlled shutdown](../technical/architecture/subsystems/consensus/controlled-shutdown.md).

#### cluster watch

`--node-id` accepts the same unsigned 64-bit IDs as `cluster status`.

Continuously poll and display the cluster status with in-place updates (similar to the Unix `watch` command).

```bash
ledgerctl cluster watch [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--interval` | `2s` | Polling interval (must be greater than 0) |
| `--node-id` | `0` | Query specific node by ID (0 = route to leader) |
| `--timeout` | `10s` | Per-request timeout |

**Behavior:**
- A non-positive `--interval` (e.g. `0` or `-1s`) is rejected with a clear error before polling starts
- Polls the cluster state at the configured interval and updates the display in place
- No banner is shown (saves screen space); a refresh timestamp is displayed at the bottom
- On error (e.g., unreachable server), the error is displayed in place and polling continues
- Press Ctrl+C to exit cleanly

**Example:**

```bash
# Watch cluster status with default 2s interval
ledgerctl cluster watch

# Watch with 1s interval
ledgerctl cluster watch --interval 1s

# Watch a specific node
ledgerctl cluster watch --node-id 2

# Watch with custom timeout
ledgerctl cluster watch --interval 5s --timeout 3s
```

#### cluster transfer-leader

Transfer the Raft cluster leadership to a specific node. The request is automatically forwarded to the current leader.

The target must be a nonzero unsigned 64-bit integer (up to
`18446744073709551615`); for example, `transfer-leader 4294967297` preserves the
full target ID. Invalid, zero and overflowing arguments reject before dialing.
For IDs above `4294967295`, update the CLI and all participating servers first;
older protobuf readers can truncate the target. See the
[rolling-upgrade limitation](../technical/architecture/subsystems/api/protocol-compatibility.md#cluster-node-id-width).

**Aliases:** `tl`

```bash
ledgerctl cluster transfer-leader <node-id> [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--timeout` | `10s` | Request timeout |

**Behavior:**
- The request is forwarded to the current leader if sent to a follower
- The leader synchronizes logs with the target node, then triggers an immediate election
- The command blocks until the new leader is confirmed or the timeout is reached

**Example:**

```bash
# Transfer leadership to node 2
ledgerctl cluster transfer-leader 2

# Transfer with custom timeout
ledgerctl cluster transfer-leader 3 --timeout 5s
```

#### cluster remove-node

Remove a node (voter or learner) from the Raft cluster. The request is forwarded to the leader. Cannot remove the leader itself; transfer leadership first.

```bash
ledgerctl cluster remove-node <node-id> [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--timeout` | `10s` | Request timeout |
| `--force` | `false` | Bypass Raft consensus (unsafe, for permanently unreachable nodes) |

**Behavior:**
- The request is forwarded to the current leader if sent to a follower
- The leader proposes a ConfChange to remove the node from the cluster
- As each node persists the commit, its Raft WAL records the reduced configuration, remaining peer routes, and the tombstone for the removed incarnation together. The node then unwires the peer from its transport and service pool
- Before returning success, the leader waits for the FSM to apply the committed index and for publication of a covering Raft snapshot. Both waits use the caller's `--timeout`
- If the caller timeout expires after the Raft removal committed, the server returns `Unavailable` with reason `RAFT_NODE_REMOVAL_COMMITTED`; confirm the node is absent with `cluster status`
- Removing an already-absent node succeeds without any change once the leader finds no unapplied configuration change that would add it; otherwise it returns `FailedPrecondition`. Retry after that change applies. Without `--force`, the leader first confirms its leadership with a quorum read, and the call waits for an ordinary membership reservation and for quorum, subject to `--timeout`. Use `--force` for permanently unreachable nodes when quorum is lost. Servers before `v3.0.0-rc.7` returned `NotFound` with reason `RAFT_NODE_NOT_IN_CLUSTER`
- Cannot remove the leader node; use `cluster transfer-leader` first
- Works for both voters and learners
- The removed node is not automatically shut down; the operator must stop it manually

**Force mode (`--force`):**
- Bypasses Raft consensus by directly applying the configuration change on the leader
- Must be executed on the leader node (not forwarded)
- Use only for permanently unreachable nodes where consensus-based removal would block
- Useful when a downed node causes quorum loss (e.g., 3→1 scale-down with a crashed node)
- The leader persists the change in a local WAL membership record. A background reconciler proposes the cluster-wide confirmation after quorum returns. Before confirmation, an accepted Raft snapshot can supersede the local removal if it restores the exact incarnation. Keep the removed process stopped
- An in-flight consensus-based membership change can continue waiting. If force removal restores quorum, the original call can succeed once its entry commits and applies, provided its deadline still allows it
- Can preempt a capability activation or drain preflight before it proposes its own entry. A preempted caller receives a retryable error. Force removal waits for an already proposed capability activation to apply
- Returns `FailedPrecondition` when an unapplied configuration change in the leader's log would add or promote the node. The message names the change and its log index. Force-remove the other unreachable voters first; the change then applies and the retry succeeds

**Example:**

```bash
# Remove node 3 from the cluster
ledgerctl cluster remove-node 3

# Remove with custom timeout
ledgerctl cluster remove-node 4 --timeout 30s

# Force-remove a crashed node (bypasses consensus)
ledgerctl cluster remove-node 3 --force
```

#### cluster disk-usage

Display filesystem usage and measurement freshness for the WAL and data
volumes on the connected node.

**Aliases:** `du`

```bash
ledgerctl cluster disk-usage [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--json` | `false` | Output as JSON |
| `--timeout` | `10s` | Request timeout |

**Behavior:**
- Returns disk usage from the node the CLI is directly connected to (no leader forwarding)
- Displays the WAL and data volumes with status, used/total bytes, sample age,
  last successful observation time, and any diagnostic collection error
- `--json` exposes `valid` and `sampleAgeMs` for machine decisions;
  `observedAtUs` and `error` are diagnostic fields

**Example:**

```bash
# Get disk usage from connected node
ledgerctl cluster disk-usage

# Output as JSON
ledgerctl cluster du --json
```

**Output section:**
- **Volumes**: WAL and data filesystem capacity plus collection validity and
  freshness. Bytes shown on an invalid row are only the last successful values.

#### cluster data-volume-breakdown

Scan the connected member's data directory for allocated blocks by component.
Use `cluster disk-usage` for filesystem capacity and the WAL volume; this command
adds a file-level explanation of the data volume only.

```bash
ledgerctl cluster data-volume-breakdown [--json] [--timeout 10s]
```

The authenticated management RPC requires cluster-read scope and is not
forwarded. Connect to each member separately in a multi-member cluster. Human
output names the responding member and data directory. JSON contains `nodeId`,
`dataDir`, `categories` with `allocatedBytes`, `scannedAllocatedBytes`,
`sharedInodes`, `complete`, `errors`, `readIndexOutsideDataDir`, and the separately sampled `dataVolume`.
An older server returns `Unimplemented`.

The scan uses each file's allocated block count (`st_blocks * 512`) and counts
hard-linked inodes once. It attributes shared hard links to the live primary or
secondary store first, then retained checkpoints, then temporary paths. Primary
SST (`.sst`), Pebble WAL (`.log`), and remaining live files are separate.
`read-indexes/` and `usage/` are secondary stores; `checkpoints/` and
`query-checkpoints/` are retained snapshots. `tmp/`, `incoming-checkpoint/`,
`restore-staging/`, and live restore staging/discard paths are temporary.
Unknown paths appear as `other`. A read index configured outside the data
directory is outside this report and sets `readIndexOutsideDataDir`.

`scannedAllocatedBytes` is the sum of those categories. `dataVolume.usedBytes`
comes from the existing filesystem sample and can differ because of filesystem
metadata, open deleted files, snapshots, and shared copy-on-write extents.
The scan is not an atomic snapshot. If a file disappears, cannot be inspected, or
the entry budget is exhausted, `complete` is false and `errors` explains the gap;
partial category values are diagnostic only. Check `dataVolume.valid` and
`sampleAgeMs` before using its filesystem values.
A request deadline can instead end the RPC with `DeadlineExceeded`, in which
case the CLI receives no partial report.
Only one breakdown scan runs at a time per member. A scan stops after 100,000
metadata inspection attempts, including failed lookups and repeated visits,
and returns `complete: false`. Each known top-level component gets an initial share of the scan budget before remaining capacity is spent
across the data directory. A component larger than the budget can still be
partial; at most 20 scan errors plus an
omission marker are returned. Requests waiting for the scanner honor their
deadline.

#### cluster maintenance

Enable or disable cluster maintenance mode. When enabled, client business writes are blocked at admission. The maintenance mode command itself remains available to disable maintenance; leader-internal cluster-policy reconciliation also continues unless a drain is active. Read operations continue to work normally.

```bash
ledgerctl cluster maintenance <true|false|enable|disable> [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--timeout` | `10s` | Request timeout |

**Behavior:**
- Blocks all write operations when enabled (transactions, metadata changes, ledger creation/deletion, etc.)
- Allows the `SetMaintenanceMode` request itself to pass through (to disable maintenance mode)
- Read operations (list ledgers, get accounts, etc.) continue to work normally
- The maintenance mode flag is replicated through Raft consensus
- Visible in `cluster status` output

Writes rejected by maintenance mode display `cluster is in maintenance mode:
write operations are blocked`. The server retains the gRPC `Unavailable` status
and `MAINTENANCE_MODE` reason but sends a negative retry-pushback trailer, so
`ledgerctl` stops automatic retries as soon as that rejection arrives. Disable
maintenance before retrying the write. Ordinary transient unavailable errors
retain their five-attempt retry policy. This takes effect when the server the
CLI connects to is upgraded; older servers may still retry. No new flags or
protocol revision are required. If an earlier attempt lost its response, retain
the original idempotency key and payload when recovering its outcome: a later
maintenance rejection does not establish whether that attempt committed.

**Example:**

```bash
# Enable maintenance mode
ledgerctl cluster maintenance enable

# Disable maintenance mode
ledgerctl cluster maintenance disable

# With request signing
ledgerctl cluster maintenance enable --signing-key /path/to/seed
```

### auth

Authentication utilities for key generation, token creation, and credential storage. See [Authentication Guide](authentication.md) for full details.

#### auth generate-key

Generate an Ed25519 keypair for JWT authentication.

```bash
ledgerctl auth generate-key <output-directory>
```

Creates `seed.hex` (private, mode 0600) and `pubkey.hex` (public) in the output directory.

#### auth generate-token

Generate a signed EdDSA JWT token for use with servers configured with `--auth-ed25519-keys`.

```bash
ledgerctl auth generate-token \
  --signing-key ./keys/seed.hex \
  --key-id my-key-id \
  --subject ci-bot \
  --scopes ledger:read,ledger:write \
  --expiration 1h
```

| Flag | Required | Default | Description |
|------|----------|---------|-------------|
| `--signing-key` | yes | | Path to Ed25519 seed file |
| `--key-id` | yes | | Key ID matching the server config |
| `--subject` | yes | | JWT subject claim |
| `--scopes` | no | | Comma-separated scopes |
| `--expiration` | no | `1h` | Token validity duration |
| `--superuser` | no | `false` | Include superuser-mode claim (grants all scopes; key must allow it) |
| `--store` | no | `false` | Store the generated token in the OS keychain (keyed by `--server`) |

The token is printed to stdout and can be used with `--auth-token` or the `Authorization: Bearer` header. When `--store` is set, the token is also stored in the OS keychain for the current `--server` address, and a confirmation is printed to stderr.

```bash
# Generate and store in keychain
ledgerctl auth generate-token \
  --signing-key ./keys/seed.hex \
  --key-id my-key-id \
  --subject ci-bot \
  --store

# Generate, store, and also pipe to a file
ledgerctl auth generate-token \
  --signing-key ./keys/seed.hex \
  --key-id my-key-id \
  --subject ci-bot \
  --store > token.txt
```

#### auth login

Generate a signed EdDSA JWT token and store it in the OS keychain for the current `--server` address. Subsequent commands automatically use the stored token without `--auth-token`.

```bash
ledgerctl auth login [flags]
```

| Flag | Required | Default | Description |
|------|----------|---------|-------------|
| `--signing-key` | * | | Path to Ed25519 seed file |
| `--key-id` | * | | Key ID matching the server config |
| `--subject` | * | | JWT subject claim |
| `--scopes` | no | | Comma-separated scopes |
| `--expiration` | no | `1h` | Token validity duration |
| `--superuser` | no | `false` | Include superuser-mode claim (grants all scopes; key must allow it) |
| `--bundle` | no | | Path to JSON key bundle file (or `-` for stdin) |

\* Required when not using `--bundle` or stdin pipe. When a bundle is provided, explicit flags override bundle values.

**Behavior:**
- Generates a signed JWT token using the provided Ed25519 key (from flags or bundle)
- Stores the token in the OS keychain (macOS Keychain, Linux libsecret, Windows Credential Manager)
- Displays a JWT summary (subject, expiry, scopes)
- Accepts a JSON key bundle via `--bundle <path>`, `--bundle -`, or a piped stdin
- When `--profile <name>` targets a profile that does not yet exist, bootstraps it from the current connection flags (`--server`, `--insecure`, `--tls-ca-cert`, `--signing-key`, `--signing-key-id`, `--response-verify-key`); if no active profile is set, the new one becomes active. A profile-write failure fails the command so the just-stored token never diverges from the config
- When `--profile <name>` targets an existing profile and `--server` is explicitly passed on the CLI, updates that profile's `server` so subsequent commands find the just-stored token
- When no `--profile` is passed and the config has an active profile, updates the active profile's `server` if `--server` was explicitly passed — keeps the active-profile keychain lookup in sync with the token that was just stored
- The resolved profile's `signingKeyId` (from `--profile <name>`, `LEDGERCTL_PROFILE`, or the active profile) is used as the default for `--key-id`, but only under the `auth` command tree (`auth login`, `auth generate-token`); signing management commands (`signing register-key`, `signing revoke-key`) still require an explicit `--key-id`

**Bundle format:**

```json
{
  "signingKey": "<64-char hex seed>",
  "keyId": "agent-key-id",
  "scopes": ["ledger:read", "ledger:write"],
  "subject": "my-agent"
}
```

**Example:**

```bash
# Login with flags (generate + store)
ledgerctl auth login \
  --signing-key ./keys/seed.hex \
  --key-id my-key-id \
  --subject ci-bot \
  --scopes ledger:read,ledger:write

# Login with a bundle file
ledgerctl auth login --bundle agent-bundle.json

# Login from a piped bundle (e.g. from kubectl-ledger)
kubectl ledger credentials get-key my-agent --bundle - | ledgerctl auth login

# Override the subject from a bundle
kubectl ledger credentials get-key my-agent --bundle - | ledgerctl auth login --subject ci-bot

# All subsequent commands use the stored token automatically
ledgerctl ledgers list

# Login to a different server
ledgerctl --server prod:8888 auth login \
  --signing-key ./keys/seed.hex \
  --key-id my-key-id \
  --subject ci-bot

# Bootstrap a new connection profile in one shot (also stores the token
# under the profile's server so later `--profile prod` calls just work).
ledgerctl auth login --profile prod \
  --server prod:8888 \
  --signing-key ./keys/seed.hex \
  --key-id prod-key-id \
  --subject ci-bot
```

#### auth logout

Remove the stored token from the OS keychain for the current `--server` address.

```bash
ledgerctl auth logout
```

**Behavior:**
- Removes the token for the current `--server` from the OS keychain
- Gracefully handles the case when no token is stored

**Example:**

```bash
# Remove token for default server
ledgerctl auth logout

# Remove token for a specific server
ledgerctl --server prod:8888 auth logout
```

#### auth status

Show the current authentication status and decoded JWT claims.

**Aliases:** `whoami`

```bash
ledgerctl auth status
```

**Behavior:**
- Shows the token source (flag, environment, keychain, or none)
- Decodes JWT claims without signature verification
- Displays: server, source, subject, key ID, scopes, issued/expiry, valid/expired status

**Example:**

```bash
# Check auth status for default server
ledgerctl auth status

# Check for a specific server
ledgerctl --server prod:8888 auth status

# Using alias
ledgerctl auth whoami
```

### provision

Run pre-built provisioning scenarios against a cluster. Scenarios create ledgers, account types, numscripts, and sample transactions to bootstrap a realistic environment.

#### provision list

List all available provisioning scenarios.

**Aliases:** `ls`

```bash
ledgerctl provision list
```

#### provision run

Run a named provisioning scenario against the connected cluster.

```bash
ledgerctl provision run <scenario-name> [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--timeout` | `120s` | Request timeout (longer default for provisioning) |

**Available scenarios:**

| Name | Description |
|------|-------------|
| `gaming-wallet` | Gaming platform with virtual currency, 20 players, coin purchases, promotions, P2P trades |
| `lending-lifecycle` | Consumer lending with 10 loans, 6-month repayment, defaults, write-offs |
| `marketplace` | E-commerce marketplace with 50 customers, 10 merchants, 200 purchases with fees |
| `multi-currency` | Corporate treasury with FX operations across USD, EUR, GBP |
| `multi-ledger-payroll` | Multi-ledger payroll with 3 departments, clearing ledger, cost allocations |
| `subscription` | SaaS billing with 50 subscribers, 3 monthly cycles, revenue recognition |

**Example:**

```bash
# List available scenarios
ledgerctl provision list

# Run a scenario
ledgerctl provision run gaming-wallet --server localhost:8888 --insecure

# Run with custom timeout
ledgerctl provision run marketplace --timeout 300s
```

### profile

Manage named connection profiles. Each profile stores a server address and TLS settings. Auth tokens in the OS keychain are keyed by server address, so switching profiles automatically switches auth context.

**Aliases:** `profiles`, `prof`

**Config file location:** ledgerctl uses the OS-native user configuration
directory under the shared Formance namespace:

- Linux: `$XDG_CONFIG_HOME/formance/ledgerctl/config.json` when set, otherwise
  `~/.config/formance/ledgerctl/config.json`
- macOS: `~/Library/Application Support/formance/ledgerctl/config.json`
- Windows: `%AppData%\formance\ledgerctl\config.json`

The former alpha location directly under the user configuration directory
(`.../ledgerctl/config.json`) is intentionally ignored rather than migrated.

**Flag resolution priority:** Explicit CLI flag > Environment variable > Profile value > Cobra default

#### profile create

Create a new connection profile.

```bash
ledgerctl profile create <name> --server <addr> [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--server` | *(required)* | gRPC server address |
| `--insecure` | `false` | Use insecure connection (no TLS) |
| `--tls-ca-cert` | | Path to CA certificate file (PEM) |
| `--tls-server-name` | | Hostname to verify against the server certificate SANs, overriding the `--server` host |
| `--use` | `false` | Set this profile as the active profile |

**Behavior:**
- Errors if the profile name already exists
- Automatically sets the profile as active if it's the first profile
- Use `--use` to activate immediately even when other profiles exist

**Example:**

```bash
# Create a local development profile
ledgerctl profile create local --server localhost:8888 --insecure

# Create a production profile and activate it
ledgerctl profile create prod --server ledger.prod.example.com:443 --use

# Create a profile with custom CA
ledgerctl profile create staging --server ledger.staging.example.com:443 --tls-ca-cert /path/to/ca.pem
```

#### profile list

List all connection profiles.

**Aliases:** `ls`, `l`

```bash
ledgerctl profile list
```

**Behavior:**
- Shows a table with all profiles sorted by name
- Active profile is marked with `*`
- Shows a hint if no profiles are configured

**Example:**

```bash
ledgerctl profile list
#    NAME     SERVER                          INSECURE  TLS CA CERT       TLS SERVER NAME
# *  prod     ledger.prod.example.com:443
#    local    localhost:8888                  true
#    staging  ledger.staging.example.com:443            /path/to/ca.pem
```

#### profile use

Set the active connection profile.

```bash
ledgerctl profile use <name>
```

**Behavior:**
- Errors if the profile name is not found

**Example:**

```bash
# Switch to production profile
ledgerctl profile use prod

# Switch to local development
ledgerctl profile use local
```

#### profile delete

Delete a connection profile.

**Aliases:** `rm`, `remove`

```bash
ledgerctl profile delete <name> [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `-y, --yes` | `false` | Skip confirmation prompt |

**Behavior:**
- Prompts for confirmation before deleting (use `-y` to skip)
- Clears the active profile if the deleted profile was active

**Example:**

```bash
# Delete with confirmation prompt
ledgerctl profile delete staging

# Delete without confirmation
ledgerctl profile delete staging -y
```

#### profile show

Show details of a connection profile.

**Aliases:** `get`, `describe`

```bash
ledgerctl profile show [name]
```

**Behavior:**
- Defaults to the active profile if no name is given
- Shows server address, TLS settings, and auth status (whether a token is stored in the keychain for this profile's server)

**Example:**

```bash
# Show active profile
ledgerctl profile show

# Show a specific profile
ledgerctl profile show prod
```

---

**Profile workflow example:**

```bash
# Create profiles for different environments
ledgerctl profile create local --server localhost:8888 --insecure
ledgerctl profile create prod --server ledger.prod.example.com:443

# Switch to production
ledgerctl profile use prod

# Auth works naturally with profiles (token keyed by server address)
ledgerctl auth login --bundle key.json
ledgerctl auth status

# Override profile for a single command
ledgerctl --profile local ledgers list

# Environment variable override
LEDGERCTL_PROFILE=local ledgerctl ledgers list

# Explicit flags always win over profile values
ledgerctl --server other:8888 ledgers list
```

---

### signing

Manage Ed25519 signing keys and signature configuration.

Signing keys are managed dynamically via the gRPC API (not server-side config files).
The first key registration can be unsigned (bootstrap). Once keys exist, all key management
operations must be signed by an existing key.

**Aliases:** `sign`, `keys`

#### signing list-keys

List all registered signing keys and their parent relationships.

**Aliases:** `ls`, `list`

```bash
ledgerctl signing list-keys
```

**Output columns:**

| Column | Description |
|--------|-------------|
| Key ID | Unique identifier of the key |
| Public Key (hex) | Ed25519 public key (hex-encoded) |
| Parent | Parent key ID, or `(root)` for bootstrap keys |

**Example:**

```bash
# List all signing keys
ledgerctl signing list-keys

# With remote server
ledgerctl --server node1:8888 signing list-keys
```

#### signing generate-key

Generate an Ed25519 keypair for request signing. Creates two hex-encoded files in the specified output directory.

**Aliases:** `gen-key`, `keygen`

```bash
ledgerctl signing generate-key <output-directory>
```

**Output files:**
- `seed.hex` — 32-byte Ed25519 seed (hex-encoded, mode 0600), used with `--signing-key`
- `pubkey.hex` — 32-byte Ed25519 public key (hex-encoded), used with `signing register-key`

**Example:**

```bash
# Generate a keypair
ledgerctl signing generate-key ./my-keys

# Use the generated files
ledgerctl signing register-key --key-id admin --public-key-file ./my-keys/pubkey.hex
ledgerctl --signing-key ./my-keys/seed.hex --signing-key-id admin ledgers create my-ledger
```

#### signing register-key

Register an Ed25519 public key for signature verification.

**Aliases:** `add-key`, `register`

```bash
# Bootstrap: register the first key (unsigned)
ledgerctl signing register-key --key-id admin --public-key-file /path/to/pubkey.hex

# Register with hex-encoded public key
ledgerctl signing register-key --key-id admin --public-key <hex-encoded-32-bytes>

# Register additional key (must be signed by existing key)
ledgerctl signing register-key --key-id ops --public-key-file /path/to/pubkey.hex --signing-key /path/to/seed
```

| Flag | Required | Description |
|------|----------|-------------|
| `--key-id` | Yes | Unique identifier for the key |
| `--public-key` | One of | Ed25519 public key as hex-encoded string (32 bytes) |
| `--public-key-file` | One of | Path to file containing Ed25519 public key (raw 32 bytes or hex-encoded) |
| `--timeout` | No | Request timeout (default: 10s) |

#### signing revoke-key

Revoke a registered signing key. Must be signed by an existing key.

**Aliases:** `remove-key`, `revoke`

```bash
ledgerctl signing revoke-key --key-id ops --signing-key /path/to/seed
```

| Flag | Required | Description |
|------|----------|-------------|
| `--key-id` | Yes | Key ID to revoke |
| `--cascade` | No | Also revoke all descendant keys (default: false) |
| `--timeout` | No | Request timeout (default: 10s) |

#### signing require

Enable or disable mandatory request signatures. Must be signed by an existing key.

```bash
# Enable mandatory signatures
ledgerctl signing require true --signing-key /path/to/seed

# Disable mandatory signatures
ledgerctl signing require false --signing-key /path/to/seed
```

| Argument | Description |
|----------|-------------|
| `true` / `false` | Enable or disable mandatory signatures (also accepts `1`/`0`, `yes`/`no`, `on`/`off`, `enable`/`disable`) |

| Flag | Required | Description |
|------|----------|-------------|
| `--timeout` | No | Request timeout (default: 10s) |

#### signing get-config

Show whether the cluster rejects unsigned write requests. Calls the gRPC
`GetSigningConfig` RPC; `--json` prints `{"requireSignatures": <bool>}`.

```bash
ledgerctl signing get-config
ledgerctl signing get-config --json
```

| Flag | Required | Description |
|------|----------|-------------|
| `--timeout` | No | Request timeout (default: 10s) |

---

### numscripts

Execute Numscript files or manage the per-ledger library of reusable scripts.

**Aliases:** `numscript`, `ns`

**Flags (every subcommand):**

| Flag | Default | Description |
|------|---------|-------------|
| `--ledger` | *(required)* | Name of the ledger |

#### numscripts execute

Execute a Numscript from a file or a saved library version. The result may be a
new transaction or an account metadata update without a transaction. JSON and
YAML output contain the corresponding result object.

```bash
ledgerctl numscripts execute --ledger my-ledger --file transfer.num --var "amount=USD/2 1000" --idempotency-key transfer-42
ledgerctl numscripts execute --ledger my-ledger --name transfer --version 1.0.0 --var "amount=USD/2 1000" --metadata receipt=invoice-42
```

| Flag | Default | Description |
|------|---------|-------------|
| `--file` | | Path to a Numscript file; exclusive with `--name` |
| `--name` | | Saved Numscript name; exclusive with `--file` |
| `--version` | `latest` | Saved script version; only with `--name` |
| `--var` | | Variable in `name=value` format; repeat for multiple variables |
| `--metadata` | | Transaction metadata in `key=value` format; requires a transaction-producing script |
| `--reference` | | Transaction reference; requires postings. A metadata-only result returns `METADATA_ONLY_REFERENCE` if the reference passes length and uniqueness checks first. |
| `--idempotency-key` | | Reuse the same batch key when retrying an execution |
| `--json`, `--yaml` | `false` | Structured result output |
| `--timeout` | `10s` | Request timeout |

#### numscripts list

List all numscripts in a ledger's library (latest version of each), with each version's description.

**Aliases:** `ls`

```bash
ledgerctl numscripts list --ledger <ledger-name> [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--timeout` | `10s` | Request timeout |

#### numscripts versions

List every stored version of a numscript, highest semver first, alongside the current latest pointer (the greatest stored semver). Each row shows the version's description.

```bash
ledgerctl numscripts versions <name> --ledger <ledger-name> [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--timeout` | `10s` | Request timeout |

**Example:**

```bash
ledgerctl numscripts versions transfer --ledger myledger
```

#### numscripts get

Get a numscript from the library by name. The output includes the version's description when one is stored.

```bash
ledgerctl numscripts get <name> --ledger <ledger-name> [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--version` | | Version selector: exact semver, partial `1` or `1.2` for the greatest stored version in that range, or empty/`latest` for the greatest stored semver. A selector with a leading zero (`01.0.0`) is not found |
| `--timeout` | `10s` | Request timeout |

**Example:**

```bash
# Get the latest version (greatest stored semver)
ledgerctl numscripts get transfer --ledger myledger

# Get a specific version
ledgerctl numscripts get transfer --ledger myledger --version 1.0.0
```

#### numscripts save

Save a new immutable version of a numscript. The version must be an explicit full semver and must not already exist. The library is append-only: existing versions are never overwritten, and the latest pointer advances to the greatest stored semver. An optional description is stored with the version; changing it requires a new version.

```bash
ledgerctl numscripts save <name> --ledger <ledger-name> --version <semver> [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--file` | | Path to the numscript file (reads stdin if omitted) |
| `--version` | | Explicit full semver (e.g. `1.0.0`); required |
| `--description` | | Description stored with this version: at most 1024 bytes of UTF-8, with no control characters other than newline and tab. Other values are rejected with reason `VALIDATION`. Human-readable output of `save`, `get`, `list` and `versions` escapes control characters, for example `\n`; the `--json` and `--yaml` output of `get`, `list` and `versions` keeps the stored value. |
| `--timeout` | `10s` | Request timeout |

**Example:**

```bash
# Save from a file with a description
ledgerctl numscripts save transfer --ledger myledger --file transfer.num --version 1.0.0 --description "Move funds between users"

# Save from a file
ledgerctl numscripts save transfer --ledger myledger --file transfer.num --version 1.0.0

# Save a later version
ledgerctl numscripts save transfer --ledger myledger --file transfer.num --version 2.0.0

# Save from stdin
cat transfer.num | ledgerctl numscripts save transfer --ledger myledger --version 1.0.0
```

---

### queries

Manage prepared queries — named, parameterized query templates stored in the primary store.

Run `ledgerctl queries --help` for subcommands or `ledgerctl queries <command> --help`
for aliases, flags, and defaults in your installed build.

#### queries create

Create a named prepared query for a ledger.

```bash
ledgerctl queries create <name> --ledger <ledger-name> [flags]
```

**Behavior:**
- Supports `--signing-key` like other write commands
- Accepts textual and structured JSON filters. See [Filter fields by target](#filter-fields-by-target)
- Omitting `--filter` creates a query that matches every entity in its target. A `--filter` that is set but empty or whitespace-only is refused, like `queries update`
- Parameter names (`$name`, or `{"$param": "name"}` in JSON) must match `[a-zA-Z_][a-zA-Z0-9_]*`; filter keywords such as `$address` are accepted

**Examples:**

```bash
# Query accounts with specific metadata
ledgerctl queries create active-users --ledger my-ledger --target accounts --filter "metadata[active] == true"

# Query pending payout transactions (transaction amounts are not filterable)
ledgerctl queries create pending-payouts --ledger my-ledger --target transactions --filter 'source ^= "payouts:" and metadata[status] == pending'

# Query transactions by reference (parameterized)
ledgerctl queries create by-ref --ledger my-ledger --target transactions --filter 'reference == $ref'

# The same query in the structured JSON form
ledgerctl queries create by-ref-json --ledger my-ledger --target transactions --filter '{"$match":{"reference":{"$param":"ref"}}}'

# Parameterized query (parameters prefixed with $)
ledgerctl queries create by-tier --ledger my-ledger --target accounts --filter "metadata[tier] == \$tier"
```

#### queries list

List all prepared queries for a ledger.

```bash
ledgerctl queries list --ledger <ledger-name> [flags]
```

Displays each query's name, target, and filter in human-readable DSL format.

#### queries update

Replace the target and filter of an existing prepared query in one action.
`--target` is required. Omit `--filter` to remove the
stored filter and make the query match all entities in the selected target. Supplying an
empty or whitespace-only `--filter` is invalid.
For a LOGS query, `--filter 'id == 7'` or its structured JSON equivalent
selects log ID 7. The CLI decodes `id` against the explicit target; the command
needs only query-write permission.

```bash
ledgerctl queries update <name> --ledger <ledger-name> --target <target> [--filter "<new-filter>"] [flags]
```

#### queries delete

Delete a prepared query.

```bash
ledgerctl queries delete <name> --ledger <ledger-name> [flags]
```

#### queries execute

Execute a prepared query and display results.

```bash
ledgerctl queries execute <name> --ledger <ledger-name> [flags]
```

**Behavior:**
- List results for accounts, transactions, and logs appear in the selected human, JSON, or YAML output format
- In list mode without `--all`, the CLI prints one page and asks before it loads the next one. With `--json` or `--yaml`, it prints only the first page
- With `--all`, the CLI sends one request per page of `--page-size` results. It follows the response cursor until the server reports no more results, then prints every result in one table or one JSON/YAML array
- `--timeout` applies to each page request
- With `--all --analyze`, the profile shown is the profile of the last page request

**Examples:**

```bash
# Execute without parameters
ledgerctl queries execute active-users --ledger my-ledger

# Fetch every result as one JSON array
ledgerctl queries execute active-users --ledger my-ledger --all --json

# Execute with parameters
ledgerctl queries execute by-tier --ledger my-ledger --param tier=gold

# Aggregate mode (returns per-asset volumes)
ledgerctl queries execute active-users --ledger my-ledger --mode aggregate

# Newest transactions first
ledgerctl queries execute big-txns --ledger my-ledger --reverse

# Multiple parameters
ledgerctl queries execute filtered --ledger my-ledger --param status=active --param region=eu
```

---

### restore

Backup restore operations. Requires the server to be started with `--restore`.

#### restore download

Download a backup from S3 or Azure Blob Storage to the restore staging area.

The download runs asynchronously on the server: the CLI starts the job, polls
progress periodically, and renders a progress bar. The actual transfer is
detached from any individual RPC and therefore survives ingress / load-balancer
idle or max-stream timeouts during long restores.
Pressing `Ctrl+C` attempts a server-side `CancelDownload` with a fresh,
bounded RPC context. The server cancels the job and waits up to five seconds;
cleanup can finish later. A failed cancel RPC, polling error, or abrupt CLI exit
can leave the detached job running. Verify its state before retrying; CLI exit
or a cancel acknowledgement does not prove staging cleanup completed.
Stopping the restore-mode server also cancels and joins the active job before
its staging resources are closed. The service runner
enforces `--total-stop-timeout` across all Fx stop hooks, including
`--grace-period`. If that deadline expires, shutdown returns an error and the
command exits unsuccessfully, even if a hook is still waiting for backend
initialization or staging cleanup. Interrupted cleanup can leave staging files
or an uncleanly closed staging store. Deferred log-export cleanup runs after
the Fx lifecycle; after a termination signal it uses the remaining signal-time
budget described in [server termination](#server-termination). See
[restore shutdown](backup-restore.md#step-1-download) for the cleanup sequence.

The server downloads files in parallel; tune the worker count with the server
flag `--restore-download-parallelism` (default 16, clamped to `[1, 64]`).

```bash
ledgerctl restore download --s3-bucket my-bucket --s3-region us-east-1

# From Azure Blob Storage
ledgerctl restore download --driver azure --azure-account-name myaccount --azure-account-key <key> --azure-container backups
```

| Flag | Required | Description |
|------|----------|-------------|
| `--driver` | No | Storage driver: `s3` or `azure` (default: `s3`) |
| `--s3-bucket` | s3 only | S3 bucket name (required when `driver=s3`) |
| `--s3-region` | No | AWS region for S3 bucket |
| `--s3-endpoint` | No | Custom S3 endpoint (for MinIO) |
| `--s3-access-key-id` | No | Static AWS access key ID (default: use default credential chain) |
| `--s3-secret-access-key` | No | Static AWS secret access key (default: use default credential chain) |
| `--azure-account-name` | azure only | Azure storage account name (required when `driver=azure`) |
| `--azure-account-key` | No | Azure storage account key (omit to use `DefaultAzureCredential`) |
| `--azure-container` | azure only | Azure Blob Storage container name (required when `driver=azure`) |
| `--azure-endpoint` | No | Custom Azure endpoint (for Azurite) |
| `--bucket-id` | No | Namespace prefix for backup files (default: cluster-id) |
| `--rebuild-read-index` | No | Skip the index inventory and rebuild from primary history on first boot (default off) |
| `--poll-interval` | No | Interval between progress polls (default: 3s) |
| `--rpc-timeout` | No | Per-RPC timeout for Start, status poll, and Cancel (default: 30s) |

#### restore preview

Display a summary of the staged backup data.

```bash
ledgerctl restore preview
```

| Flag | Required | Description |
|------|----------|-------------|
| `--timeout` | No | Request timeout (default: 10s) |

#### restore finalize

Commit the staged backup as the seed for normal startup. The restore-mode server remains running; stop it and restart without `--restore` to serve the data.

A fully downloaded staged backup can be finalized without running Checker.
Download checks verify format, confined paths, file size, and SHA-256, not
business integrity. After normal startup, an operator can run
`ledgerctl store check` before opening client traffic; see
[backup and restore](backup-restore.md#post-restore-checking).

```bash
# With confirmation prompt
ledgerctl restore finalize

# Skip confirmation
ledgerctl restore finalize --yes
```

| Flag | Required | Description |
|------|----------|-------------|
| `--yes`, `-y` | No | Skip confirmation prompt |
| `--timeout` | No | Request timeout (default: 10s) |

---

### Server `--restore` Flag

Start the server in restore mode:

```bash
ledger-server run --node-id 1 --cluster-id prod-ledger --data-dir ./data --restore --grpc-port 8888
```

In restore mode:
- Only the RestoreService gRPC endpoint and `/health` HTTP endpoint are available
- No Raft, WAL, or other production services are started
- Requires a fresh data directory (no existing checkpoints)
- The restore RPCs are **not authenticated**. The gRPC and HTTP listeners default to `127.0.0.1` so they are reachable only from the local host; see `--restore-listen` below to expose remotely.
- The backup manifest is read with a 32 MiB byte cap and a 100 000 file-entry cap per checkpoint inventory. File names in the manifest are validated and rejected if they are absolute or contain `..` parent-directory traversals.

After finalizing, restart without `--restore`:

```bash
ledger-server run --node-id 1 --cluster-id prod-ledger --data-dir ./data --bootstrap --wal-dir ./wal --grpc-port 8888
```

### Server `--restore-listen` Flag

Bind host for the restore-mode gRPC and HTTP servers. Defaults to `127.0.0.1` because the restore RPCs are unauthenticated and destructive.

| Flag | Default | Description |
|------|---------|-------------|
| `--restore-listen` | `127.0.0.1` | Bind host for restore-mode gRPC + HTTP. Set to `0.0.0.0` or a specific interface to expose remotely; the server logs a loud warning at startup when a non-loopback bind is used. Combine with TLS + upstream firewalling. |

```bash
# Default: restore only reachable from the local host
ledger-server run --restore --node-id 1 --cluster-id prod-ledger --data-dir ./data --grpc-port 8888

# Opt-in remote access (use TLS + firewalling)
ledger-server run --restore --restore-listen 0.0.0.0 --tls-mode required --tls-cert-file ... --tls-key-file ... ...
```

### Server `--restore-download-parallelism` Flag

Maximum number of concurrent S3 file downloads during an async restore.

| Flag | Default | Description |
|------|---------|-------------|
| `--restore-download-parallelism` | `16` | Worker pool size for parallel checkpoint file downloads. Clamped to `[1, 64]`. Higher values can saturate S3 throughput on large restores; lower values reduce the file-descriptor and connection footprint on the node. |

### Server `--numscript-cache-size` Flag

Bounds each Numscript cache: parsed programs (with admission compilation) and compiled FSM programs have separate caches. Eviction uses approximate LRU ordering; read hits do not refresh that ordering. Cache residency changes execution cost, not script results.

| Flag | Default | Description |
|------|---------|-------------|
| `--numscript-cache-size` | `1024` | Maximum entries in each parsed/compiled Numscript cache (approximate LRU eviction) |

```bash
# Use default (1024 entries)
ledger-server run --node-id 1 --cluster-id prod-ledger --bootstrap ...

# Increase cache for workloads with many distinct scripts
ledger-server run --node-id 1 --cluster-id prod-ledger --bootstrap --numscript-cache-size 4096 ...
```

### Server `--mirror-max-batch-size` Flag

Server-side cap on the mirror batch size. Each mirror ledger can request a custom batch size via its source config, but the server clamps it to this maximum. This prevents a user from overwhelming the cluster with oversized batches.

| Flag | Default | Description |
|------|---------|-------------|
| `--mirror-max-batch-size` | `500` | Maximum allowed batch size for mirror sync |

```bash
# Default: mirror workers use at most 500 logs per batch
ledger-server run --node-id 1 --cluster-id prod-ledger --bootstrap ...

# Allow larger batches for high-throughput mirror workloads
ledger-server run --node-id 1 --cluster-id prod-ledger --bootstrap --mirror-max-batch-size 1000 ...
```

---

### Server `--unsafe-skip-config-validation` Flag

Skips the startup configuration safety checks that prevent accidental changes to critical parameters (`node-id`, `cluster-id`) between restarts with existing data.

| Flag | Default | Description |
|------|---------|-------------|
| `--unsafe-skip-config-validation` | `false` | Skip startup configuration safety checks (DANGEROUS) |

On first boot, the server persists `node-id` and `cluster-id` into Pebble. On subsequent boots, the server compares these values against the current flags and refuses to start if they differ. This prevents silent data corruption from accidentally pointing a node at the wrong data directory or changing identity.

Use this only as part of an explicitly validated recovery procedure. It bypasses
an identity comparison; it does not migrate node identity, Raft membership,
backup formats, or business state. Changing `--node-id` or `--cluster-id` on
an existing store is not a supported cross-cluster migration procedure. For a
new cluster, use [backup and restore](backup-restore.md) with fresh data and WAL
paths. Keep this override disabled during normal operation.

---

### Server `--sentinel-mode` Flag

Enables sentinel mode: runtime volume consistency assertions that verify correctness at every Raft apply. See [Sentinel Mode](./sentinel-mode.md) for full details.

| Flag | Default | Description |
|------|---------|-------------|
| `--sentinel-mode` | `false` | Enable runtime volume consistency assertions (monotonicity, delta/posting cross-check, post-commit cache/Pebble verification) |

When enabled, four checks run in the write path: volume monotonicity, delta/posting cross-check, aggregated volume balance, and post-commit cache/Pebble verification. Intended for testing and staging environments.

```bash
# Enable sentinel mode
ledger-server run --sentinel-mode [other flags...]

# Via environment variable
SENTINEL_MODE=true ledger-server run [other flags...]
```

---

### Server Idempotency TTL Flags

Controls the time-to-live for idempotency keys. After the TTL expires, an idempotency key is treated as new, allowing the same key to be reused for a fresh operation. Expired keys are cleaned up via a deterministic Raft eviction command.

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--idempotency-ttl` | duration | `24h` | Desired time-to-live for idempotency keys (0 = never expire; otherwise at least `1µs`) |
| `--idempotency-eviction-interval` | duration | `60s` | How often the leader proposes eviction of expired keys |

`--idempotency-ttl` names the *desired* TTL that the leader reconciles into the Raft-replicated cluster policy; the FSM freezes each outcome's absolute expiry from the committed policy at write time, so the flag never affects how an already-committed outcome is applied. It is not a persisted-config parameter and is not gated by `--unsafe-skip-config-validation`; changing the effective TTL is a cluster-policy revision bump. Keep the desired value consistent across nodes so the reconciled policy is unambiguous.

The cluster policy stores the TTL in whole microseconds. A value below `1µs` other than `0` would truncate to the never-expire sentinel, so the server refuses to start with it. Longer values are truncated to whole microseconds (`1500ns` becomes `1µs`).

```bash
# Default: 24h TTL, eviction every 60s
ledger-server run [other flags...]

# Short TTL for development/testing
ledger-server run --idempotency-ttl 5m --idempotency-eviction-interval 30s [other flags...]

# Disable TTL (idempotency keys never expire)
ledger-server run --idempotency-ttl 0 [other flags...]
```

---

### Server Cluster Policy Flags

The cluster policy is a Raft-replicated record of settings that must apply identically on every node. It carries a monotonic revision: a leader-gated reconciler proposes the desired policy, and the FSM applies it only when the revision advances (a lower revision is rejected as stale, the same revision with a different payload as a conflict). A node reports not-serving for writes until a policy has been committed at least once.

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--cluster-policy-revision` | uint64 | `1` | Desired revision of all flag-derived cluster settings. Bump it for changes to cache rotation, Bloom settings, or the hash algorithm as well as the policy limits. Must be greater than zero. |
| `--query-checkpoint-limit` | uint64 | `10` | Maximum number of live query checkpoints, carried in the cluster policy. Must be greater than zero. |
| `--backup-history-limit` | uint64 | `100` | Maximum number of terminal backup jobs retained across destinations, carried in the cluster policy. Must be greater than zero. |
| `--metadata-max-entries` | uint64 | `128` | Maximum metadata entries one command may carry for a single entity (transaction, account or ledger). Must be greater than zero. |
| `--metadata-max-key-bytes` | uint64 | `256` | Maximum metadata key size in bytes. Must be greater than zero and not exceed `--metadata-max-entity-bytes`. |
| `--metadata-max-value-bytes` | uint64 | `16384` | Maximum metadata value size in bytes. Must be greater than zero and not exceed `--metadata-max-entity-bytes`. |
| `--metadata-max-entity-bytes` | uint64 | `65536` | Maximum total metadata bytes one command may carry for a single entity. Must be greater than zero and not exceed `--metadata-max-command-bytes`. |
| `--metadata-max-command-bytes` | uint64 | `1048576` | Maximum total metadata bytes one command may carry across every entity it touches. Must be greater than zero. |

RC.7 uses unified configuration from first boot without capability activation.
The generic capability lifecycle is independent of this revision. See the
[historical migration and rollback notes](upgrades.md#configuration-and-capability-state).

To change a policy value, raise `--cluster-policy-revision` so the new policy supersedes the applied one:

```bash
ledger-server run --cluster-policy-revision 2 --query-checkpoint-limit 20 [other flags...]
```

With the operator, set `Cluster.spec.queryCheckpointLimit` (minimum 1) and
increase `Cluster.spec.clusterPolicyRevision` in the same update.

The metadata ceilings and `--idempotency-ttl` follow the same rule: changing one
without bumping `--cluster-policy-revision` logs a payload-divergence error and
changes nothing. With the operator, the `Cluster` CRD rejects such an update,
and a decrease of `spec.clusterPolicyRevision`, at admission time.
They are enforced for HTTP, public gRPC and bulk admission, mirror batches before
proposal and during apply, and metadata a Numscript program merges in. Public
API violations return HTTP 400 / gRPC
`InvalidArgument` with reason `METADATA_LIMIT_EXCEEDED`. Zero is rejected at
boot rather than treated as unlimited, and a node refuses to start against a
committed policy carrying no ceilings when `--cluster-policy-revision` cannot
supersede it. See the [metadata size limits
contract](../technical/architecture/subsystems/admission/metadata-limits.md).

`--cache-rotation-threshold`, `--hash-algorithm`, and every Bloom flag follow
the same revision rule in RC.7.

---

### Server Bloom Filter Flags

Experimental application Bloom filters can avoid Pebble reads for absent
keys. A positive `expected-keys` opts in for that attribute type. The default
`0` disables the type. The replicated `ClusterPolicy` determines the effective
settings. Apply changes with a higher [cluster policy revision](#server-cluster-policy-flags).

For an enabled filter, `fp-rate` must be finite and strictly between `0` and `1`.
The CLI value `0` selects the default `0.01` before startup validation. Invalid
enabled rates, including `NaN` and infinities, fail startup with the offending
flag named before filter construction. A disabled type ignores its rate.

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--bloom-volumes-expected-keys` | uint | `0` | Expected unique volume keys (0 = disabled by default) |
| `--bloom-volumes-fp-rate` | float64 | `0` | False positive rate for volumes (0 = use 0.01 when enabled) |
| `--bloom-metadata-expected-keys` | uint | `0` | Expected unique metadata keys (0 = disabled by default) |
| `--bloom-metadata-fp-rate` | float64 | `0` | False positive rate for metadata (0 = use 0.01 when enabled) |
| `--bloom-references-expected-keys` | uint | `0` | Expected unique reference keys (0 = disabled by default) |
| `--bloom-references-fp-rate` | float64 | `0` | False positive rate for references (0 = use 0.01 when enabled) |
| `--bloom-ledgers-expected-keys` | uint | `0` | Expected unique ledger keys (0 = disabled by default) |
| `--bloom-ledgers-fp-rate` | float64 | `0` | False positive rate for ledgers (0 = use 0.01 when enabled) |
| `--bloom-boundaries-expected-keys` | uint | `0` | Expected unique boundary keys (0 = disabled by default) |
| `--bloom-boundaries-fp-rate` | float64 | `0` | False positive rate for boundaries (0 = use 0.01 when enabled) |
| `--bloom-transactions-expected-keys` | uint | `0` | Expected unique transaction keys (0 = disabled by default) |
| `--bloom-transactions-fp-rate` | float64 | `0` | False positive rate for transactions (0 = use 0.01 when enabled) |
| `--bloom-sink-configs-expected-keys` | uint | `0` | Expected unique sink config keys (0 = disabled by default) |
| `--bloom-sink-configs-fp-rate` | float64 | `0` | False positive rate for sink configs (0 = use 0.01 when enabled) |
| `--bloom-numscript-versions-expected-keys` | uint | `0` | Expected unique numscript version keys (0 = disabled by default) |
| `--bloom-numscript-versions-fp-rate` | float64 | `0` | False positive rate for numscript versions (0 = use 0.01 when enabled) |
| `--bloom-numscript-contents-expected-keys` | uint | `0` | Expected unique numscript content keys (0 = disabled by default) |
| `--bloom-numscript-contents-fp-rate` | float64 | `0` | False positive rate for numscript contents (0 = use 0.01 when enabled) |
| `--bloom-ledger-metadata-expected-keys` | uint | `0` | Expected unique ledger metadata keys (0 = disabled by default) |
| `--bloom-ledger-metadata-fp-rate` | float64 | `0` | False positive rate for ledger metadata (0 = use 0.01 when enabled) |
| `--bloom-prepared-queries-expected-keys` | uint | `0` | Expected unique prepared query keys (0 = disabled by default) |
| `--bloom-prepared-queries-fp-rate` | float64 | `0` | False positive rate for prepared queries (0 = use 0.01 when enabled) |
| `--bloom-indexes-expected-keys` | uint | `0` | Expected unique index registry keys (0 = disabled by default) |
| `--bloom-indexes-fp-rate` | float64 | `0` | False positive rate for index registry entries (0 = use 0.01 when enabled) |

Bloom filters are disabled by default. Enable only the attribute types that avoid enough missing-key Pebble reads to justify the memory cost.

```bash
# Default config (all bloom filters disabled)
ledger-server run [other flags...]

# Example where live keys at rebuild plus additions before the next rebuild
# are capped at 25 million volumes and 250,000 metadata keys, plus 25% headroom
ledger-server run --bloom-volumes-expected-keys 32000000 \
  --bloom-metadata-expected-keys 320000 \
  [other flags...]

# Use a lower false-positive target only after measuring expensive misses
ledger-server run --bloom-volumes-expected-keys 32000000 \
  --bloom-volumes-fp-rate 0.001 \
  [other flags...]
```

Changing Bloom configuration purges the old blocks and triggers a full
asynchronous repopulation scan. While the filter is not ready, preloads safely
fall back to Pebble. See
[Deployment Profiles and Sizing](./deployment-profiles.md#enable-application-bloom-filters-only-with-a-cardinality-plan)
before choosing a capacity: a fixed-size filter needs either a reliable bound
between rebuilds or an explicit resize policy.

---

### Server `--hash-algorithm` Flag

Selects the hash function used for audit-chain integrity. This is a cluster-wide setting replicated via Raft.

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--hash-algorithm` | string | `blake3` | Hash algorithm for audit chain (`blake3` or `xxh3`) |

- **`blake3`** (default): Cryptographic hash, 32-byte output. Detects both corruption and intentional tampering.
- **`xxh3`**: Non-cryptographic hash (XXH3-128), 16-byte output. Detects corruption only.

The server rejects unsupported values before startup. `HASH_ALGORITHM` selects the same
setting through the environment; an explicit CLI flag takes precedence. Omitting the
setting or passing an empty value retains the `blake3` default.

Each audit entry records its algorithm in `hash_version`. After a committed configuration change, new entries use the selected algorithm; `store check` continues verifying earlier entries with their recorded algorithms.

```bash
# Use XXH3 for write-heavy workloads (e.g., blockchain ingestion)
ledger-server run --hash-algorithm xxh3 [other flags...]

# Default: BLAKE3
ledger-server run --hash-algorithm blake3 [other flags...]
```

---

### Server `--response-signing-key` Flag

Enables Ed25519 response signing. When configured, the server signs every `Log` in `ApplyResponse` messages so clients can verify the response is authentic.

| Flag | Default | Description |
|------|---------|-------------|
| `--response-signing-key` | | Path to Ed25519 seed file for response signing (empty = disabled) |

The seed file must contain 32 bytes (raw binary) or 64 hex characters. Generate one with `ledgerctl signing generate-key`.

```bash
# Generate a keypair for response signing
ledgerctl signing generate-key ./response-keys

# Start server with response signing
ledger-server run --response-signing-key ./response-keys/seed.hex [other flags...]

# Client-side: verify response signatures
ledgerctl --response-verify-key ./response-keys/pubkey.hex transactions create --ledger my-ledger --posting "world,bank,1000,USD"
```

With `--response-verify-key`, `transactions set-metadata`/`delete-metadata`,
`numscripts save`, prepared query create/update/delete, and query checkpoint
create/delete verify the returned Apply log signatures before reporting
success or reading returned fields such as a script name/version or checkpoint
ID. Verification also checks that each visible log matches the authenticated
payload. Missing or invalid signatures, signatures from another key, and
mismatched logs cause the command to fail. Without this flag, verification is
optional and unsigned responses remain accepted.

Verification happens after the mutation RPC completes. A verification failure
does not roll back the mutation; the client cannot authenticate its outcome.

Clients can also discover the server's public key via the `Discovery` RPC.

---

### Server Read Index Flags

The Pebble-based read index store is always active. An index builder tails the system logs and populates inverted indexes in a separate Pebble database. The read index is used for prepared queries and listing operations (accounts, transactions). Its own Pebble WAL is disabled because it is a derived view rebuilt from persisted business logs in the primary store, rather than from the Raft WAL.

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--read-index-dir` | string | `""` | Directory for the Pebble read index database (default: `<data-dir>/read-indexes/`) |
| `--read-index-batch-size` | int | `1000` | Log entries per write batch. Larger batches reduce flush frequency but use more memory per batch. |
| `--read-index-memtable-size` | ByteSize | `64Mi` | Read index memtable size |
| `--read-index-memtable-stop-writes-threshold` | int | `4` | Read index memtable count before stopping writes |
| `--read-index-cache-size` | ByteSize | `64Mi` | Read index block cache size |
| `--read-index-l0-compaction-threshold` | int | `4` | Read index L0 file count to trigger compaction |
| `--read-index-l0-stop-writes-threshold` | int | `12` | Read index L0 file count before stopping writes |
| `--read-index-lbase-max-bytes` | ByteSize | `512Mi` | Read index L1 max size |
| `--read-index-target-file-size` | ByteSize | `64Mi` | Read index SST file target size |
| `--read-index-bytes-per-sync` | ByteSize | `512Ki` | Read index bytes written before sync |
| `--read-index-max-concurrent-compactions` | int | `1` | Read index max concurrent compactions |
| `--read-index-compression` | string | `fastest,...,fast,fast,balanced` | Read index per-level compression L0-L6, comma-separated (`none\|snappy\|zstd\|fastest\|fast\|balanced\|good\|default`) |
| `--audit-index-batch-size` | int | `1000` | Audit entries per shared fold batch and per historical audit-field backfill batch (0 = default 1000). |

```bash
# Use default directory (<data-dir>/read-indexes/)
ledger-server run [other flags...]

# Use custom directory
ledger-server run --read-index-dir /ssd/read-indexes [other flags...]

# Increase read index cache for better read performance
ledger-server run --read-index-cache-size 128Mi [other flags...]
```

The index builder runs on ALL nodes (not just the leader), so follower nodes can
also serve prepared-query and indexed-list reads. The builder itself is
asynchronous. A live query waits for its read-index snapshot to cover the
request's pinned main-store horizon only when it actually consults an index
leaf: filtered account/transaction lists, every log list, and prepared queries
with a non-nil filter or a LOGS target. Unfiltered account/transaction lists and
matching unfiltered prepared queries use one main-store handle without an index
catch-up wait; point reads do not use the read index. Frozen checkpoint pairs do
not catch up, while `stale` skips only the Raft barrier and can still wait for
alignment on an indexed shape. The audit-search projection has the
filtered-read contract documented under `audit list`.

Offline read-index rebuild is not available in Ledger v3.0. A generic projection-rebuild mechanism is planned for a later release.

---

### Server Pebble Storage Flags

Tune the Pebble (LSM-tree) storage engine. Size flags accept Kubernetes-style quantities (e.g., `256Mi`, `1Gi`, `512Ki`).

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--pebble-memtable-size` | ByteSize | `256Mi` | Size of a single memtable |
| `--pebble-memtable-stop-writes-threshold` | int | `6` | Number of memtables before stopping writes |
| `--pebble-l0-compaction-threshold` | int | `4` | L0 file count to trigger compaction |
| `--pebble-l0-stop-writes-threshold` | int | `16` | L0 file count before stopping writes |
| `--pebble-lbase-max-bytes` | ByteSize | `2Gi` | Maximum size of L1 |
| `--pebble-cache-size` | ByteSize | `1Gi` | Block cache size |
| `--pebble-target-file-size` | ByteSize | `256Mi` | Target SST file size |
| `--pebble-bytes-per-sync` | ByteSize | `1Mi` | Bytes written before sync during flush/compaction |
| `--pebble-wal-bytes-per-sync` | ByteSize | `1Mi` | WAL bytes written before sync |
| `--pebble-max-concurrent-compactions` | int | `2` | Maximum concurrent compactions |
| `--pebble-wal-min-sync-interval` | duration | `0` | Minimum interval between WAL syncs (0 = immediate) |
| `--pebble-wal-failover-dir` | string | _(empty)_ | Secondary WAL directory for automatic failover on primary disk latency spikes. Set to a path on a different volume for best results. |
| `--pebble-compression` | string | `fastest,...,fast,fast,balanced` | Per-level compression L0-L6, comma-separated (`none\|snappy\|zstd\|fastest\|fast\|balanced\|good\|default`) |
| `--pebble-value-separation` | bool | `false` | Enable value separation (large values stored in blob files) |
| `--pebble-value-separation-min-size` | ByteSize | `256` | Minimum value size (bytes) for separation into blob files |
| `--pebble-value-separation-max-depth` | int | `4` | Max blob reference depth per SSTable |
| `--pebble-value-separation-rewrite-age` | duration | `1h` | Minimum blob file age before rewrite |
| `--pebble-value-separation-garbage-ratio` | float64 | `0.20` | Blob garbage ratio before rewrite (0.20 = 20%) |

Value separation moves large values into external blob files instead of storing them inline in SSTables. This reduces compaction I/O for write-heavy workloads at the cost of slightly higher read amplification.

```bash
# Enable value separation with defaults
ledger-server run --pebble-value-separation [other flags...]

# Tune value separation for larger values
ledger-server run --pebble-value-separation --pebble-value-separation-min-size 1Ki \
  --pebble-value-separation-garbage-ratio 0.10

# Use zstd compression on all levels
ledger-server run --pebble-compression "zstd,zstd,zstd,zstd,zstd,zstd,zstd" [other flags...]

# Per-level compression (L0-L6)
ledger-server run --pebble-compression "none,snappy,zstd,zstd,zstd,zstd,zstd" [other flags...]
```

---

### Server Advertised Addresses

For server startup, `--advertise-addr` supplies the host shared by the Raft
and service endpoints; `--grpc-port` supplies the service port. For example,
`--advertise-addr '[2001:db8::1]:7777' --grpc-port 8888` advertises
`[2001:db8::1]:8888` for public service RPCs. The peer service port defaults
to `--grpc-port + 1` (`8889` here); set `--grpc-peer-port` to override it.
The peer port must differ from the public gRPC, HTTP, and Raft bind ports.
See [deployment](deployment.md#command-structure).

### Server Raft Consensus Flags

Tune the Raft consensus layer. These flags control election timing, message sizes, compaction, and the propose queue.

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--raft-compaction-margin` | uint64 | `1000` | Minimum log entries between snapshots (0 = use default 1000) |
| `--maintenance-interval` | duration | `30s` | Interval for Raft WAL snapshots and compaction (0 = use default 30s) |
| `--raft-propose-queue-capacity` | int | `100` | Capacity of the propose queue (0 = use default 100) |
| `--raft-tick-interval` | duration | `100ms` | Interval between Raft ticks (0 = 100ms); must be at least 10ns when processing uses its default |
| `--raft-processing-tick-interval` | duration | `tick-interval/10` | Idle Ready polling interval, retained after Ready drains (0 = effective tick-interval/10) |
| `--raft-replay-batch-size` | int | `1000` | Number of entries per batch during spool replay (0 = use default 1000) |
| `--spool-segment-max-bytes` | ByteSize | `256Mi` | Maximum spool segment size before rotation/sealing (0 = use default 256Mi). Lower values seal (and thus prune) segments more often at the cost of more files |
| `--backup-max-segment-bytes` | ByteSize | `4Gi` | Deprecated legacy export setting; checkpoint backups do not use it |

Both intervals reject negative durations. With zero processing interval, positive
Raft ticks from `1ns` through `9ns` are rejected because division by ten would
produce a zero-duration ticker. An explicit positive processing interval permits
these tick values and remains in effect when Ready work drains. Zero Raft tick
retains the `100ms` default, so both zero values resolve to `100ms` / `10ms`.
Message and local-storage responses can trigger Ready immediately; this polling
interval does not pace every commit.

```bash
# Increase compaction margin for workloads with large snapshots
ledger-server run --raft-compaction-margin 5000 [other flags...]

# Smaller spool segments (rotate/seal more often, e.g. for chaos testing)
ledger-server run --spool-segment-max-bytes 256Ki [other flags...]

# More frequent maintenance (Pebble WAL sync, Raft snapshot, and compaction)
ledger-server run --maintenance-interval 15s [other flags...]

# Increase propose queue for high-throughput clusters
ledger-server run --raft-propose-queue-capacity 500 [other flags...]
```

---

### Server Raft Transport Flags

Configure the inter-node Raft transport layer. These flags control per-priority queue capacities and per-peer buffer sizes.

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--raft-transport-reception-queues` | int slice | `10,512,512` | Comma-separated list of reception queue capacities per priority |
| `--raft-transport-send-queues` | int slice | `10,512,512` | Comma-separated list of send queue capacities per priority |
| `--raft-transport-buffer-size` | ByteSize | `10Mi` | Per-peer send buffer capacity (0 = use default 10Mi) |

Each queue list must contain exactly three capacities for high, medium, and low priority. Negative capacities and values above 1,048,576 are rejected at startup.

```bash
# Custom queue capacities for the 3 priority levels
ledger-server run --raft-transport-reception-queues 32,512,1024 \
  --raft-transport-send-queues 32,512,1024 [other flags...]

# Increase per-peer buffer for large messages
ledger-server run --raft-transport-buffer-size 50Mi [other flags...]
```

---

### Server Caching Flags

Configure in-memory caches used by the FSM and Numscript parser.

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--cache-rotation-threshold` | uint64 | `1000` | Cache rotation threshold: number of Raft entries applied before rotating the FSM attribute cache generation (0 = use default 1000) |

The FSM attribute cache uses a two-generation scheme. The active generation rotates when the applied Raft index crosses a `cache-rotation-threshold` boundary. Higher values use more memory but reduce cache misses. This is a mutable cluster-wide setting: change it with the [rolling upgrade procedure](./cluster-operations.md#cluster-configuration-updates) so the leader propagates the new value deterministically through Raft.

Zero resolves to 1000 before the leader compares or proposes the desired
configuration. See the [zero-default rollout restrictions](./cluster-operations.md#zero-default-rollout-and-existing-committed-zero-entries)
when older binaries can still become leader or a zero value was already committed.

```bash
# Default: rotate every 1000 entries
ledger-server run [other flags...]

# Increase for workloads with high key reuse
ledger-server run --cache-rotation-threshold 5000 [other flags...]
```

---

### Server gRPC Flags

Configure gRPC server behavior.

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--grpc-compression` | bool | `false` | Enable gzip compression on gRPC calls |
| `--grpc-slow-threshold` | duration | `1s` | Duration above which a gRPC call is logged as slow |

```bash
# Enable gRPC compression for bandwidth-constrained networks
ledger-server run --grpc-compression [other flags...]

# Log gRPC calls slower than 500ms
ledger-server run --grpc-slow-threshold 500ms [other flags...]
```

---

### Server `--experimental-store-check` Flag

`--experimental-store-check` (`EXPERIMENTAL_STORE_CHECK`) defaults to `false`.
It enables the on-demand checker RPC on this node. See
[temporary activation](correctness.md#enable-the-experimental-store-checker).

### Server Query Profiling Flags

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--query-profile-threshold` | duration | `10ms` | Log and emit OTel attributes for reads whose total server-side handling exceeds this value (`0` disables) |

```bash
# Log reads slower than 50ms
ledger-server run --query-profile-threshold 50ms [other flags...]

# Disable the slow-read log entirely
ledger-server run --query-profile-threshold 0 [other flags...]
```

The threshold is compared against `server_duration_us + deliver_duration_us`: the
whole server-side handling of the read — authentication, filter compilation,
execution, response assembly, row serialisation and stream writes — excluding only
the caller-requested read barrier. It is not the query execution time alone, so a
read that spends its time authenticating, compiling a filter or serialising rows
is caught as well. (gRPC protobuf decode happens before the handler and is in
neither total.)

`0` disables the log. It does not mean "log everything": every duration is `>= 0`,
so a `0` threshold would otherwise match every single read.

Three things to know before tuning it:

- **The threshold covers more than query execution.** Authentication, filter
  compilation and response delivery can also cause a read to qualify.
- **Span attribute volume grows with it.** Each qualifying read attaches ~14
  timing attributes plus a rendered iterator-tree string to its OTel span, and
  that is gated only on the span being recorded, not on a log level. On a
  read-heavy deployment, raise the threshold (or set `0`) if span payload size
  matters more than the diagnostics.
- **A slow client can trip it**, because stream writes are included. The logged
  breakdown (`serverDurationUs` vs `deliverDurationUs` vs `firstRowDurationUs`)
  identifies which side was actually slow.

See [query-profile.md](../technical/architecture/subsystems/read-path/query-profile.md)
for the full phase model and what each duration includes.

---

### Server Admission Metrics Flag

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--admission-metrics` | bool | `false` | Enable admission metrics (histograms/counters in the admission hot path) |

Disabled by default to avoid contention under high concurrency. Enable for observability in staging or low-traffic environments.

```bash
ledger-server run --admission-metrics [other flags...]
```

---

### Server Health Check Flags

Configure disk-usage and clock-skew monitoring. The health checker runs on the cluster leader and polls all peer nodes at the configured interval. Disk-usage and clock-skew conditions gate **writes only** — a node that exceeds a threshold stays `Ready` and continues serving reads; only write commands are rejected.

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--health-check-interval` | duration | `30s` | Interval between health-check polls; must be greater than zero |
| `--health-wal-threshold` | float64 | `0.8` | WAL volume usage fraction (0.0–1.0) at which writes are blocked (high-water / block mark) |
| `--health-data-threshold` | float64 | `0.8` | Data volume usage fraction (0.0–1.0) at which writes are blocked (high-water / block mark) |
| `--health-wal-resume-threshold` | float64 | `0.75` | WAL volume usage fraction below which a blocked write gate re-opens (low-water / resume mark). Must be `< --health-wal-threshold` |
| `--health-data-resume-threshold` | float64 | `0.75` | Data volume usage fraction below which a blocked write gate re-opens (low-water / resume mark). Must be `< --health-data-threshold` |
| `--health-clock-skew-threshold` | duration | `500ms` | Maximum allowed clock skew between nodes before writes are blocked (0 to disable) |

#### Hysteresis (resume thresholds)

The block and resume thresholds form a hysteresis band that prevents rapid oscillation when disk usage hovers near the limit. Once the write gate opens (usage drops below the resume mark), it stays open until usage climbs back to the block mark.

```
writes blocked ──────────────── block mark (e.g. 0.80)
                    hysteresis band
writes resume ──────────────── resume mark (e.g. 0.75)
```

The constraint `resume < block` is validated at startup; the server refuses to start if either pair violates it.

The health checker only acts on valid samples no older than one minute. An
invalid, stale, or unreachable sample does not create a disk block by itself,
but it cannot clear an existing block; recovery requires fresh samples for all
volumes on every member in the committed Raft configuration. That configuration
defines the required peers, so a member missing from the gRPC connection pool is
considered unreachable. Valid WAL and data samples are evaluated independently.
After each leadership transition the disk verdict starts unknown and writes are
rejected until the new leader completes one cluster poll with fresh local WAL
and data samples. Fresh remote samples can block that initial verdict, but an
unavailable remote member does not create a permanent block without observed
high usage. Within the leadership term, invalid evidence still cannot clear an
observed block, and an older-term check cannot reopen the gate.

#### Write-gate error semantics

When the write gate is active, write commands are rejected with a structured gRPC/HTTP error:

| Condition | gRPC status | HTTP status | `ErrorInfo.reason` |
|-----------|-------------|-------------|-------------------|
| New leader has no fresh health verdict | `Unavailable` | 503 | none; retry after the first poll |
| Disk full (WAL or data volume at or above block mark) | `ResourceExhausted` | 429 | `WRITES_BLOCKED_DISK_FULL` |
| Clock skew (any peer exceeds `--health-clock-skew-threshold`) | `Unavailable` | 503 | `WRITES_BLOCKED_CLOCK_SKEW` |

The post-election unknown verdict rejects writes with a retryable `Unavailable`
status until fresh local evidence and the first cluster poll are available.
It does not claim that a disk is full without evidence.

The node remains `Ready` (gRPC health: `SERVING`) and continues to serve reads in both cases. Readiness is unaffected by disk usage and clock skew.

```bash
# Default: block at 80%, resume at 75%, check every 30s
ledger-server run [other flags...]

# Tighter band: block at 90%, resume at 85%
ledger-server run --health-wal-threshold 0.9 --health-wal-resume-threshold 0.85 \
  --health-data-threshold 0.9 --health-data-resume-threshold 0.85 [other flags...]

# More frequent health checks
ledger-server run --health-check-interval 10s [other flags...]

# Disable clock-skew gating
ledger-server run --health-clock-skew-threshold 0 [other flags...]
```

---

### Server Metrics Prefix Flag

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--otel-metrics-prefix` | string | `formance.ledger` | Namespace prepended to the server's own metric names (`none` to disable) |

The flag comes from the go-libs metrics module, like the other
`--otel-metrics-*` flags, and is also read from the
`OTEL_METRICS_PREFIX` environment variable. The ledger sets its
default to `formance.ledger`, following the OpenTelemetry
recommendation to namespace application-specific names.

The prefix is joined to every instrument the server's own code creates
(admission, cache, wal, raft, pebble, …) with a `.`:
`raft.fsm.logs_appended` is emitted as
`formance.ledger.raft.fsm.logs_appended`. OpenTelemetry
semantic-convention instrumentation (`http.*`, `rpc.*`, `go.*`,
`process.*`, `system.*`) records through the *global* MeterProvider,
which is never prefixed, so those names keep their canonical upstream
form.

The value is at most 64 characters of dot-separated segments made of
letters, digits and underscores, each starting with a letter and
ending with a letter or digit; an invalid value fails startup. Set it
to `none` (`--otel-metrics-prefix=none`, `OTEL_METRICS_PREFIX=none`
or the operator's `spec.monitoring.metrics.prefix: none`) to emit
unprefixed names. An explicit empty flag value has the same effect,
but an empty `OTEL_METRICS_PREFIX` environment variable is ignored.

Names are always emitted in OpenTelemetry dot notation. An
OTLP→Prometheus collector that sanitises dots stores them as
`formance_ledger_…`. The pre-built Grafana dashboards under
`misc/devenv/monitoring-dashboards/config/dashboards/` cover the
default prefix and `none`; see
[Monitoring](monitoring.md#naming-convention) for the matrix.

```bash
ledger-server run --otel-metrics-prefix=acme.ledger [other flags...]
```

---

### Server Snapshot Sync Flags

Configure the snapshot sync protocol used when new nodes join the cluster.

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--snapshot-session-ttl` | duration | `5m` | Server-side session TTL for snapshot sync (reaper cleans up expired sessions) |
| `--snapshot-parallelism` | int | `4` | Number of parallel file fetch workers during snapshot sync |
| `--snapshot-retry-count` | int | `5` | Session-level retry attempts for snapshot sync on transient errors |
| `--snapshot-file-retry-count` | int | `3` | Per-file retry attempts during snapshot sync on transient stream errors |

```bash
# Increase parallelism for faster node joins
ledger-server run --snapshot-parallelism 8 [other flags...]

# Longer session TTL for large snapshots
ledger-server run --snapshot-session-ttl 15m [other flags...]
```

---

### Server `--cluster-id` Flag

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--cluster-id` | string | `""` (required) | Cluster ID for inter-node communication validation |

Raft transport streams and the `ClusterBootstrapService` RPCs used by `--join`
carry the cluster ID as metadata; a call whose value does not match the
receiver's `--cluster-id` is rejected with `codes.PermissionDenied`. The
snapshot service relies on the cluster secret over TLS. During an `optional`
TLS migration, legacy plaintext peers are admitted without it.

**Joining fails fast on a cluster-id mismatch.** A node started with `--join`
and a `--cluster-id` the target cluster does not accept aborts immediately,
during peer discovery, instead of retrying forever:

```
cluster join rejected by node-1:7777: cluster ID mismatch (invalid cluster ID);
this node was started with --cluster-id "staging-ledger": set --cluster-id to
the value configured on the existing cluster nodes
```

---

### Server Backup Credentials Key Flag

`--backup-credentials-key` is separate from the Raft cluster secret. It accepts
a 32-byte AES-256-GCM key encoded as 64 hex characters. Configure the same
value on every node for backups that use explicit credentials. The operator generates a dedicated Kubernetes Secret and supplies
the flag through `BACKUP_CREDENTIALS_KEY`. Key rotation is not supported in
this version; preserve the key across node restarts and operator upgrades.

### Server Cluster Secret Flag

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--cluster-secret` | string | `""` | Shared secret for inter-node gRPC authentication. Requires TLS (`--tls-mode` other than `disabled`). Multi-node deployments must set it |

When `--cluster-secret` is set, inter-node gRPC calls over TLS (Raft transport,
snapshot transfer, cluster bootstrap, and follower-to-leader forwarding on the
dedicated peer service API) carry this shared secret as a transport
credential. Raft and bootstrap use the `authorization` metadata; the peer
service API uses `x-ledger-peer-auth`. The value must be the same on all nodes
in the cluster. During the `optional` rollout, connections to legacy
plaintext peers omit the secret and receive no forwarding trust.

`--cluster-secret` is not a `ledgerctl` credential. Calls to the public
service API with it are rejected; only the dedicated peer service API and the
Raft plane may use it. User JWTs remain in the standard `authorization`
metadata when a request is forwarded and are evaluated by the terminal node.

The cluster secret and `--auth-enabled` are separate mechanisms:

- `--auth-enabled` authenticates external clients on the service API with
  JWT or Ed25519 tokens.
- `--cluster-secret` authenticates nodes to each other. It is required when
  `--auth-enabled` is set, and `--auth-enabled` does not protect the Raft port.

The two flags interact in one place. When `--auth-enabled` is set, a follower
forwards writes to the leader with the original caller's identity. The leader
accepts that identity only from a peer that presents the cluster secret on the
service API. Authentication therefore fails at startup if `--auth-enabled` is
set without `--cluster-secret`, rather than allowing a partially configured
multi-node cluster to start.
The Kubernetes operator creates a random secret and injects `CLUSTER_SECRET`
into every pod whenever TLS is active (`optional` or `required`), whether
authentication is enabled or not. Manual deployments must set the flag
themselves.

When client authentication is disabled, caller attribution is derived
independently on each node; followers do not forward an auth-disabled snapshot.

**TLS is required when `--cluster-secret` is set.** The server refuses to start
if a cluster secret is configured without TLS (`--tls-cert-file` and
`--tls-key-file`), because the secret would be sent in plaintext otherwise.

**The Raft transport server enforces the secret on every TLS RPC.** When
`--cluster-secret` is set, the Raft gRPC server (transport stream + snapshot
service + the `ClusterBootstrapService` used by `--join`) installs a
server-side interceptor that rejects any call whose `authorization: Bearer …`
metadata does not match the configured secret with `codes.Unauthenticated`.
The `optional` listener also accepts legacy plaintext calls without the
secret until the rollout reaches `required`. The comparison is constant-time.
Leaving `--cluster-secret` empty preserves the
historical unauthenticated behavior for single-node setups; multi-node
deployments **MUST** set it. Without a secret, the Raft port has no
authentication. The `ClusterBootstrapService` checks only the `--cluster-id`
metadata, which is not a secret, so any client that can reach the port can
call `GetPeers` and `JoinAsLearner` and change cluster membership. Client JWTs do
not protect that port; `--auth-enabled` separately requires a cluster secret at startup.
Keep `--bind-addr` (default `0.0.0.0:7777`) off untrusted networks, or set a
secret.

Peer discovery also fails immediately when a discovered member has a missing or malformed 16-byte `instance_id`; retrying cannot repair this invalid cluster identity. Transient discovery failures still use exponential backoff.

**Joining fails fast on a TLS secret mismatch.** A node started with `--join`
over TLS against a cluster whose RaftServer requires a secret will **not** retry
indefinitely if its own secret is missing or wrong — that is a
misconfiguration, never a transient condition. The joining node's startup
aborts immediately with an actionable error instead of the raw gRPC status:

```
cluster join rejected by peer 1 (node-1:7777): inter-node authentication failed
(missing authorization metadata on Raft RPC); this node was started without
--cluster-secret, but the target cluster requires one: set --cluster-secret to
the value configured on the existing cluster nodes (and --tls-mode, which
--cluster-secret requires)
```

If the joining node *does* pass a secret but it does not match, the hint
instead tells you to verify the secret against the existing cluster nodes. The
Kubernetes operator injects the cluster secret for inter-node transport and
keeps it separate from user-facing `ledgerctl` credentials. Operator
maintenance commands use a scoped `Credentials` JWT instead.

```bash
ledger-server run --cluster-secret "my-cluster-secret" --auth-enabled \
  --tls-mode required \
  --tls-cert-file /etc/ledger/tls.crt --tls-key-file /etc/ledger/tls.key \
  [other flags...]
```

---

### Server TLS Flags

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--tls-mode` | string | `disabled` | TLS posture for inter-node and service gRPC: `disabled`, `optional` (cmux dual-listener used as a transitional state during a TLS toggle), or `required` (TLS only) |
| `--tls-cert-file` | string | `""` | Path to TLS certificate file (PEM). Required when `--tls-mode` is `optional` or `required` |
| `--tls-key-file` | string | `""` | Path to TLS private key file (PEM). Required when `--tls-mode` is `optional` or `required` |
| `--tls-ca-cert-file` | string | `""` | Path to CA certificate file (PEM). When set, the server verifies any presented client certificate against this CA |
| `--tls-require-client-cert` | bool | `false` | Reject inbound connections that do not present a CA-signed client certificate. Requires `--tls-ca-cert-file`. Defaults to `false`, which preserves the historical `VerifyClientCertIfGiven` posture (missing client certs fall through to cluster-secret / JWT auth) |

The cert, key, and CA files are watched with fsnotify and re-read with a 60s
polling fallback, so cert-manager rotations are picked up live for the server
leaf cert and the inbound trust pool without restarting the node. Outbound
`RootCAs` are frozen at credentials-creation time (gRPC clones the
`*tls.Config`); a CA-bundle rotation on the trust side still requires a
process restart on each client node.

`--tls-require-client-cert` is the opt-in switch to enforced mTLS. With it
set, peers without a valid CA-signed certificate are rejected at the TLS
layer before any application code runs. Without it (default), the configured
CA is used only to verify presented certs — clients without a cert are still
admitted and downstream auth (cluster-secret / JWT) decides.

```bash
# TLS required, optional client certs (default mTLS posture)
ledger-server run --tls-mode required \
  --tls-cert-file /etc/ledger/tls.crt --tls-key-file /etc/ledger/tls.key \
  --tls-ca-cert-file /etc/ledger/ca.crt [other flags...]

# TLS required + enforced mTLS (peers MUST present a CA-signed cert)
ledger-server run --tls-mode required \
  --tls-cert-file /etc/ledger/tls.crt --tls-key-file /etc/ledger/tls.key \
  --tls-ca-cert-file /etc/ledger/ca.crt --tls-require-client-cert [other flags...]
```

See [`docs/ops/tls-migration.md`](tls-migration.md) for the zero-downtime
on/off TLS toggle workflow.

---

### Server Scope Mapping Flag

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--auth-scope-mapping-file` | string | `""` | Path to JSON file mapping virtual scopes (e.g. `ledger:read`) to granular scopes |
| `--auth-anonymous-scopes` | string | `""` | Comma-separated granular scopes (or `*:read` / `*:write` wildcards) granted to requests that arrive without a bearer token |
| `--auth-discovery-timeout` | duration | `10s` | Bound the HTTP calls used for OIDC discovery and JWKS fetches (`0` = unbounded). Applies one operator-controlled timeout to both the discovery call and later JWKS key fetches. |

Allows expanding virtual scopes into granular Ledger scopes. For example, mapping `ledger:read` to scopes such as `ledger:ReadLedger` and `ledger:ReadTransaction`. Granular Ledger scopes use the `ledger:<Action><Resource>` shape. The mapping can also be provided via the `AUTH_SCOPE_MAPPING` environment variable (JSON string).

```bash
ledger-server run --auth-scope-mapping-file /etc/ledger/scope-mapping.json [other flags...]
```

#### Anonymous scopes (writes-only auth)

`--auth-anonymous-scopes` controls which scopes are granted to **unauthenticated requests** (no `Authorization` header). It is the supported mechanism for enabling auth on writes only:

```bash
ledger-server run --auth-enabled --auth-issuer https://auth.example.com \
  --tls-mode required --tls-cert-file /etc/ledger/tls.crt --tls-key-file /etc/ledger/tls.key \
  --cluster-secret "$CLUSTER_SECRET" \
  --auth-anonymous-scopes "*:read"
```

With this configuration:

- A read request without a token receives all granular read scopes matched by `*:read` and is allowed.
- A read request with a **malformed/expired/invalid** token is rejected with `401` (a broken token is still treated as a client error — it is not silently ignored).
- A write request without a token is rejected with `401` (anonymous scopes do not cover writes).
- A write request with a valid token is allowed iff the token carries the required write scope (unchanged behavior).

The same effect can be obtained by setting the `anonymous` key in the scope mapping JSON:

```json
{ "anonymous": ["*:read"] }
```

When `--auth-anonymous-scopes` is omitted (default), the historical strict behavior is preserved: every request must authenticate.

---

### Server Flight Recorder Flags

The flight recorder continuously buffers Go runtime trace data in memory. While enabled, `GET /debug/flight-recorder` downloads a snapshot of that buffer. It does not automatically capture errors or slow requests and does not retain OpenTelemetry spans.

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--flight-recorder-enabled` | bool | `false` | Enable the runtime flight recorder (continuous trace buffering) |
| `--flight-recorder-min-age` | duration | `5s` | Minimum duration of trace data retained in the flight recorder buffer |
| `--flight-recorder-max-bytes` | ByteSize | `10Mi` | Maximum memory for the flight recorder buffer |

```bash
# Enable flight recorder with defaults
ledger-server run --flight-recorder-enabled [other flags...]

# Enable with larger buffer
ledger-server run --flight-recorder-enabled --flight-recorder-max-bytes 50Mi --flight-recorder-min-age 30s [other flags...]
```

---

### Server Trace Sampling

Tracing uses standard OpenTelemetry SDK head sampling. With no sampler settings,
the default remains `parentbased_always_on`: root spans are sampled, while
children follow their parent's sampled flag.

| Flag | Environment | Default | Description |
| ---- | ----------- | ------- | ----------- |
| `--trace-sampler` | `TRACE_SAMPLER` | unset | Standard SDK sampler policy; replaces the raw SDK sampler pair when selected. |
| `--trace-sampler-arg` | `TRACE_SAMPLER_ARG` | unset | Explicit finite sampling probability in `[0,1]` for ratio policies. |

Supported policies are `always_on`, `always_off`, `traceidratio`,
`parentbased_always_on`, `parentbased_always_off`, and
`parentbased_traceidratio`. The two ratio policies require an explicit argument;
other policies reject an argument. An argument without a policy, an unknown
policy, NaN, infinity, or a ratio outside `[0,1]` fails server startup, even when
export is disabled. Names use the lowercase spellings above.

```bash
ledger-server run --trace-sampler=parentbased_traceidratio --trace-sampler-arg=0.1 [other flags...]
```

CLI flags override their corresponding `TRACE_SAMPLER*` environment values.
When either typed setting is selected, this pair replaces both raw
`OTEL_TRACES_SAMPLER` and `OTEL_TRACES_SAMPLER_ARG` values: arguments are never
inherited from the raw pair. With neither typed setting selected, the SDK reads
the raw variables directly and retains its standard defaults and fallback
behavior, including a missing ratio argument defaulting to `1.0`.

Use `always_on` with the exporter and endpoint enabled when collector-side tail
sampling or complete span-derived metrics are required:

```bash
export OTEL_TRACES_SAMPLER=always_on
# Alternatively: ledger-server run --trace-sampler=always_on [other flags...]
```

Head sampling reduces recording/export volume but may discard child spans before
a later parent error exists. It cannot recover them when that error is recorded,
and it biases downstream span-derived counts, error rates and latency metrics.
The collector owns error/success retention and must compute complete span metrics
before sampling. Ledger keeps no local OpenTelemetry span-retention buffer for
error-aware sampling. The separate, opt-in [Flight Recorder](#server-flight-recorder-flags)
buffers Go runtime trace data in memory; it does not retain OpenTelemetry spans
or recover spans discarded by head sampling.

The former `--trace-sampling-enabled` and `--trace-sampling-success-ratio` flags,
`TRACE_SAMPLING_ENABLED`, and `TRACE_SAMPLING_SUCCESS_RATIO` remain unsupported.
See [deployment](deployment.md#collector-side-trace-sampling) for the typed
Operator configuration. These server flags do not configure the independent
`ledgerctl` client tracer.

---

### Server OTLP Logs Flags

Configure OpenTelemetry log export.

Logs share `--otel-service-name`, build version metadata, and
`--otel-resource-attributes` with traces and metrics. See
[shared telemetry resource](monitoring.md#shared-telemetry-resource) for defaults
and attribute precedence.

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--otel-logs-exporter` | string | `""` | OpenTelemetry logs exporter |
| `--otel-logs-exporter-otlp-mode` | string | `grpc` | OpenTelemetry logs OTLP exporter mode (`grpc\|http`) |
| `--otel-logs-exporter-otlp-endpoint` | string | `""` | OpenTelemetry logs OTLP endpoint (`host:port`) |
| `--otel-logs-exporter-otlp-insecure` | bool | `false` | OpenTelemetry logs OTLP insecure (no TLS) |

```bash
# Export logs to a gRPC OTLP collector
ledger-server run --otel-logs-exporter otlp \
  --otel-logs-exporter-otlp-endpoint localhost:4317 \
  --otel-logs-exporter-otlp-insecure [other flags...]

# Export logs to an HTTP OTLP collector
ledger-server run --otel-logs-exporter otlp \
  --otel-logs-exporter-otlp-mode http \
  --otel-logs-exporter-otlp-endpoint localhost:4318 \
  --otel-logs-exporter-otlp-insecure [other flags...]
```

---

### Server Pyroscope Flags (build tag: `pyroscope`)

Continuous profiling via Pyroscope. Only available when the binary is built with the `pyroscope` build tag (`just build-full` or `go build -tags pyroscope`).

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--pyroscope-enabled` | bool | `false` | Enable Pyroscope continuous profiling |
| `--pyroscope-server-address` | string | `http://localhost:4040` | Pyroscope server address |
| `--pyroscope-application-name` | string | `""` | Application name for Pyroscope (defaults to service name) |
| `--pyroscope-auth-token` | string | `""` | Authentication token for Pyroscope (for Grafana Cloud) |
| `--pyroscope-tenant-id` | string | `""` | Tenant ID for multi-tenant Pyroscope (for Grafana Cloud) |
| `--pyroscope-basic-auth-user` | string | `""` | Basic auth username for Pyroscope |
| `--pyroscope-basic-auth-password` | string | `""` | Basic auth password for Pyroscope |
| `--pyroscope-upload-rate` | duration | `15s` | Profile upload rate |
| `--pyroscope-tags` | string slice | `[]` | Additional tags for profiles (format: `key=value`, repeatable). The server sets `k8s_namespace_name`, `formance_ledger_cluster_name` and `formance_ledger_node_id` from the matching OTel resource attributes; these override user tags of the same name |
| `--pyroscope-profile-types` | string slice | all types | Profile types to enable (`cpu,alloc_objects,alloc_space,inuse_objects,inuse_space,goroutines,mutex_count,mutex_duration,block_count,block_duration`) |
| `--pyroscope-mutex-profile-fraction` | int | `5` | Mutex profile fraction (0 to disable) |
| `--pyroscope-block-profile-rate` | int | `5` | Block profile rate (0 to disable) |
| `--pyroscope-disable-gc-runs` | bool | `false` | Disable automatic GC runs between heap profile uploads |

```bash
# Enable Pyroscope with local server
ledger-server run --pyroscope-enabled --pyroscope-server-address http://pyroscope:4040 [other flags...]

# Enable Pyroscope with Grafana Cloud
ledger-server run --pyroscope-enabled \
  --pyroscope-server-address https://profiles-prod-001.grafana.net \
  --pyroscope-auth-token "glc_xxx" \
  --pyroscope-tenant-id "12345" [other flags...]

# Only CPU and allocation profiling
ledger-server run --pyroscope-enabled --pyroscope-profile-types cpu,alloc_space [other flags...]
```

---

### Server Authentication Flags

Enable JWT/OIDC authentication with scope-based authorization. See [Authentication Guide](authentication.md) for full details.

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--auth-enabled` | bool | `false` | Enable JWT authentication and scope-based authorization. Requires `--tls-mode=required` — rejected with `--tls-mode=disabled` or `--tls-mode=optional` (`optional` still accepts plaintext client connections) |
| `--auth-issuer` | string | `""` | OIDC issuer URL (used for discovery and token validation) |
| `--auth-issuers` | string slice | `[]` | Additional trusted OIDC issuer URLs, comma-separated (env `AUTH_ISSUERS`). Merged with `--auth-issuer` |
| `--auth-service` | string | `""` | Service name prefix for scopes (e.g., `ledger` for `ledger:read`) |
| `--auth-read-key-set-max-retries` | int | `10` | Maximum retries when fetching the JWKS key set |
| `--auth-ed25519-keys` | string | `""` | Path to JSON file with Ed25519 public keys and scopes (auto-enables auth unless `--auth-enabled=false` is explicit) |

```bash
# Start server with OIDC authentication
ledger-server run \
  --auth-enabled \
  --auth-issuer https://auth.example.com \
  --auth-service ledger \
  [other flags...]

# Start server with Ed25519 key-based authentication
ledger-server run \
  --auth-ed25519-keys auth-keys.json \
  [other flags...]
```

When enabled, the server performs OIDC discovery, downloads the JWKS, and validates JWT signatures, issuer, and expiration on every request. By default, tokens may use the virtual scopes `ledger:read`, `ledger:write`, and `ledger:admin`, which expand to granular `ledger:<Action><Resource>` scopes.

When `--auth-ed25519-keys` is set, both OIDC and Ed25519 authentication can coexist. See [Authentication Guide](authentication.md) for full Ed25519 setup instructions.

---

## Connection Examples

### Local Development

```bash
# Connect to local server (default)
ledgerctl ledgers list

# Explicit local connection
ledgerctl --server localhost:8888 --insecure ledgers list
```

### Remote Server with TLS

```bash
# Connect to remote server with TLS (default, uses system CA pool)
ledgerctl --server ledger.example.com:443 ledgers list

# Connect with a custom CA certificate (e.g., self-signed or internal CA)
ledgerctl --server ledger.example.com:8888 --tls-ca-cert /path/to/ca.pem ledgers list
```

### Remote Server without TLS

```bash
# Connect to remote server without TLS
ledgerctl --server ledger.example.com:8888 --insecure ledgers list
```

---

## Numscript Support

Use `ledgerctl numscripts execute --file` to run a Numscript. Account interpolation, asset colors, mid-script calls, `get_amount()`, and `get_asset()` are enabled without a feature pragma. Asset scaling and scope-qualified balances and metadata are rejected by Ledger's runtime.

For complete documentation, see:
- [Numscript Guide](../technical/contributing/numscript.md) - Complete guide with all features
- [Numscript Examples](../../misc/numscript/examples/README.md) - Ready-to-use scripts

### Available Features

| Feature | Description |
|---------|-------------|
| Account Interpolation | Dynamic addresses like `@escrow:$order_id` |
| Asset Colors | Track fund origins with colored assets |
| Get Amount/Asset | Extract components from monetary values |
| Mid-Script Calls | Query balances during execution |
| OneOf Selector | Conditional routing based on availability |
| Overdraft Function | Dynamic overdraft calculation |

### Variable Types

| Type | Format | Example |
|------|--------|---------|
| Account | `segment:segment:...` (without @) | `users:alice`, `bank` |
| Monetary | `ASSET/PRECISION AMOUNT` | `USD/2 100`, `EUR/2 5000` |
| String | Plain text | `order123` |

### Example Workflow

```bash
# 1. Create a ledger
ledgerctl ledgers create demo

# 2. Fund the bank from world
ledgerctl numscripts execute --ledger demo \
  --file misc/numscript/examples/world_funding.num \
  --var "destination=bank" \
  --var "amount=USD/2 100000"

# 3. Transfer to a user
ledgerctl numscripts execute --ledger demo \
  --file misc/numscript/examples/simple_transfer.num \
  --var "source=bank" \
  --var "destination=users:alice" \
  --var "amount=USD/2 1000"

# 4. Check balances
ledgerctl accounts get bank --ledger demo
ledgerctl accounts get users:alice --ledger demo
```

---

## Output Formats

### Table (default)

Human-readable tabular format, suitable for interactive use.

```bash
ledgerctl ledgers list
```

```
ID  NAME        CREATED AT
--  ----        ----------
1   my-ledger   2026-02-06T10:30:00Z
2   test        2026-02-06T11:00:00Z
```

### JSON

Machine-readable JSON format, suitable for scripting.

```bash
ledgerctl ledgers list --json
```

```json
{
  "my-ledger": {
    "id": 1,
    "name": "my-ledger",
    "createdAt": "2026-02-06T10:30:00Z"
  }
}
```

---

## Environment Variables

Global flags can be set via environment variables:

| Environment Variable | Flag |
|---------------------|------|
| `LEDGERCTL_PROFILE` | `--profile` |
| `LEDGERCTL_SERVER` | `--server` |
| `LEDGERCTL_INSECURE` | `--insecure` |
| `LEDGERCTL_TLS_CA_CERT` | `--tls-ca-cert` |
| `LEDGERCTL_CONSISTENCY` | `--consistency` |
| `LEDGERCTL_AUTH_TOKEN` | `--auth-token` |
| `LEDGERCTL_SIGNING_KEY` | `--signing-key` |
| `LEDGERCTL_SIGNING_KEY_ID` | `--signing-key-id` |
| `LEDGERCTL_RESPONSE_VERIFY_KEY` | `--response-verify-key` |
| `LEDGERCTL_RESULT_FILE` | `--result-file` |

```bash
export LEDGERCTL_SERVER=ledger.example.com:443
export LEDGERCTL_INSECURE=false
export LEDGERCTL_TLS_CA_CERT=/path/to/ca.pem
ledgerctl ledgers list
```

Command-specific flags use the same `LEDGERCTL_` prefix with the flag name
uppercased and hyphens replaced by underscores (for example,
`LEDGERCTL_MODE` for `--mode`). Environment values never mark a flag as
explicitly changed, so a command-line flag always takes precedence. Safety
flags such as `--force` and `--yes` are intentionally CLI-only; `FORCE`, `YES`,
and their prefixed forms are ignored. The backup commands additionally retain
the documented `S3_ACCESS_KEY_ID` and `S3_SECRET_ACCESS_KEY` aliases for
Kubernetes Secret-backed Jobs.

---

## Event Sinks

Manage event sinks (NATS, ClickHouse, Kafka, HTTP, Databricks) that receive domain events derived from the global log.

**Aliases:** `sinks`

### `events list`

List all configured event sinks and their current status (cursor position, errors).
The human view shows `pending` while a sink has no error and its cursor is 0,
`healthy` when its cursor has advanced without a recorded error, and the current
error when startup or delivery fails. `healthy` reports observed processing
progress, not proof of external delivery: internal or filtered logs can advance
the cursor without a publish. The human view also shows the error occurrence time.
Startup errors clear after the sink starts successfully.
Human, JSON, YAML, and JSON result-file output mask credentials embedded in
NATS, HTTP, and ClickHouse URLs. Connection details and usernames paired with
passwords remain visible. HTTP endpoints use the shared sensitive-URL policy:
passwords, passwordless userinfo tokens, and credential query values such as
`access_token` display as `xxxxx`; harmless query controls remain visible.
NATS and ClickHouse credentials display as `****`.

```bash
ledgerctl events list
```

**Aliases:** `ls`, `sinks`

| Flag | Default | Description |
|------|---------|-------------|
| `--timeout` | `10s` | Request timeout |

### `events add-sink`

Add a named event sink configuration. An existing name is rejected; the configuration is replicated via Raft consensus.

After a successful update, the displayed configuration applies the same URL
credential masking as `events list`; the submitted configuration is unchanged.
This applies to human, JSON, YAML, and JSON result-file output. JSON, YAML,
and JSON result-file output represent HTTP HMAC secrets with `(set)` / `(none)`
presence markers. Human output shows `Secret: (set)` when configured and
omits the Secret row when no HMAC secret is set.

Currently supported sink types: **NATS JetStream**, **ClickHouse**, **Kafka**, **HTTP**, **Databricks**.

Use `--kafka-sasl-credentials-stdin` to keep credentials out of process arguments.
Supply one JSON object such as `{"username":"producer","password":"example"}` and close stdin.
Ledger still replicates the credentials in the sink configuration. Upgrade
`ledgerctl` before using this flag. Existing flag-based commands remain valid.

RC.7 NATS sinks publish audit envelopes to `{topic}.audit`. Configure stream
filters, consumer filters and permissions for that subject. The payload retains
the original ledger names and can carry logs for several ledgers in one entry.
See the [NATS routing contract](../technical/architecture/subsystems/events-mirror/events.md#nats-audit-routing).

```bash
# Add a NATS sink with default settings
ledgerctl events add-sink --name primary --nats-url nats://localhost:4222 --nats-topic ledger.events

# Add a NATS sink with custom batch settings and protobuf format
ledgerctl events add-sink --name primary --nats-url nats://localhost:4222 --nats-topic ledger.events \
  --format protobuf --batch-size 128 --batch-delay-ms 50

# Add a ClickHouse sink for analytics
ledgerctl events add-sink --name analytics --clickhouse-dsn clickhouse://user:pass@localhost:9000/db

# Add a ClickHouse sink with custom table name
ledgerctl events add-sink --name analytics --clickhouse-dsn clickhouse://user:pass@localhost:9000/db --clickhouse-table my_events

# Add a Kafka sink
ledgerctl events add-sink --name streaming --kafka-brokers localhost:9092 --kafka-topic ledger-events

# Add a Kafka sink with SASL authentication
ledgerctl events add-sink --name streaming --kafka-brokers broker1:9092,broker2:9092 --kafka-topic ledger-events \
  --kafka-tls --kafka-sasl-mechanism SCRAM-SHA-256 --kafka-sasl-credentials-stdin < credentials.json

# Add an HTTP webhook sink
ledgerctl events add-sink --name webhook --http-endpoint https://example.com/webhooks/ledger

# Add an HTTP webhook sink with HMAC signature verification
ledgerctl events add-sink --name webhook --http-endpoint https://example.com/webhooks/ledger --http-secret my-secret
```

**Alias:** `add`

| Flag | Default | Description |
|------|---------|-------------|
| `--name` | *(required)* | Unique name for this sink |
| `--controller-id` | | Opaque EventSink controller identity (CR UID); omit for a manually managed sink |
| `--nats-url` | | Comma-separated NATS server URLs, each with `nats://`, `tls://`, `ws://` or `wss://` (required for NATS sinks) |
| `--nats-topic` | | NATS topic/subject for events (required for NATS sinks) |
| `--clickhouse-dsn` | | ClickHouse URL with `clickhouse://`, `http://` or `https://` (required for ClickHouse sinks, e.g. `clickhouse://user:pass@host:9000/db`) |
| `--clickhouse-table` | `ledger_audit_events` | ClickHouse table name |
| `--kafka-brokers` | | Kafka broker addresses (comma-separated, required for Kafka sinks) |
| `--kafka-topic` | | Kafka topic name (required for Kafka sinks) |
| `--kafka-max-message-bytes` | `0` (1 MiB) | Kafka producer record size limit in bytes. See [Kafka message size](../technical/architecture/subsystems/events-mirror/events.md#kafka-message-size). |
| `--kafka-tls` | `false` | Enable TLS for Kafka connection |
| `--kafka-sasl-mechanism` | | Kafka SASL mechanism (`PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`) |
| `--kafka-sasl-username` | | Kafka SASL username |
| `--kafka-sasl-password` | | Kafka SASL password |
| `--kafka-sasl-credentials-stdin` | `false` | Read one JSON object with nonempty `username` and `password` strings. Requires `--kafka-sasl-mechanism` and excludes the SASL username and password flags. |
| `--http-endpoint` | | HTTP webhook endpoint URL (required for HTTP sinks) |
| `--http-secret` | | HMAC-SHA256 secret for `X-Webhook-Signature` header |
| `--databricks-host` | | Databricks SQL warehouse host (required for Databricks sinks) |
| `--databricks-http-path` | | Databricks SQL warehouse HTTP path (required for Databricks sinks) |
| `--databricks-token` | | Databricks personal access token — mutually exclusive with `--databricks-client-id`/`--databricks-client-secret` |
| `--databricks-client-id` | | Databricks OAuth M2M service principal client ID — mutually exclusive with `--databricks-token` |
| `--databricks-client-secret` | | Databricks OAuth M2M service principal client secret — mutually exclusive with `--databricks-token` |
| `--databricks-catalog` | | Databricks Unity Catalog name (required for Databricks sinks) |
| `--databricks-schema` | | Databricks schema name (required for Databricks sinks) |
| `--databricks-table` | `ledger_audit_events` | Databricks table name |
| `--databricks-port` | `443` | Databricks SQL warehouse port |
| `--format` | `json` | Event serialization format (`json` or `protobuf`) |
| `--batch-size` | `0` | Max events per batch (0 = effective default 64) |
| `--batch-delay-ms` | `0` | Max delay before flush in ms (0 = effective default 10) |
| `--event-types` | | Selects the whole audit entry if any log matches (empty = all entries) |
| `--timeout` | `10s` | Request timeout |

You must specify exactly one sink type: NATS (`--nats-url` + `--nats-topic`), ClickHouse (`--clickhouse-dsn`), Kafka (`--kafka-brokers` + `--kafka-topic`), HTTP (`--http-endpoint`), or Databricks (`--databricks-host` + `--databricks-http-path` + `--databricks-catalog` + `--databricks-schema` + one of `--databricks-token` for PAT or `--databricks-client-id`/`--databricks-client-secret` for OAuth M2M).

The HTTP sink sends one POST per selected audit entry. The
[webhook headers](../technical/architecture/subsystems/events-mirror/events.md#http-webhook-details)
include `X-Event-Version` and `X-Audit-Sequence`. Set `--http-endpoint` to the
final URL and return a 2xx response to
[acknowledge delivery](../technical/architecture/subsystems/events-mirror/events.md#http-acknowledgement-and-redirects).

### Analytical sink upgrade

Create a fresh destination table for each bucket's RC.7 stream. ClickHouse and
Databricks default to `ledger_audit_events`. If that name is already in use,
set `--clickhouse-table` or `--databricks-table` to a new name. The new tables
use `audit_sequence`, `date`, and `data`. Keep legacy per-log tables available
for historical reads and point new consumers at the audit tables.
See [analytical sink details](../technical/architecture/subsystems/events-mirror/events.md#analytical-sink-details).

### `events remove-sink`

Remove a named event sink. If this is the last sink, event emission is implicitly disabled. With `--controller-id`, removal succeeds only if the current Raft-applied configuration carries the exact same identity; a missing sink or different owner returns an error without removing anything. Omit the flag for ordinary unconditional removal.

```bash
ledgerctl events remove-sink --name primary
ledgerctl events remove-sink --name primary --controller-id <event-sink-cr-uid>
```

**Aliases:** `rm`, `delete-sink`

| Flag | Default | Description |
|------|---------|-------------|
| `--name` | *(required)* | Name of the sink to remove |
| `--controller-id` | | Require the current sink to belong to this controller before removal |
| `--timeout` | `10s` | Request timeout |

See [Event System Architecture](../technical/architecture/subsystems/events-mirror/events.md) for details on the event system design.

---

### upgrade

Self-update `ledgerctl` to the latest version from GitHub releases. Downloads the archive, verifies the SHA256 checksum, and replaces the installed binary.

This command does not select a version matching a target server. If a business
command reports a protocol mismatch, obtain the CLI distributed with that server
build; upgrading to the channel's latest release can leave the mismatch in place.

```bash
ledgerctl upgrade [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--channel` | `nightly` | Release channel: `nightly` or `stable` |
| `--force` | `false` | Upgrade even if already on the latest version |
| `--dry-run` | `false` | Check for updates without installing |

**Behavior:**
- Downloads the latest release from `formancehq/ledger` GitHub releases
- Verifies the archive's SHA256 checksum against `checksums.txt`
- Extracts `ledgerctl` from the Linux/macOS tarball or `ledgerctl.exe` from the Windows ZIP archive, then replaces the current binary
- On Windows, keeps the previous executable as `ledgerctl.exe.old` because the running executable cannot be replaced in place. If an upgrade is interrupted and `ledgerctl.exe` is missing, rename `ledgerctl.exe.old` back to `ledgerctl.exe`.
- If the current version is `dev` (built without ldflags), warns and requires `--force`

**Channels:**
- **`nightly`** (default): The rolling nightly build, tagged `nightly` on GitHub. Version format: the SemVer development version of the `main` commit, `X.Y.Z-dev.N.gSHA` or `X.Y.Z-P.dev.N.gSHA` (RFC-0013); builds made before RFC-0013 report `nightly-<shortcommit>`.
- **`stable`**: The latest final release matching the running binary's major version. Drafts and prereleases are excluded. Until the first final release for that major exists, the command returns an error and `nightly` must be used.

**Example:**

```bash
# Check for nightly updates (default channel)
ledgerctl upgrade --dry-run

# Upgrade to the latest nightly build
ledgerctl upgrade

# Upgrade to the latest stable release
ledgerctl upgrade --channel stable

# Force upgrade even if already up to date
ledgerctl upgrade --force
```

### backup list

List terminal backup jobs in the cluster's retained history, newest first:

```bash
ledgerctl backup list
ledgerctl backup list --limit 20 --json
```

`--limit 0` (the default) returns all retained entries; a larger limit is
capped by the committed backup history limit. The table shows the job ID,
status, destination bucket, executor node, reused/total SST
count, and bytes uploaded by that job. `--json` and `--yaml`
include all recorded counters, applied indexes, and failure messages.
History is cluster-local and does
not enumerate restorable object-store backups; see
[backup retention](backup-restore.md#long-term-retention).

### backup status

Read an active or retained backup by the ID returned by `store backup`:

```bash
ledgerctl backup status <backup-id>
ledgerctl backup status <backup-id> --json
```

The status is `running`, `publishing`, `complete`, or `failed`. Counts and
bytes are final on completion; intermediate upload progress is not reported.
Terminal jobs disappear after the configured history limit prunes them.

### query-checkpoint

Manage query checkpoints — coordinated snapshots of both the main store and the read index for point-in-time queries.

**Aliases:** `qcp`

**Subcommands:**

| Subcommand | Description |
|------------|-------------|
| `create` | Create a coordinated checkpoint of main and read index stores |
| `delete` | Delete a query checkpoint |
| `list` | List all query checkpoints |
| `info` | Show detailed information about a query checkpoint |
| `set-schedule` | Set a cron schedule for automatic checkpoint creation |
| `delete-schedule` | Remove the automatic checkpoint schedule |
| `get-schedule` | Show the current checkpoint schedule |

#### query-checkpoint create

Create a query checkpoint via Raft consensus. The checkpoint captures a physical Pebble snapshot of both the main store and the read index, enabling point-in-time queries.

```bash
ledgerctl query-checkpoint create [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--json` | `false` | Output as JSON |
| `--yaml` | `false` | Output as YAML |
| `--timeout` | `10s` | Request timeout |

**Behavior:**
- Submits a `create_query_checkpoint` action through `BucketService.Apply`, so the batch honours `--signing-key` like any other write
- Routes through Raft so the checkpoint is replicated to all nodes
- The FSM commits pending state and creates a main store Pebble checkpoint; the read index checkpoint is materialized by the index builder on each replica
- A newly executed creation waits for the serving node's read-index marker, unless concurrent deletion supersedes it. If the checkpoint remains live, a point-in-time read there succeeds immediately
- A retry with the same `--idempotency-key` returns the historical result without waiting or recreating the checkpoint, even if the original call is still materializing or the checkpoint has been deleted
- Reports the checkpoint id and max sequence; `--json` emits `{"checkpointId":…,"maxSequence":…}` unchanged
- Checkpoints are stored under `{dataDir}/query-checkpoints/{id}/main/` and `{dataDir}/query-checkpoints/{id}/readindex/`
- Not cleaned up on restart — use `query-checkpoint delete` to remove

**Example:**

```bash
# Create a query checkpoint
ledgerctl query-checkpoint create

# Output as JSON (for scripting)
ledgerctl query-checkpoint create --json

# Short form
ledgerctl qcp create
```

#### query-checkpoint delete

Delete a previously created query checkpoint by its ID.

```bash
ledgerctl query-checkpoint delete <checkpoint-id>
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--timeout` | `10s` | Request timeout |

**Behavior:**
- Submits a `delete_query_checkpoint` action through `BucketService.Apply`, so the batch honours `--signing-key` like any other write

**Example:**

```bash
ledgerctl query-checkpoint delete 1
```

#### query-checkpoint list

List all existing query checkpoints.

**Aliases:** `ls`

```bash
ledgerctl query-checkpoint list [flags]
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--json` | `false` | Output as JSON |
| `--yaml` | `false` | Output as YAML |
| `--timeout` | `10s` | Request timeout |

**Example:**

```bash
ledgerctl query-checkpoint list
ledgerctl query-checkpoint list --json
ledgerctl qcp ls
```

#### query-checkpoint info

Show detailed information about a specific query checkpoint.

```bash
ledgerctl query-checkpoint info <checkpoint-id>
```

**Flags:**

| Flag | Default | Description |
|------|---------|-------------|
| `--json` | `false` | Output as JSON |
| `--yaml` | `false` | Output as YAML |
| `--timeout` | `10s` | Request timeout |

**Example:**

```bash
ledgerctl query-checkpoint info 1
```

#### query-checkpoint set-schedule

Set a cron schedule for automatic query checkpoint creation. The schedule is stored in Raft and takes effect immediately on the leader.

A parsed expression with no next occurrence, such as `0 0 31 2 *` (31 February),
is rejected with `INVALID_CRON_EXPRESSION`. Nonpositive `@every` intervals,
such as `@every 0s` and `@every -1h`, receive the same error. A previously
stored expression with no next occurrence or a nonpositive `@every` interval
remains visible through `get-schedule`, but upgraded nodes
log an error and leave automatic creation disabled until it is replaced or
deleted. Existing checkpoints remain available and still count toward the
limit. If the limit is already full, delete unneeded checkpoints before creating
another. During a rolling upgrade, delete the impossible schedule first: an
older leader can still create checkpoints in a loop. Positive intervals of less
than one second are rounded up to one second; frequent valid schedules can
still reach the live-checkpoint limit.

```bash
ledgerctl query-checkpoint set-schedule <cron-expression>
```

| Flag | Required | Description |
|------|----------|-------------|
| `--timeout` | No | Request timeout (default: 10s) |

The cron expression uses the standard 5-field format (`minute hour day-of-month month day-of-week`) or the extended 6-field format with an optional leading seconds field (`second minute hour day-of-month month day-of-week`).

The expression may start with `TZ=UTC ` or `CRON_TZ=UTC `. Admission rejects
any other time zone prefix with `INVALID_CRON_EXPRESSION`. Without a prefix,
the leader evaluates the schedule in its local time zone.

**Examples:**

```bash
# Create a checkpoint every day at midnight
ledgerctl query-checkpoint set-schedule "0 0 * * *"

# Create a checkpoint every hour
ledgerctl query-checkpoint set-schedule "0 * * * *"

# Create a checkpoint every 30 seconds (6-field format)
ledgerctl query-checkpoint set-schedule "*/30 * * * * *"
```

#### query-checkpoint delete-schedule

Remove the cron schedule for automatic query checkpoint creation, disabling automatic creation.

```bash
ledgerctl query-checkpoint delete-schedule
```

| Flag | Required | Description |
|------|----------|-------------|
| `--timeout` | No | Request timeout (default: 10s) |

**Example:**

```bash
ledgerctl query-checkpoint delete-schedule
#  SUCCESS  Query checkpoint schedule deleted
```

#### query-checkpoint get-schedule

Display the current cron schedule for automatic query checkpoint creation.

```bash
ledgerctl query-checkpoint get-schedule
```

| Flag | Required | Description |
|------|----------|-------------|
| `--timeout` | No | Request timeout (default: 10s) |

**Example:**

```bash
ledgerctl query-checkpoint get-schedule

# Output (schedule set):
#  SUCCESS  Query checkpoint schedule: 0 0 * * *

# Output (no schedule):
#  SUCCESS  No query checkpoint schedule configured (automatic creation disabled)
```

## ClickHouse legacy account metadata conversion

The standalone `scripts/clickhouse-account-metadata` utility reads the migration's
JSONEachRow export from stdin and writes converted rows to stdout. Run it with
`bash scripts/agent-validation-env --ephemeral nix develop --command go -C scripts run ./clickhouse-account-metadata` from the
repository root. It exits nonzero on invalid input or an output error; discard
partial output after any failure. It does not connect to ClickHouse.
Follow the complete [migration procedure](clickhouse-account-metadata.md),
including preflights, backup, source preservation, import and verification.

Checkpoint restoration includes operational policy directly from Pebble. Both
`ledgerctl store bootstrap` and server restore require backup manifests with
`formatVersion: 2`; see the [restore contract](../technical/architecture/subsystems/backup/incremental-restore-contract.md#operational-cluster-policy).
