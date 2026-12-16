# Ledger v3 Documentation

Formance Ledger v3 is a distributed financial ledger built on Raft consensus
with embedded Pebble storage. Start with the operations guides to deploy a node
or cluster; see the benchmark report for measurements from a specific workload.

## Start here

- **Run Ledger:** [local or Kubernetes deployment](ops/deployment.md).
- **Integrate a client:** [HTTP API](technical/architecture/subsystems/api/http-api.md), [gRPC API](technical/architecture/subsystems/api/grpc-api.md), and [request signing](ops/signing.md).
- **Move from v2:** [API differences and migration](technical/contributing/api-comparison.md).
- **Operate safely:** [backups](ops/backup-restore.md), [upgrades](ops/upgrades.md), and [availability and recovery](ops/availability-and-recovery.md).
- **Contribute:** [developer setup](technical/contributing/getting-started.md).

## Documentation authority

Documentation has different roles. For engineering work, do not treat every directory as equally authoritative.

1. **`technical/`** — authoritative engineering architecture, internals, and contributor guidance.
2. **`ops/`** — authoritative operational behavior, deployment, CLI, backup/restore, monitoring, and security guidance.
3. **`sales/`** — product-facing descriptions and benchmarks. Useful for product context, but not an engineering specification.
4. **`design-history/`** — historical proposals and exploratory designs. Non-authoritative unless a task explicitly targets that RFC/design.

AI agents should start from [`AGENTS.md`](../AGENTS.md) and use [`technical/agent-context.md`](./technical/agent-context.md) to load only task-relevant documentation.

## Keeping docs current

Use the [documentation maintenance guide](technical/contributing/documentation.md)
to choose the source to update, check for broken links, or repair existing drift
without waiting for a code change.

## Documentation

### [Operations Guide](./ops/)
Deploy, monitor, and run the ledger in production. Covers deployment, CLI reference, cluster management, backup/restore, monitoring, authentication, and security.

### [Product Overview](./sales/)
Features, performance benchmarks, and key differentiators. For understanding what Ledger v3 offers and how it compares to v2. Product-facing and non-normative for implementation details.

### [Technical Documentation](./technical/)
Architecture, internals, and contributor guides. Start with the [Architecture Overview](./technical/architecture/overview.md) for the 10,000-foot view, then dive into specific topics.

### [Operator](../misc/operator/README.md)
Kubernetes operator for deploying and managing high-availability Ledger clusters. Manages `Cluster`, `Backup`, and `Credentials` custom resources. Includes a `kubectl ledger` plugin and a web UI.

### [Design History](./design-history/)
Experimental ideas, advanced concepts, and future design proposals. These documents are non-authoritative unless a task explicitly asks to implement or evaluate a specific draft.

---

## Quick Links

| Topic | Link |
|-------|------|
| Agent context routing | [technical/agent-context.md](./technical/agent-context.md) |
| CLI reference | [ops/cli.md](./ops/cli.md) |
| Deploy Ledger | [ops/deployment.md](./ops/deployment.md) |
| Size a deployment | [ops/deployment-profiles.md](./ops/deployment-profiles.md) |
| Architecture overview | [technical/architecture/overview.md](./technical/architecture/overview.md) |
| API comparison (v2 parity) | [technical/contributing/api-comparison.md](./technical/contributing/api-comparison.md) |
| Query filtering (QueryFilter) | [technical/architecture/subsystems/read-path/query-filter.md](./technical/architecture/subsystems/read-path/query-filter.md) |
| Historical benchmark results | [sales/benchmarks.md](./sales/benchmarks.md) |
| Getting started | [technical/contributing/getting-started.md](./technical/contributing/getting-started.md) |
| Operator | [misc/operator/README.md](../misc/operator/README.md) |
