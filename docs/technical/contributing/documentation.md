# Maintain the documentation

## Choose the owning source

Update the source that owns the fact. Link to it from other pages. Give a
second source its own purpose, such as explaining what changes for an operator
upgrading from an earlier release. If a change makes an existing copy wrong,
replace it with a link in the same PR, or correct it if the reader needs it at
that point. Avoid adding new copies.

| What changed? | Where to update |
|---|---|
| CLI syntax, aliases, flags, or defaults | The command and its `--help` output. Update affected examples or workflows if they need different instructions. |
| CLI behavior that help does not explain | The relevant section of [the CLI guide](../../ops/cli.md). |
| HTTP routes, parameters, or schemas | [OpenAPI](../../../openapi.yml). |
| gRPC wire contract | The owning `.proto` files, following the [protobuf rules](protobuf.md). |
| Shared HTTP or gRPC behavior, including errors and consistency | The relevant [API subsystem contract](../architecture/subsystems/api/). |
| Difference from v2 or migration instructions | The [v2-to-v3 comparison](api-comparison.md). Keep the [endpoint map](v2-to-v3-endpoint-map.json) in sync when a route it names changes. |
| Operational procedure or release-specific action | The owning [operations guide](../../ops/). Use [the upgrade guide](../../ops/upgrades.md) for what changes across versions, prerequisites, and rollback limits. Link to the current behavior. |
| Internal mechanism, invariant, or proof contributors need to preserve | The owning [subsystem contract](../architecture/subsystems/) and, when its triggers apply, the [audit manifest and companion](ai-audit.md#maintaining-audit-contracts). Use a subsystem README to orient readers. |

Change these sources in the same PR as the behavior or contract. In the relevant
guide under `docs/`, explain new public capabilities and observable changes to
existing ones. For a new CLI flag or API endpoint, explain when to use it. If a
default changes which results a caller receives, describe the effect and any
migration step. Link to the reference for syntax, defaults, and schemas. An
internal refactor that leaves documented contracts intact needs no prose update.
Release, protocol, durability, and audit requirements still apply.

## Repair existing drift

1. Pick the affected revision or release. Check the claim against the code, a
   test, the schema, or the compiled help for that revision. If the evidence
   conflicts, resolve which behavior is intended before changing a contract.
2. Correct only the owning source and any misleading copies. For drift already
   present on the target branch, prepare a separate change based on that branch.
   A Markdown correction can ship in a docs-only PR. If `--help` is wrong, fix
   the help at its source in a focused change. Neither requires an unrelated
   code PR. Use the normal review and publication process.
3. Cite the revision and the evidence. Run the [local validation](local-validation.md)
   and any targeted check that verifies the corrected statement. If you find
   unrelated drift while reviewing a PR, record it separately so it can be fixed
   on its own.

## Check links without opening a PR

Run the [offline Markdown link check](local-validation.md#check-placement)
from the revision to inspect. It checks local file links and heading anchors
without accessing external sites. Use the repair procedure above to verify
whether a statement is accurate.
