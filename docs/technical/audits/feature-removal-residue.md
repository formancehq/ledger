# Removed-feature residue: evidence and ownership

The [manifest](feature-removal-residue.json) applies when a feature has been
removed. Establish the specific removal decision, its exact code range, and
the surviving behavior before searching for residue. A vocabulary match alone
is not a defect.

For protobuf removals after `v3.0.0-rc.1`, preserve published field and enum
numbers. Reserve removed numbers and names, and assess whether persisted data
needs a migration. Generated bindings and hand-written wire helpers must agree.

For RC.7, apply the
[one-time compatibility exception](../../ops/upgrades.md#one-time-compatibility-break-in-rc7).
Check that shipped API breaks appear in the RC.7 changelog and that the
implementation follows the chosen protocol revision. Use the contract shipped
with RC.7 as the baseline from RC.8 onward.

## Evidence contract

Build an inventory of the removed feature's identifiers across production
paths, protobuf and OpenAPI surfaces, generated and hand-written bindings,
configuration, operator/deployment files, tests, workloads and documentation.
Search historical paths from the removal diff when their directories no longer
exist in the current repository.
For every candidate, show a reachable caller or externally observable surface
that should have disappeared. A dormant test fixture or unrelated ordinary use
of the same word is not enough.

Trace surviving shared paths to their new authoritative source. Use positive
and negative witnesses: a removed operation must be unavailable, and retained
operations such as revert must still work without the removed sidecar. Check
that test assertions remain reachable and non-vacuous. Record exact searches,
commands and observed outputs separately from proposed checks.

## Ownership boundaries

This domain owns the completeness of a removal and regression of behavior
that shared its implementation. A remaining accounting error belongs to
`accounting-invariants`; a wire codec defect unrelated to the removal belongs
to `api-boundary-contracts`; test collection enforcement belongs to
`test-reachability-enforcement`. One root cause receives one finding.

The manifest's examples are historical leads, not a request to remove more
features. Establish current policy and code before classifying residue.
