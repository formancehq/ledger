# Ledger Operator

## Development Environment

All commands (build, test, lint, etc.) MUST be run through `nix develop` to ensure correct toolchain versions. Use:

```sh
nix develop --command <cmd>
```

For example:
```sh
nix develop --command go build ./...
nix develop --command go test ./...
nix develop --command golangci-lint run
```

## Cluster policy reconciliation

`spec.cache.rotationThreshold` and every `spec.bloom.*` field are part of
`computeSpecHash` (see `hash.go`). Any change to these fields:

1. Bumps the `ledger.formance.com/spec-hash` pod-template annotation.
2. Triggers a `RollingUpdate` of the StatefulSet — explicit `Partition: 0`
   strategy in `reconcile_statefulset.go::buildStatefulSetSpec`.
3. Each new pod boots with the updated env vars (mapped from CLI flags by
   `service.BindEnvToCommand` in go-libs).
4. The leader runs `reconcileClusterPolicy` in `internal/bootstrap/module.go`.
   It compares the desired configuration and revision with the committed policy
   and submits a `SetClusterPolicy` control for a newer revision.
5. The FSM applies the committed settings on every node. Cache rotation and
   Bloom rebuilds use this replicated policy.

Reconciliation retries while the node stays leader. Changes to the desired
configuration require a newer `clusterPolicyRevision`.

Validation lives in `cluster_controller.go::validateClusterConfig`. Defaults
remain server-side (`cmd/server/server.go::loadBloomConfig`) — do not mirror
defaults in the operator.

Antithesis exercises this end-to-end with the singleton driver
`singleton_driver_config_change` (`tests/antithesis/workload/bin/cmds/...`).
