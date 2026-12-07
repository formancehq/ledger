# Worker gRPC network exposure

The ledger worker serves the replication API (exporters and pipelines) over gRPC on port `8081`.
The ledger API calls this service through `WORKER_GRPC_ADDRESS`.

This gRPC service has no authentication. Any client that reaches port `8081` can call it.
Keep the port reachable only from the ledger API pods. Do not expose it through a load balancer, an ingress or a node port.

## Pulumi deployment

When the Pulumi program deploys the standalone worker, it also creates the `ledger-worker` NetworkPolicy in the same namespace:

- it selects the worker pods (`com.formance.stack/app: ledger-worker`);
- it allows ingress only on TCP port `8081`;
- it allows ingress only from the API pods (`com.formance.stack/app: ledger-api`) of the same namespace;
- it denies all other ingress to the worker pods.

A NetworkPolicy has an effect only when the cluster CNI enforces NetworkPolicies (for example Calico or Cilium).
On a cluster where the CNI does not enforce them, the policy is accepted but does not block any traffic.
Check that your CNI enforces NetworkPolicies before you rely on this restriction.

## Other deployments

If you deploy the worker another way, apply an equivalent rule: only the ledger API can open connections to the worker gRPC port.
