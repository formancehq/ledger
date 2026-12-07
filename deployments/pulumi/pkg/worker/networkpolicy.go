package worker

import (
	metav1 "github.com/pulumi/pulumi-kubernetes/sdk/v4/go/kubernetes/meta/v1"
	networkingv1 "github.com/pulumi/pulumi-kubernetes/sdk/v4/go/kubernetes/networking/v1"
	"github.com/pulumi/pulumi/sdk/v3/go/pulumi"
)

const (
	workerAppLabel = "ledger-worker"
	apiAppLabel    = "ledger-api"
	grpcPort       = 8081
)

// createNetworkPolicy restricts ingress to the worker pods to the gRPC port,
// and only from the ledger API pods of the same namespace.
// The replication gRPC service has no authentication, so it must not be
// reachable from any other pod. The policy only takes effect when the cluster
// CNI enforces NetworkPolicies.
func createNetworkPolicy(ctx *pulumi.Context, args ComponentArgs, opts ...pulumi.ResourceOption) (*networkingv1.NetworkPolicy, error) {
	return networkingv1.NewNetworkPolicy(ctx, "ledger-worker", &networkingv1.NetworkPolicyArgs{
		Metadata: &metav1.ObjectMetaArgs{
			Namespace: args.Namespace.ToOutput(ctx.Context()).Untyped().(pulumi.StringOutput),
			Labels: pulumi.StringMap{
				"com.formance.stack/app": pulumi.String(workerAppLabel),
			},
		},
		Spec: &networkingv1.NetworkPolicySpecArgs{
			PodSelector: &metav1.LabelSelectorArgs{
				MatchLabels: pulumi.StringMap{
					"com.formance.stack/app": pulumi.String(workerAppLabel),
				},
			},
			PolicyTypes: pulumi.StringArray{
				pulumi.String("Ingress"),
			},
			Ingress: networkingv1.NetworkPolicyIngressRuleArray{
				networkingv1.NetworkPolicyIngressRuleArgs{
					From: networkingv1.NetworkPolicyPeerArray{
						networkingv1.NetworkPolicyPeerArgs{
							PodSelector: &metav1.LabelSelectorArgs{
								MatchLabels: pulumi.StringMap{
									"com.formance.stack/app": pulumi.String(apiAppLabel),
								},
							},
						},
					},
					Ports: networkingv1.NetworkPolicyPortArray{
						networkingv1.NetworkPolicyPortArgs{
							Port:     pulumi.Int(grpcPort),
							Protocol: pulumi.String("TCP"),
						},
					},
				},
			},
		},
	}, opts...)
}
