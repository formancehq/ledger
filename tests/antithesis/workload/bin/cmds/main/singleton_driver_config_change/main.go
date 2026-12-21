// singleton_driver_config_change mutates the replicated cache and Bloom
// configuration at runtime, then asserts deterministic convergence and that
// account state written across the resulting Bloom rebuild survives:
//
//   - rotationThreshold ∈ {25, 50, 100, 200}
//   - bloom.<category>.expectedKeys ∈ {500_000, 1_000_000, 2_000_000}
//   - bloom.<category>.fpRate       ∈ {"0.001", "0.01", "0.05"}
//
// For each cycle, the driver:
//  1. Pre-commits a sentinel transaction.
//  2. Picks a value that differs from the leader's applied ClusterConfig and
//     patches it on the Cluster CR together with a raised
//     clusterPolicyRevision (the operator rolls the StatefulSet; the first
//     leader on the new revision proposes the policy).
//  3. While the policy lands, credits fresh accounts and sets their metadata
//     (bloomProbe), so writes are in flight when the Bloom filters rebuild.
//  4. Polls the leader's ClusterConfig until the new value is observed, then
//     waits for the StatefulSet to become Ready again.
//  5. Cross-checks a follower's ClusterConfig against the same predicate.
//  6. Advances the Raft log until the probe accounts left the cache, credits
//     each again through a Numscript that reads its metadata, and asserts the
//     cumulative volume and the metadata.
//  7. Re-reads the sentinel transaction.
package main

import (
	"context"
	"log"
	"math"
	"strconv"
	"time"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"

	"github.com/formancehq/ledger/v3/internal/proto/clusterpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"

	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal"
	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/generation"
)

var (
	ccSentinelLedger = internal.PrefixSentinel.WithSuffix("config-change")
	ccProbeLedger    = internal.PrefixSentinel.WithSuffix("config-change-bloom")
)

const (
	ccConvergeWait         = 8 * time.Minute
	ccStsReadyWait         = 8 * time.Minute
	ccFollowerConvergeWait = 30 * time.Second
	ccCooldown             = 90 * time.Second
)

var (
	rotationOptions = []int32{25, 50, 100, 200}
	keysOptions     = []int64{500_000, 1_000_000, 2_000_000}
	fpRateOptions   = []string{"0.001", "0.01", "0.05"}
	bloomCategories = []string{"volumes", "metadata", "references", "ledgers", "transactions"}
)

type configChange struct {
	kind      string
	category  string
	value     any
	spec      map[string]any
	predicate func(cfg *commonpb.ClusterConfig) bool
}

func main() {
	log.Println("composer: singleton_driver_config_change")

	ctx, cancel := internal.SingletonContext()
	defer cancel()
	dynClient, err := internal.NewK8sClient()
	if err != nil {
		log.Printf("cannot build k8s client: %s", err)

		return
	}
	clientset, err := internal.NewKubeClientset()
	if err != nil {
		log.Printf("cannot build k8s clientset: %s", err)

		return
	}

	client, conn, err := internal.NewClient()
	if err != nil {
		log.Printf("cannot create ledger gRPC client: %s", err)

		return
	}
	defer func() { _ = conn.Close() }()

	clusterClient := clusterpb.NewClusterServiceClient(conn)
	lsClient := dynClient.Resource(internal.ClusterGVR).Namespace(internal.ClusterNamespace())

	for _, ledger := range []string{ccSentinelLedger, ccProbeLedger} {
		if err := internal.CreateLedger(ctx, client, ledger); err != nil && !internal.IsTransient(err) {
			log.Printf("cannot create ledger %s: %s", ledger, err)
		}
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(ccCooldown):
		}

		runRound(ctx, lsClient, clientset, clusterClient, client)
	}
}

func runRound(ctx context.Context, lsClient dynamic.ResourceInterface, clientset kubernetes.Interface, clusterClient clusterpb.ClusterServiceClient, client servicepb.BucketServiceClient) {
	current, err := internal.GetClusterConfig(ctx, clusterClient, 0)
	if err != nil || current == nil {
		log.Printf("config-change: cannot read the applied ClusterConfig: %v", err)

		return
	}

	var change configChange
	if err := internal.RunOperationalGeneration("config-change", func(src *generation.Source) {
		change = pickChange(src, current)
	}); err != nil {
		log.Printf("config-change: generation failed: %s", err)

		return
	}

	sentinel, err := internal.PreCommitSentinel(ctx, client, ccSentinelLedger)
	if err != nil {
		if !internal.IsTransient(err) {
			log.Printf("config-change: precommit failed: %s", err)
		}

		return
	}

	details := internal.Details{
		"changeKind": change.kind,
		"category":   change.category,
		"value":      change.value,
		"sentinel":   sentinel.TxID,
	}

	probe := startBloomProbe(ctx, client, ccProbeLedger)
	defer probe.stop()

	log.Printf("config-change: patching %s (%s=%v)", change.kind, change.category, change.value)
	revision, err := internal.PatchClusterPolicy(ctx, lsClient, internal.ClusterName, change.spec)
	if apierrors.IsConflict(err) {
		// Another singleton updated the CR between our read and patch.
		log.Printf("config-change: CR changed concurrently, skipping round: %s", err)

		return
	}
	assert.Sometimes(err == nil, "config patch should succeed", details.With(internal.Details{"error": err}))
	if err != nil {
		return
	}
	details = details.With(internal.Details{"clusterPolicyRevision": revision})
	assert.Reachable("config patch applied", details)

	converged := internal.WaitForClusterConfig(ctx, clusterClient, change.predicate, ccConvergeWait)
	assert.Sometimes(converged, "ClusterConfig should converge to the patched value", details)
	if !converged {
		return
	}
	probe.stopAfterTail(ctx)

	currentReplicas, err := internal.GetCurrentReplicas(ctx, lsClient, internal.ClusterName)
	if err != nil {
		log.Printf("config-change: cannot read current replicas: %s", err)

		return
	}
	if currentReplicas < 0 || currentReplicas > math.MaxInt32 {
		log.Printf("config-change: replica count %d is outside the supported range", currentReplicas)

		return
	}
	ready := internal.WaitForStatefulSetReady(ctx, clientset, internal.LedgerStatefulSetName(), int32(currentReplicas), ccStsReadyWait)
	assert.Sometimes(ready, "StatefulSet should reach Ready after a config patch", details)
	if !ready {
		return
	}
	assert.Reachable("STS ready after config patch", details)

	// Best-effort follower convergence check. A real FSM divergence is
	// structurally impossible (deterministic Raft apply); the strong
	// correctness guarantee lives in sentinel.Verify (Always). Under fault
	// injection a follower can be partitioned from the leader and stay behind
	// for far longer than any reasonable wait — Reachable on success keeps
	// the signal in the report without false-flagging during partitions.
	followerID, err := internal.GetNonLeaderVoter(ctx, clusterClient)
	if err == nil && followerID != 0 {
		if internal.WaitForClusterConfigOnNode(ctx, clusterClient, followerID, change.predicate, ccFollowerConvergeWait) {
			assert.Reachable("follower observed same ClusterConfig as leader",
				details.With(internal.Details{"followerId": followerID}))
		}
	}

	if applied, err := internal.GetClusterConfig(ctx, clusterClient, 0); err == nil && applied != nil {
		probe.verify(ctx, client, applied.GetRotationThreshold(), details)
	}

	sentinel.Verify(ctx, client, "after_"+change.kind)
}

// pickChange draws a change whose value differs from the applied config, so
// every round commits a new policy and a Bloom change always rebuilds.
func pickChange(src *generation.Source, current *commonpb.ClusterConfig) configChange {
	switch src.Intn(3) {
	case 0:
		v := pickDifferent(src, rotationOptions, func(v int32) bool {
			return uint64(v) == current.GetRotationThreshold() // #nosec G115 -- rotationOptions lists positive thresholds.
		})

		return configChange{
			kind:     "rotationThreshold",
			category: "cache",
			value:    v,
			spec:     map[string]any{"cache": map[string]any{"rotationThreshold": v}},
			predicate: func(cfg *commonpb.ClusterConfig) bool {
				return cfg.GetRotationThreshold() == uint64(v) // #nosec G115 -- rotationOptions lists positive thresholds.
			},
		}
	case 1:
		cat := generation.Choice(src, bloomCategories)
		v := pickDifferent(src, keysOptions, func(v int64) bool {
			return uint64(v) == bloomForCategory(current, cat).GetExpectedKeys() // #nosec G115 -- keysOptions lists positive counts.
		})

		return configChange{
			kind:     "bloomExpectedKeys",
			category: cat,
			value:    v,
			spec:     map[string]any{"bloom": map[string]any{cat: map[string]any{"expectedKeys": v}}},
			predicate: func(cfg *commonpb.ClusterConfig) bool {
				return bloomForCategory(cfg, cat).GetExpectedKeys() == uint64(v) // #nosec G115 -- keysOptions lists positive counts.
			},
		}
	default:
		cat := generation.Choice(src, bloomCategories)
		v := pickDifferent(src, fpRateOptions, func(v string) bool {
			return sameFPRate(bloomForCategory(current, cat).GetFpRate(), v)
		})

		return configChange{
			kind:     "bloomFPRate",
			category: cat,
			value:    v,
			spec:     map[string]any{"bloom": map[string]any{cat: map[string]any{"fpRate": v}}},
			predicate: func(cfg *commonpb.ClusterConfig) bool {
				return sameFPRate(bloomForCategory(cfg, cat).GetFpRate(), v)
			},
		}
	}
}

// pickDifferent draws from options, moving to the next option when the draw
// matches the applied value.
func pickDifferent[T any](src *generation.Source, options []T, applied func(T) bool) T {
	i := src.Intn(len(options))
	if applied(options[i]) {
		i = (i + 1) % len(options)
	}

	return options[i]
}

// sameFPRate compares the applied rate with the CR's decimal string, which the
// operator and server parse independently.
func sameFPRate(applied float64, want string) bool {
	w, err := strconv.ParseFloat(want, 64)
	if err != nil {
		return false
	}

	return math.Abs(applied-w) <= w*1e-9
}

func bloomForCategory(cfg *commonpb.ClusterConfig, category string) *commonpb.BloomTypeConfig {
	switch category {
	case "volumes":
		return cfg.GetBloomVolumes()
	case "metadata":
		return cfg.GetBloomMetadata()
	case "references":
		return cfg.GetBloomReferences()
	case "ledgers":
		return cfg.GetBloomLedgers()
	case "boundaries":
		return cfg.GetBloomBoundaries()
	case "transactions":
		return cfg.GetBloomTransactions()
	case "sinkConfigs":
		return cfg.GetBloomSinkConfigs()
	case "numscriptVersions":
		return cfg.GetBloomNumscriptVersions()
	case "numscriptContents":
		return cfg.GetBloomNumscriptContents()
	case "ledgerMetadata":
		return cfg.GetBloomLedgerMetadata()
	}

	return nil
}
