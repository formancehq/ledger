package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/antithesishq/antithesis-sdk-go/assert"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"

	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal"
	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/generation"
)

// The Bloom cycle has the environment's orchestrator change one Bloom filter
// setting of the cluster policy: it restarts every node with the new setting
// and a newer policy revision, and the filters rebuild once the leader commits
// that policy. The driver keeps writing throughout, so a rebuild that loses an
// account still awaiting commit surfaces as a volume or metadata read the model
// refutes. The orchestrator is run_model_test.sh locally and the
// restore-orchestrator sidecar on Antithesis, over their own rendezvous files.

const (
	defaultBloomIntervalSecs = 240
	defaultBloomTimeoutSecs  = 900
	bloomApplyWait           = 2 * time.Minute
	bloomApplyPoll           = time.Second
)

// bloomCategories are the filters that gate account and transaction preloads.
var bloomCategories = []string{"volumes", "metadata", "references", "transactions"}

// bloomChange is one requested filter setting. Zero expected keys disables the
// filter; any other size enables it, or resizes an enabled one.
type bloomChange struct {
	category     string
	expectedKeys uint64
	fpRate       string
}

func (b bloomChange) request() string {
	return fmt.Sprintf("bloom %s %d %s", b.category, b.expectedKeys, b.fpRate)
}

func genBloomChange(src *generation.Source) bloomChange {
	return bloomChange{
		category:     generation.Choice(src, bloomCategories),
		expectedKeys: generation.Choice(src, []uint64{0, 500_000, 1_000_000, 2_000_000}),
		fpRate:       generation.Choice(src, []string{"0.001", "0.01", "0.05"}),
	}
}

// policyMatches reports whether a committed cluster policy carries the change.
func (b bloomChange) policyMatches(policy *commonpb.ClusterPolicy) bool {
	var cfg *commonpb.BloomTypeConfig
	switch b.category {
	case "volumes":
		cfg = policy.GetBloomVolumes()
	case "metadata":
		cfg = policy.GetBloomMetadata()
	case "references":
		cfg = policy.GetBloomReferences()
	case "transactions":
		cfg = policy.GetBloomTransactions()
	default:
		return false
	}

	if b.expectedKeys == 0 {
		return cfg.GetExpectedKeys() == 0
	}

	rate, err := strconv.ParseFloat(b.fpRate, 64)

	return err == nil && cfg.GetExpectedKeys() == b.expectedKeys && cfg.GetFpRate() == rate
}

// runBloomCycle requests one Bloom change per jittered interval and confirms
// the cluster committed it. A cycle the orchestrator fails (faults may) is
// logged and skipped.
func runBloomCycle(ctx context.Context, client servicepb.BucketServiceClient, trigger *fileTrigger, interval time.Duration) {
	for {
		var (
			jitter time.Duration
			change bloomChange
		)
		runGeneration(func(src *generation.Source) {
			jitter = time.Duration(src.Int63n(int64(interval/2) + 1))
			change = genBloomChange(src)
		})
		select {
		case <-ctx.Done():
			return
		case <-time.After(interval + jitter):
		}

		log.Printf("bloom cycle: requesting %q", change.request())
		line, err := trigger.exchange(ctx, change.request(), bloomTimeout())
		if err != nil {
			log.Printf("bloom cycle: %v (continuing)", err)

			continue
		}

		revision, ok := bloomRevision(line)
		if !ok {
			if report, isInvariant := strings.CutPrefix(line, "invariant:"); isInvariant {
				assert.Unreachable("singleton_driver_model: bloom orchestrator invariant violated", internal.Details{
					"request": change.request(),
					"report":  strings.TrimSpace(report),
				})
			}
			log.Printf("bloom cycle: orchestrator reported: %s (continuing)", line)

			continue
		}

		if awaitBloomPolicy(ctx, client, change, revision) {
			emitCoverage(true, coverageBloomPolicyMessage, internal.Details{"request": change.request(), "revision": revision})
			log.Printf("bloom cycle: revision %d committed", revision)
		}
	}
}

// bloomRevision parses an "ok <revision>" answer.
func bloomRevision(line string) (uint64, bool) {
	rest, ok := strings.CutPrefix(line, "ok ")
	if !ok {
		return 0, false
	}

	revision, err := strconv.ParseUint(strings.TrimSpace(rest), 10, 64)

	return revision, err == nil && revision > 0
}

// awaitBloomPolicy polls Discovery until the committed policy reaches
// revision. The orchestrator serializes changes, so that revision must carry
// exactly the requested setting; anything else is a finding. A policy still
// below the revision when the wait ends is only logged: faults can hold the
// leader's proposal back.
func awaitBloomPolicy(ctx context.Context, client servicepb.BucketServiceClient, change bloomChange, revision uint64) bool {
	deadline := time.Now().Add(bloomApplyWait)
	for time.Now().Before(deadline) {
		resp, err := client.Discovery(ctx, &servicepb.DiscoveryRequest{})
		if policy := resp.GetClusterPolicy(); err == nil && policy.GetRevision() >= revision {
			if policy.GetRevision() == revision && !change.policyMatches(policy) {
				assert.Unreachable("singleton_driver_model: committed bloom policy differs from the requested change", internal.Details{
					"request":  change.request(),
					"revision": revision,
					"policy":   policy.String(),
				})

				return false
			}

			return true
		}

		select {
		case <-ctx.Done():
			return false
		case <-time.After(bloomApplyPoll):
		}
	}

	log.Printf("bloom cycle: revision %d not committed within %s", revision, bloomApplyWait)

	return false
}

// selectBloomTrigger returns the Bloom rendezvous, or nil when the run does not
// enable Bloom cycles.
func selectBloomTrigger() *fileTrigger {
	if req, resp := os.Getenv("MODEL_BLOOM_REQ"), os.Getenv("MODEL_BLOOM_RESP"); req != "" && resp != "" {
		return &fileTrigger{reqPath: req, respPath: resp}
	}

	return nil
}

// bloomInterval is the base cycle interval, from MODEL_BLOOM_INTERVAL seconds.
func bloomInterval() time.Duration {
	return time.Duration(envInt("MODEL_BLOOM_INTERVAL", defaultBloomIntervalSecs)) * time.Second
}

// bloomTimeout is the per-cycle lease, from MODEL_BLOOM_TIMEOUT seconds.
func bloomTimeout() time.Duration {
	return time.Duration(envInt("MODEL_BLOOM_TIMEOUT", defaultBloomTimeoutSecs)) * time.Second
}
