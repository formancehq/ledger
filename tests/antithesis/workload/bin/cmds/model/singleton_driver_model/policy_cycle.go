package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/antithesishq/antithesis-sdk-go/assert"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/tests/oracle"

	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal"
	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/generation"
)

// The policy cycle has the environment's orchestrator change one setting of
// the replicated cluster policy: it restarts every node with the new setting
// and the revision the driver chose, and the leader then commits that policy.
// The driver keeps writing throughout. Each change is pending in the model
// from the moment it is requested until the model can place it in the commit
// order (see pendingPolicy). A Bloom change only rebuilds filters, so a
// rebuild that loses an account still awaiting commit surfaces as a read the
// model refutes; a rotation threshold change resets the cache, so an entry the
// reset loses surfaces the same way. The orchestrator is run_model_test.sh locally and the
// restore-orchestrator sidecar on Antithesis, over their own rendezvous files.

const (
	defaultPolicyIntervalSecs = 240
	defaultPolicyTimeoutSecs  = 900
	policyConfirmPoll         = time.Second
	policyConfirmReportEvery  = 2 * time.Minute
	microsPerHour             = uint64(time.Hour / time.Microsecond)
)

// bloomCategories are every Bloom filter of the policy, by flag name.
var bloomCategories = []string{
	"volumes", "metadata", "references", "ledgers", "boundaries", "transactions",
	"sink-configs", "numscript-versions", "numscript-contents", "ledger-metadata",
	"prepared-queries", "indexes",
}

// Metadata ceilings a change picks from, per dimension. The tight values sit
// at the sizes the generators emit (two- and three-byte keys, values up to
// ten bytes, one or two entries per map), so each can refuse some writes and
// admit others. Each dimension is drawn at its default half the time.
var (
	metadataEntryCeilings   = []uint64{1, 2}
	metadataKeyCeilings     = []uint64{1, 2, 3}
	metadataValueCeilings   = []uint64{1, 2, 4}
	metadataEntityCeilings  = []uint64{6, 12, 24}
	metadataCommandCeilings = []uint64{12, 32, 96}
	checkpointLimits        = []uint64{1, 2, 3, 5, 10, 20}
	rotationThresholds      = []uint64{25, 50, 100, 400, 1000}
	backupHistoryLimits     = []uint64{1, 2, 5, 100}
)

// technicalSettings are the policy settings the oracle does not model: a
// change to one only has to commit, and the driver's ordinary checks catch
// what it disturbs.
type technicalSettings struct {
	rotationThreshold  uint64
	hashAlgorithm      commonpb.HashAlgorithm
	backupHistoryLimit uint64
}

func technicalOf(p *commonpb.ClusterPolicy) technicalSettings {
	return technicalSettings{
		rotationThreshold:  p.GetRotationThreshold(),
		hashAlgorithm:      p.GetHashAlgorithm(),
		backupHistoryLimit: p.GetBackupHistoryLimit(),
	}
}

// hashAlgorithmFlags are the --hash-algorithm values, by policy enum.
var hashAlgorithmFlags = map[commonpb.HashAlgorithm]string{
	commonpb.HashAlgorithm_HASH_ALGORITHM_BLAKE3: "blake3",
	commonpb.HashAlgorithm_HASH_ALGORITHM_XXH3:   "xxh3",
}

// policyChange is one requested setting, with the modeled policy it commits.
type policyChange struct {
	setting string
	args    []string
	policy  oracle.ClusterPolicy
	// technical is the nodes' unmodeled settings once the change is rolled.
	technical technicalSettings
	// ttl is the idempotency TTL in microseconds an idempotency-ttl change
	// sets.
	ttl     uint64
	matches func(*commonpb.ClusterPolicy) bool
}

// request is the rendezvous line: the revision, the setting, its values.
func (p policyChange) request() string {
	return strings.Join(append([]string{"policy", strconv.FormatUint(p.policy.Revision, 10), p.setting}, p.args...), " ")
}

// genPolicyChange picks a setting to change on top of current and tech.
// usedTTLs holds every TTL the policy has had: a change never reuses one, so
// the TTL an audit entry carries names the policy that stamped it. A technical
// setting always moves to a value other than its current one.
func genPolicyChange(src *generation.Source, current oracle.ClusterPolicy, tech technicalSettings, usedTTLs []uint64) policyChange {
	next := current
	next.Revision++
	change := policyChange{policy: next, technical: tech}

	switch generation.Choice(src, []uint8{0, 0, 0, 1, 2, 3, 4, 5, 6}) {
	case 0:
		category := generation.Choice(src, bloomCategories)
		keys := generation.Choice(src, []uint64{0, 500_000, 1_000_000, 2_000_000})
		rate := generation.Choice(src, []string{"0.001", "0.01", "0.05"})
		change.setting = "bloom-" + category
		change.args = []string{strconv.FormatUint(keys, 10), rate}
		change.matches = func(p *commonpb.ClusterPolicy) bool { return bloomMatches(bloomConfig(p, category), keys, rate) }
	case 1:
		ttl := uint64(0)
		for ttl == 0 || slices.Contains(usedTTLs, ttl) {
			ttl = (24 + src.Uint64Range(1, 24*365)) * microsPerHour
		}
		if !slices.Contains(usedTTLs, 0) && generation.Choice(src, []uint8{0, 1, 2, 3, 4, 5, 6, 7}) == 0 {
			ttl = 0
		}
		change.setting = "idempotency-ttl"
		change.args = []string{fmt.Sprintf("%dh", ttl/microsPerHour)}
		change.ttl = ttl
		change.matches = func(p *commonpb.ClusterPolicy) bool { return p.GetIdempotencyTtlMicros() == ttl }
	case 2:
		next.QueryCheckpointLimit = generation.Choice(src, checkpointLimits)
		change.setting = "query-checkpoint-limit"
		change.args = []string{strconv.FormatUint(next.QueryCheckpointLimit, 10)}
	case 4:
		threshold := generation.Choice(src, slices.DeleteFunc(slices.Clone(rotationThresholds), func(v uint64) bool { return v == tech.rotationThreshold }))
		change.technical.rotationThreshold = threshold
		change.setting = "rotation-threshold"
		change.args = []string{strconv.FormatUint(threshold, 10)}
		change.matches = func(p *commonpb.ClusterPolicy) bool { return p.GetRotationThreshold() == threshold }
	case 5:
		algorithm := commonpb.HashAlgorithm_HASH_ALGORITHM_XXH3
		if tech.hashAlgorithm == algorithm {
			algorithm = commonpb.HashAlgorithm_HASH_ALGORITHM_BLAKE3
		}
		change.technical.hashAlgorithm = algorithm
		change.setting = "hash-algorithm"
		change.args = []string{hashAlgorithmFlags[algorithm]}
		change.matches = func(p *commonpb.ClusterPolicy) bool { return p.GetHashAlgorithm() == algorithm }
	case 6:
		limit := generation.Choice(src, slices.DeleteFunc(slices.Clone(backupHistoryLimits), func(v uint64) bool { return v == tech.backupHistoryLimit }))
		change.technical.backupHistoryLimit = limit
		change.setting = "backup-history-limit"
		change.args = []string{strconv.FormatUint(limit, 10)}
		change.matches = func(p *commonpb.ClusterPolicy) bool { return p.GetBackupHistoryLimit() == limit }
	default:
		next.Metadata = genMetadataLimits(src)
		m := next.Metadata
		change.setting = "metadata-limits"
		for _, v := range []uint64{m.MaxEntries, m.MaxKeyBytes, m.MaxValueBytes, m.MaxEntityBytes, m.MaxCommandBytes} {
			change.args = append(change.args, strconv.FormatUint(v, 10))
		}
	}

	change.policy = next
	if change.matches == nil {
		change.matches = func(p *commonpb.ClusterPolicy) bool {
			got := oracle.PolicyOf(p)

			return got.QueryCheckpointLimit == next.QueryCheckpointLimit && got.Metadata == next.Metadata
		}
	}

	return change
}

// genMetadataLimits picks each ceiling, then lowers the entity, key and value
// ceilings under the ones that contain them: a policy whose ceilings
// contradict each other is refused at boot, and lowering keeps a tight pick
// tight.
func genMetadataLimits(src *generation.Source) oracle.MetadataLimits {
	pick := func(tight []uint64, def uint64) uint64 {
		if generation.Choice(src, []uint8{0, 1}) == 0 {
			return def
		}

		return generation.Choice(src, tight)
	}

	m := oracle.MetadataLimits{
		MaxEntries:      pick(metadataEntryCeilings, 128),
		MaxKeyBytes:     pick(metadataKeyCeilings, 256),
		MaxValueBytes:   pick(metadataValueCeilings, 16<<10),
		MaxEntityBytes:  pick(metadataEntityCeilings, 64<<10),
		MaxCommandBytes: pick(metadataCommandCeilings, 1<<20),
	}
	m.MaxEntityBytes = min(m.MaxEntityBytes, m.MaxCommandBytes)
	m.MaxKeyBytes = min(m.MaxKeyBytes, m.MaxEntityBytes)
	m.MaxValueBytes = min(m.MaxValueBytes, m.MaxEntityBytes)

	return m
}

func bloomConfig(policy *commonpb.ClusterPolicy, category string) *commonpb.BloomTypeConfig {
	switch category {
	case "volumes":
		return policy.GetBloomVolumes()
	case "metadata":
		return policy.GetBloomMetadata()
	case "references":
		return policy.GetBloomReferences()
	case "ledgers":
		return policy.GetBloomLedgers()
	case "boundaries":
		return policy.GetBloomBoundaries()
	case "transactions":
		return policy.GetBloomTransactions()
	case "sink-configs":
		return policy.GetBloomSinkConfigs()
	case "numscript-versions":
		return policy.GetBloomNumscriptVersions()
	case "numscript-contents":
		return policy.GetBloomNumscriptContents()
	case "ledger-metadata":
		return policy.GetBloomLedgerMetadata()
	case "prepared-queries":
		return policy.GetBloomPreparedQueries()
	case "indexes":
		return policy.GetBloomIndexes()
	default:
		panic("bloom category " + category + " has no policy field")
	}
}

// bloomMatches reports whether a filter carries the requested setting. Zero
// expected keys disables the filter.
func bloomMatches(cfg *commonpb.BloomTypeConfig, keys uint64, rate string) bool {
	if keys == 0 {
		return cfg.GetExpectedKeys() == 0
	}

	want, err := strconv.ParseFloat(rate, 64)

	return err == nil && cfg.GetExpectedKeys() == keys && cfg.GetFpRate() == want
}

// pendingPolicy is a requested policy change the model has not placed in the
// commit order yet. It cannot commit before ticket, taken before the request
// was sent. confirmedAt, once set, is the ticket frontier when Discovery first
// showed it committed: every operation dispatched after it follows the
// change. Until the change is applied to modelState, the candidate search
// treats it as one more in-flight operation, and tryDrain places it once a
// success only it explains drains, or once nothing dispatched before
// confirmedAt is outstanding.
type pendingPolicy struct {
	ticket      uint64
	confirmedAt uint64
	change      policyChange
}

func (p *pendingPolicy) bulk() oracle.Bulk {
	policy := p.change.policy

	return oracle.Bulk{Policy: &policy}
}

// requestPolicyChange generates a change on top of the policy the nodes are
// configured with and registers it pending. Returns false while an earlier
// change is still pending: the orchestrator rolls one change at a time, and the
// model places one at a time.
func (c *Checker) requestPolicyChange(src *generation.Source) (policyChange, bool) {
	c.dispatchMu.Lock()
	defer c.dispatchMu.Unlock()
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.pendingPolicy != nil {
		return policyChange{}, false
	}

	change := genPolicyChange(src, c.configuredPolicy, c.configuredTechnical, c.ttlEpochs.ttls)
	c.configuredPolicy = change.policy
	c.configuredTechnical = change.technical
	if change.setting == "idempotency-ttl" {
		c.ttlEpochs.add(change.ttl)
	}
	c.pendingPolicy = &pendingPolicy{ticket: c.ticketSeq.Add(1), change: change}

	return change, true
}

// confirmPolicy records that the pending change committed. Caller holds c.mu.
func (c *Checker) confirmPolicy() {
	if p := c.pendingPolicy; p != nil && p.confirmedAt == 0 {
		p.confirmedAt = c.ticketSeq.Load()
		c.tryDrain()
	}
}

// placePendingPolicy decides, before head drains, whether the pending change
// committed before it. Caller holds c.mu.
func (c *Checker) placePendingPolicy(head *pendingObservation) {
	p := c.pendingPolicy
	switch {
	case p == nil:
	case p.confirmedAt != 0 && head.obs.ticket > p.confirmedAt:
		c.applyPendingPolicy()
	case head.obs.observeTicket >= p.ticket:
		// Either order is possible: a success only the new policy explains
		// places the change before it. A success both explain leaves the
		// change pending, since both orders reach the same state.
		if !c.modelState.Apply(head.obs.bulk).OK && c.modelState.Apply(p.bulk()).State.Apply(head.obs.bulk).OK {
			c.applyPendingPolicy()
		}
	}
}

// settlePendingPolicy applies a confirmed change once every operation
// dispatched before its confirmation has drained. Caller holds c.mu.
func (c *Checker) settlePendingPolicy() {
	p := c.pendingPolicy
	if p == nil || p.confirmedAt == 0 {
		return
	}
	if minTicket, empty := c.earliestOutstanding(); !empty && minTicket <= p.confirmedAt {
		return
	}
	for _, pe := range c.pending {
		if pe.obs.ticket <= p.confirmedAt {
			return
		}
	}
	c.applyPendingPolicy()
}

// Caller holds c.mu.
func (c *Checker) applyPendingPolicy() {
	c.modelState = c.modelState.Apply(c.pendingPolicy.bulk()).State
	c.pendingPolicy = nil
}

// runPolicyCycle requests one policy change per jittered interval and waits
// for the cluster to commit it. A cycle the orchestrator fails (faults may) can
// still commit later, since the nodes may already run the new setting, so the
// change stays pending either way.
func runPolicyCycle(ctx context.Context, client servicepb.BucketServiceClient, c *Checker, trigger *fileTrigger, interval time.Duration) {
	for {
		var jitter time.Duration
		runGeneration(func(src *generation.Source) { jitter = time.Duration(src.Int63n(int64(interval/2) + 1)) })
		select {
		case <-ctx.Done():
			return
		case <-time.After(interval + jitter):
		}

		var (
			change policyChange
			ok     bool
		)
		runGeneration(func(src *generation.Source) { change, ok = c.requestPolicyChange(src) })
		if !ok {
			log.Printf("policy cycle: previous change still pending (skipping)")

			continue
		}

		log.Printf("policy cycle: requesting %q", change.request())
		line, err := trigger.exchange(ctx, change.request(), policyTimeout())
		switch {
		case err != nil:
			log.Printf("policy cycle: %v (change stays pending)", err)
		case strings.HasPrefix(line, "invariant:"):
			assert.Unreachable("singleton_driver_model: policy orchestrator invariant violated", internal.Details{
				"request": change.request(),
				"report":  strings.TrimSpace(strings.TrimPrefix(line, "invariant:")),
			})
		case line != "ok":
			log.Printf("policy cycle: orchestrator reported: %s (change stays pending)", line)
		}

		awaitPolicy(ctx, client, c, change)
	}
}

// awaitPolicy polls Discovery until the committed policy reaches the change's
// revision. The orchestrator serializes changes, so that revision must carry
// exactly the requested setting; anything else is a finding. Discovery reads
// the serving replica, so seeing the revision there proves it committed.
func awaitPolicy(ctx context.Context, client servicepb.BucketServiceClient, c *Checker, change policyChange) {
	revision := change.policy.Revision
	waited := time.Duration(0)
	for {
		resp, err := client.Discovery(ctx, &servicepb.DiscoveryRequest{})
		if policy := resp.GetClusterPolicy(); err == nil && policy.GetRevision() >= revision {
			if policy.GetRevision() == revision && !change.matches(policy) {
				assert.Unreachable("singleton_driver_model: committed cluster policy differs from the requested change", internal.Details{
					"request": change.request(),
					"policy":  policy.String(),
				})
			}

			c.mu.Lock()
			c.confirmPolicy()
			c.mu.Unlock()
			emitCoverage(true, coveragePolicyMessage, internal.Details{"request": change.request()})
			log.Printf("policy cycle: revision %d committed", revision)

			return
		}

		if waited > 0 && waited%policyConfirmReportEvery == 0 {
			log.Printf("policy cycle: revision %d still not committed after %s", revision, waited)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(policyConfirmPoll):
			waited += policyConfirmPoll
		}
	}
}

// discoverPolicy reads the committed cluster policy the run starts under.
func discoverPolicy(ctx context.Context, client servicepb.BucketServiceClient) (*commonpb.ClusterPolicy, bool) {
	for {
		resp, err := client.Discovery(ctx, &servicepb.DiscoveryRequest{})
		if policy := resp.GetClusterPolicy(); err == nil && policy != nil {
			return policy, true
		}

		select {
		case <-ctx.Done():
			return nil, false
		case <-time.After(time.Second):
		}
	}
}

// seedPolicy starts the model, the configured policy and the TTL history from
// the committed policy.
func (c *Checker) seedPolicy(policy *commonpb.ClusterPolicy) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.modelState = c.modelState.WithPolicy(oracle.PolicyOf(policy))
	c.configuredPolicy = oracle.PolicyOf(policy)
	c.configuredTechnical = technicalOf(policy)
	c.ttlEpochs = newTTLEpochs(policy.GetIdempotencyTtlMicros())
}

// selectPolicyTrigger returns the policy rendezvous, or nil when the run does
// not enable policy cycles.
func selectPolicyTrigger() *fileTrigger {
	if req, resp := os.Getenv("MODEL_POLICY_REQ"), os.Getenv("MODEL_POLICY_RESP"); req != "" && resp != "" {
		return &fileTrigger{reqPath: req, respPath: resp}
	}

	return nil
}

// policyInterval is the base cycle interval, from MODEL_POLICY_INTERVAL seconds.
func policyInterval() time.Duration {
	return time.Duration(envInt("MODEL_POLICY_INTERVAL", defaultPolicyIntervalSecs)) * time.Second
}

// policyTimeout is the per-cycle lease, from MODEL_POLICY_TIMEOUT seconds.
func policyTimeout() time.Duration {
	return time.Duration(envInt("MODEL_POLICY_TIMEOUT", defaultPolicyTimeoutSecs)) * time.Second
}
