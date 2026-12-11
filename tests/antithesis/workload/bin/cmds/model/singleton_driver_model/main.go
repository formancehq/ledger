// Command singleton_driver_model stress-tests the chart-of-accounts feature
// against a model that predicts the set of legal server responses. N workers fan
// out across a fleet of ledgers, dispatching bulks concurrently; multiple bulks
// may be in flight at once. The model mirrors the single Raft log: one global
// re-order buffer, one committed state spanning all ledgers.
//
// Test template: this command runs in its OWN Antithesis test template (model),
// separate from the rest of the suite (main). Antithesis selects exactly one
// template per execution history, so it never runs alongside the other drivers —
// it drives the system itself and must own the whole timeline (no concurrent
// driver, no eventually_* command pre-empting it). Each bin/cmds/<template>/
// directory becomes a test template, so keeping this command under
// bin/cmds/model/ (not bin/cmds/main/) is what keeps it isolated.
//
// Layout:
//
//   - the model itself is the oracle package (tests/oracle): LedgerState
//     (per-ledger sub-state) + GlobalState + the pure forward Apply that predicts
//     the server's outcome for a bulk. A bulk may span ledgers; Apply is atomic
//     across them. This driver imports it as `oracle`.
//   - checker.go: Checker — the harness bookkeeping (in-flight/pending re-order
//     buffer, modelState).
//   - processor.go: one goroutine; re-orders observed responses by log sequence
//     and drains them in order under the read/in-flight gate.
//   - search.go: candidateBases folds the in-flight bulks onto modelState to
//     enumerate the states the server could be in.
//   - validate.go: all model-conformance checks — committed bulks, failures, and
//     reads — over the candidate states.
//   - actions.go: random bulk generation.
//   - reads.go: GetAccount + chart read execution.
//   - main.go: workers + entry point.
//
// Generator and validator roles: the generator (actions.go, the pick*
// functions) makes NO expectations. It emits bulks and read targets, and it may
// emit anything at all — valid or not; a rejection is just another server
// answer for the validator to explain. Its only concern is reaching interesting
// server state. The oracle holds every piece of state the server can return,
// and the validator (validate.go, the *Matches functions) is the sole place
// expectations exist: it asks whether the server's answer is consistent with
// the oracle on some candidate state. So a finding that fires on a correct
// server answer is never "the generator picked badly": it is either an oracle
// bug or a validator bug. Fix it there, never by narrowing the generator or
// freezing an expectation at pick time.
//
// Invariant: every observed response is consistent with some serialization of
// the in-flight bulks (see candidateBases).
//
// Consistency: every read this driver issues carries
// `x-consistency: linearizable`, and that is the point of the test, not an
// omission. candidateBases enumerates states FORWARD from the drained committed
// prefix, so it can only explain a response that reflects that prefix or a
// serialization of the bulks still in flight over it. A `stale` read
// (adapter/grpc/consistency.go) skips the ReadIndex barrier and answers from the
// local store, which may sit BEHIND that prefix — a state the model has already
// drained past and no longer holds. Such a response is unfalsifiable here, so
// stale reads are deliberately out of scope: adding them would not widen
// coverage, it would remove the oracle's ability to reject anything. Verifying
// staleness bounds is a different test with a different oracle.
//
// Leader routing is still exercised under linearizable: the client load-balances
// round-robin across every node, so reads land on followers, and a follower whose
// ReadIndex barrier fails (ErrNodeSyncing / ErrNotLeader, see
// bootstrap/controller_routed.go) transparently forwards to the leader — which is
// what drives the cursor-forwarding path (adapter/grpc/cursor.go,
// upstreamPeekCursor).
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/antithesishq/antithesis-sdk-go/assert"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/pkg/actions"
	"github.com/formancehq/ledger/v3/tests/oracle"

	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal"
	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/generation"
)

func main() {
	log.Println("composer: singleton_driver_model")

	// The model treats every IsTransient gRPC error as "the bulk didn't happen"
	// (processor.go handleObservation). That only holds if outcomes are
	// definitive, so force retry-forever: the retry interceptors retry the whole
	// IsTransient set until it clears, so a transient the processor still sees is
	// one retry could not resolve (ctx/shutdown), correctly "didn't happen". An
	// ambiguous-commit retry that lands after recovery hits the idempotency cache
	// and returns the committed log reference. Business outcomes (NotFound,
	// LedgerDeleted) are not in IsTransient — they are validated, not dropped.
	if os.Getenv("LEDGER_NO_RETRY") == "" {
		_ = os.Setenv("LEDGER_RETRY_FOREVER", "1")
	}

	ctx := context.Background()

	// Self-terminate after MODEL_MAX_SECONDS so an orphaned driver from
	// a killed shell can't keep hammering a shared ledger into the next
	// run.
	if secs := os.Getenv("MODEL_MAX_SECONDS"); secs != "" {
		if d, err := strconv.Atoi(secs); err == nil && d > 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, time.Duration(d)*time.Second)
			defer cancel()
		}
	}

	numLedgers := envInt("MODEL_LEDGERS", defaultLedgers)
	numWorkers := envInt("MODEL_WORKERS", defaultWorkers)
	if numWorkers > maxWorkers {
		log.Printf("warning: MODEL_WORKERS=%d exceeds the safe maximum %d, using %d", numWorkers, maxWorkers, maxWorkers)
		numWorkers = maxWorkers
	}

	client, conn, err := internal.NewClient()
	if err != nil {
		log.Printf("error creating client: %s", err)

		return
	}
	defer func() { _ = conn.Close() }()
	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := client.Apply(cleanupCtx, servicepb.UnsignedApplyRequest(idempotencyKey(), actions.SetMaintenanceModeAction(false))); err != nil {
			log.Printf("disable maintenance during shutdown: %v", err)
		}
	}()

	// A previous driver may have died after enabling the cluster-wide gate.
	// Recover before setup so CreateLedger cannot wait behind maintenance forever.
	if _, err := client.Apply(ctx, servicepb.UnsignedApplyRequest(idempotencyKey(), actions.SetMaintenanceModeAction(false))); err != nil {
		log.Printf("disable maintenance during startup: %v", err)

		return
	}

	if err := internal.EnsureAuditIndexes(ctx, client,
		commonpb.AuditField_AUDIT_FIELD_PROPOSAL_ID,
		commonpb.AuditField_AUDIT_FIELD_TIMESTAMP,
		commonpb.AuditField_AUDIT_FIELD_LOG_SEQUENCE,
		commonpb.AuditField_AUDIT_FIELD_OUTCOME,
		commonpb.AuditField_AUDIT_FIELD_LEDGER,
		commonpb.AuditField_AUDIT_FIELD_CALLER_SUBJECT,
		commonpb.AuditField_AUDIT_FIELD_ORDER_TYPE,
		commonpb.AuditField_AUDIT_FIELD_IDEMPOTENCY_KEY,
	); err != nil {
		return
	}

	// Unique per-run prefix so a fresh invocation never reattaches to a
	// previous run's ledgers (the model starts empty; inherited committed
	// state would diverge). The Antithesis source varies per invocation and
	// stays replayable.
	runID := fmt.Sprintf("%016x", internal.Rand().Uint64())
	names := ledgerNames(runID, numLedgers)

	// Each ledger is created with a small, random initial metadata schema; the
	// checker seeds the same declarations so the model's schema state matches
	// the server's from the first bulk.
	schemas := make(map[string][]*commonpb.SetMetadataFieldTypeCommand, len(names))
	for _, name := range names {
		runGeneration(func(src *generation.Source) { schemas[name] = initialSchema(src) })
	}

	if !setupLedgers(ctx, client, names, schemas) {
		return
	}

	checker := NewChecker(names, schemas)
	checker.modelState = checker.modelState.WithQueryCheckpointLimit(modelCount(envInt("MODEL_QUERY_CHECKPOINT_LIMIT", defaultModelCheckpointLimit)))
	dialCtx, cancelDial := context.WithTimeout(ctx, 5*time.Second)
	checkpointNodes, _ := internal.DialPerNode(dialCtx)
	cancelDial()
	checkpointNodes = clusterNodes(checkpointNodes)
	if len(checkpointNodes) == 0 {
		assert.Unreachable("singleton_driver_model: checkpoint node connections unavailable", nil)

		return
	}
	defer checkpointNodes.Close()
	checkpointSetupNode, err := waitForCheckpointSetupNode(ctx, checkpointNodes)
	if err != nil {
		if ctx.Err() == nil {
			assert.Unreachable("singleton_driver_model: no checkpoint setup node available", internal.Details{"error": err.Error()})
		}

		return
	}
	if !setupQueryCheckpoints(ctx, checkpointSetupNode, checker) {
		return
	}

	// Declared before the first query so an index the run never exercises shows
	// up as an unsatisfied property rather than as no output at all.
	registerCoverage()

	// No seed type — workers fill the chart organically; early txs at
	// untyped prefixes fail ACCOUNT_NOT_MATCHING_TYPE and validate fine.

	startCoverageStats()

	log.Printf("starting %d workers across %d ledgers", numWorkers, numLedgers)

	var processors sync.WaitGroup
	processors.Go(func() {
		checker.runProcessor(ctx)
	})

	var workers sync.WaitGroup
	for range numWorkers {
		workers.Go(func() {
			runWorker(ctx, client, checkpointNodes, checker)
		})
	}

	var restore sync.WaitGroup
	if trigger := selectRestoreTrigger(); trigger != nil {
		restore.Go(func() {
			runRestoreCycle(ctx, checker, trigger, restoreInterval())
		})
		log.Printf("restore cycle enabled (interval ~%s)", restoreInterval())
	}

	// Index readiness poller: reconciles each created index's active flag against
	// per-replica CurrentVersion, so has-asset queries validate results once the
	// index is live everywhere. Per-node conns are lazy, so a down node is handled
	// by the poller's transient-error path.
	var pollers sync.WaitGroup
	pollers.Go(func() {
		runIndexReadinessPoller(ctx, checker, checkpointNodes, indexPollInterval)
	})

	// Workers stop on ctx.Done. Wait for the restore cycle and poller too before
	// closing the processor's channel, so nothing touches the checker during
	// teardown.
	workers.Wait()
	restore.Wait()
	pollers.Wait()
	checker.recoveries.Wait()
	close(checker.incoming)
	processors.Wait()

	dumpCoverageStats()
}

// Holds c.mu only to snapshot the state and register the bulk; generation and
// the Apply round-trip run lock-free, then the observation goes to the processor.
func runWorker(
	ctx context.Context,
	client servicepb.BucketServiceClient,
	checkpointNodes internal.PerNodeConns,
	c *Checker,
) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		// Park here while a restore cycle has quiesced the driver.
		if !c.awaitResume(ctx) {
			return
		}

		runGeneration(func(src *generation.Source) {
			// Nominal weight 1/5: a read this iteration, split across the whole-ledger read
			// (chart + ledger metadata), a single-account read, a transaction read
			// (id + postings + reverted + metadata), a metadata-schema read (declared
			// field types), the list queries (filtered, paginated, ordered windows
			// over accounts, transactions and logs), and the prepared-query surface
			// (the registry listing, and execution of a stored definition with its
			// parameters bound). Reads validate against the in-flight bulk set,
			// exercising cross-node freshness without needing quiescence. Account and
			// transaction queries receive extra slots because together they must
			// exercise every builtin and declared metadata index.
			if generation.Choice(src, []uint8{0, 1, 2, 3, 4}) == 0 {
				switch generation.Choice(src, []uint8{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}) {
				case 0:
					runLedgerRead(src, ctx, client, c)
				case 1:
					runTransactionRead(src, ctx, client, c)
				case 2:
					runSchemaRead(src, ctx, client, c)
				case 3, 4:
					runAccountQuery(src, ctx, client, c)
				case 5, 6, 7:
					runTransactionQuery(src, ctx, client, c)
				case 8:
					runReplay(src, ctx, client, c)
				case 9:
					runLogQuery(src, ctx, client, c)
				case 10:
					runListPreparedQueries(src, ctx, client, c)
				case 11:
					runExecutePreparedQuery(src, ctx, client, c)
				case 12:
					node := generation.Choice(src, checkpointNodes)
					runCheckpointRead(src, ctx, node, c)
				case 13, 14:
					runSecondaryRead(src, ctx, client, c)
				case 15:
					runRead(src, ctx, client, c)
				default:
					// Every slot the roll can produce has an arm; a fall-through means
					// the two lists drifted and a read kind stopped being dispatched.
					assert.Unreachable("singleton_driver_model: read dispatch has an unreachable slot", nil)
				}

				return
			}

			// Snapshot the committed state (O(1): persistent collections) and
			// generate outside the lock — a published GlobalState is never mutated,
			// the processor only rebinds c.modelState to a fork.
			c.mu.Lock()
			if c.paused {
				c.mu.Unlock()

				return
			}
			state := c.modelState
			ledgers := c.ledgerNamesSnapshot()
			c.mu.Unlock()

			var bulk oracle.Bulk
			if percentChance(src, 10) {
				bulk = generateCheckpointBulk(src, state)
			} else {
				bulk = generateBulk(src, state, ledgers, c.nextLedgerName(), c.liveTarget)
			}
			if len(bulk.Requests) == 0 {
				return
			}
			if !c.reserveLedgerCreate(bulk) {
				return
			}
			dispatchBulk(src, ctx, client, checkpointNodes, c, bulk)
		})
	}
}

// dispatchBulk sends every generated request through the same inflight and
// processor path. Maintenance enable schedules a modeled disable independently,
// so a write-blocked worker fleet cannot stall the run permanently.
func dispatchBulk(src *generation.Source, ctx context.Context, client servicepb.BucketServiceClient, checkpointNodes internal.PerNodeConns, c *Checker, bulk oracle.Bulk) {
	defer c.releaseLedgerCreate(bulk)
	checkpointCreate := isCheckpointCreate(bulk)
	if checkpointCreate {
		c.checkpointCreateMu.Lock()
		defer c.checkpointCreateMu.Unlock()
	}

	c.dispatchMu.Lock()
	c.mu.Lock()
	if c.paused {
		c.mu.Unlock()
		c.dispatchMu.Unlock()

		return
	}
	c.stampIdempotency(src, &bulk)
	var predictedCheckpointID uint64
	if checkpointCreate {
		predictedCheckpointID = c.modelState.NextQueryCheckpointID()
	}
	ticket := c.registerInflight(bulk)
	c.mu.Unlock()
	c.dispatchMu.Unlock()

	var probeDone <-chan struct{}
	if checkpointCreate {
		start := make(chan struct{})
		registered := make(chan struct{})
		done := make(chan struct{})
		probeDone = done
		node := generation.Choice(src, checkpointNodes)
		go func() {
			defer close(done)
			runPredictedCheckpointRead(ctx, node.Bucket, c, predictedCheckpointID, start, registered)
		}()
		<-registered
		close(start)
	}

	req := applyRequest(bulk)

	var (
		resp *servicepb.ApplyResponse
		err  error
	)

	// Retry until the answer is definitive. A maintenance rejection is not one
	// (see internal.retryableRPCError): breaking there would record a committed
	// bulk as one that never happened.
	for {
		resp, err = client.Apply(ctx, req)
		if err == nil || ctx.Err() != nil {
			break
		}

		if !internal.IsTransient(err) && !internal.IsCanceled(err) {
			break
		}

		select {
		case <-ctx.Done():
		case <-time.After(200 * time.Millisecond):
		}
	}

	dumpBatch(ticket, req, resp, err)
	if probeDone != nil {
		<-probeDone
	}
	// Keep each worker to one registered write at a time. Besides applying
	// backpressure when the processor falls behind, this makes maxWorkers a real
	// bound on the candidate search's independently committable bulks.
	obs := observation{
		ticket:        ticket,
		bulk:          bulk,
		resp:          resp,
		err:           err,
		observeTicket: c.ticketSeq.Load(),
		processed:     make(chan struct{}),
	}
	// Register the disable recovery before publishing the successful enable.
	// The processor may otherwise make that enable visible to restore, which can
	// begin draining while no recovery read protects the maintenance window.
	if err == nil && bulkEnablesMaintenance(bulk) {
		scheduleMaintenanceRecovery(ctx, client, c)
	}
	select {
	case <-ctx.Done():
		return
	case c.incoming <- obs:
	}
	select {
	case <-ctx.Done():
	case <-obs.processed:
	}
}

func scheduleMaintenanceRecovery(ctx context.Context, client servicepb.BucketServiceClient, c *Checker) {
	c.mu.Lock()
	if c.maintenanceRecoveryActive {
		if c.maintenanceRecoveryTicket != 0 {
			c.maintenanceEnableSeq++
		}
		c.mu.Unlock()

		return
	}
	c.maintenanceEnableSeq++
	c.maintenanceRecoveryActive = true
	recoveryID := c.registerRead()
	c.recoveries.Add(1)
	c.mu.Unlock()

	go func() {
		defer c.recoveries.Done()
		readRegistered := true
		defer func() {
			if readRegistered {
				c.finishRead(recoveryID)
			}
		}()
		for {
			c.mu.Lock()
			c.maintenanceRecoveryTicket = 0
			enableSeq := c.maintenanceEnableSeq
			c.mu.Unlock()

			var delay time.Duration
			runGeneration(func(src *generation.Source) { delay = time.Duration(src.Int63n(int64(maintenanceMaxWindow))) })
			select {
			case <-ctx.Done():
				c.mu.Lock()
				c.maintenanceRecoveryActive = false
				c.mu.Unlock()

				return
			case <-time.After(delay):
			}
			dispatchMaintenanceRecovery(ctx, client, c, recoveryID)
			readRegistered = false

			c.mu.Lock()
			if c.maintenanceEnableSeq == enableSeq {
				c.maintenanceRecoveryActive = false
				c.mu.Unlock()

				return
			}
			recoveryID = c.registerRead()
			readRegistered = true
			c.mu.Unlock()
		}
	}()
}

// dispatchMaintenanceRecovery bypasses the restore pause because the recovery
// read registered before its delay keeps pauseAndDrain from completing. It
// atomically replaces that read with the disable's in-flight ticket so restore
// remains blocked without preventing the disable observation from draining. A
// fresh key prevents deliberate conflict injection from turning a temporary
// maintenance window into a permanent stall.
func dispatchMaintenanceRecovery(ctx context.Context, client servicepb.BucketServiceClient, c *Checker, recoveryID uint64) {
	bulk := oracle.Bulk{
		Requests:       []*servicepb.Request{actions.SetMaintenanceModeAction(false)},
		IdempotencyKey: idempotencyKey(),
	}

	c.dispatchMu.Lock()
	c.mu.Lock()
	ticket := c.registerInflight(bulk)
	c.maintenanceRecoveryTicket = ticket
	delete(c.reads, recoveryID)
	c.tryDrain()
	c.mu.Unlock()
	c.dispatchMu.Unlock()

	req := applyRequest(bulk)
	var resp *servicepb.ApplyResponse
	var err error
	for {
		resp, err = client.Apply(ctx, req)
		if err == nil || ctx.Err() != nil || (!internal.IsTransient(err) && !internal.IsCanceled(err)) {
			break
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(200 * time.Millisecond):
		}
	}
	dumpBatch(ticket, req, resp, err)
	obs := observation{
		ticket:        ticket,
		bulk:          bulk,
		resp:          resp,
		err:           err,
		observeTicket: c.ticketSeq.Load(),
		processed:     make(chan struct{}),
	}
	select {
	case <-ctx.Done():
		return
	case c.incoming <- obs:
	}
	// Keep the recovery coalesced until its observation leaves c.inflight and
	// has been validated. Clearing maintenanceRecoveryActive any earlier lets a
	// concurrent enable schedule a second recovery on top of every worker bulk,
	// exceeding the candidate-search bound.
	select {
	case <-ctx.Done():
	case <-obs.processed:
	}
}

func bulkEnablesMaintenance(bulk oracle.Bulk) bool {
	for _, req := range bulk.Requests {
		if toggle := req.GetSetMaintenanceMode(); toggle != nil && toggle.GetEnabled() {
			return true
		}
	}

	return false
}

// runSecondaryRead dispatches one of the read surfaces that share a single
// slot of the read mix, so the entity queries the coverage sondes depend on
// keep their share of the worker's reads.
func runSecondaryRead(src *generation.Source, ctx context.Context, client servicepb.BucketServiceClient, c *Checker) {
	switch generation.Choice(src, []uint8{0, 1, 2, 3, 4, 5, 6, 7, 8}) {
	case 0:
		runAggregateQuery(src, ctx, client, c)
	case 1:
		runAuditQuery(src, ctx, client, c)
	case 2:
		runLedgersList(src, ctx, client, c)
	case 3:
		runLedgerStats(src, ctx, client, c)
	case 4:
		runIndexIntrospection(src, ctx, client, c)
	case 5:
		runGetLog(src, ctx, client, c)
	case 6:
		runAuditEntryRead(src, ctx, client, c)
	case 7:
		runInspectIndex(src, ctx, client, c)
	case 8:
		runNumscriptRead(src, ctx, client, c)
	default:
		// Every slot the roll can produce has an arm; a fall-through means the
		// two lists drifted and a read surface stopped being dispatched.
		assert.Unreachable("singleton_driver_model: secondary read dispatch has an unreachable slot", nil)
	}
}

// initialSchema generates a small, random metadata schema declared at ledger
// creation via CreateLedger's initial_schema: 0-3 field types across targets,
// keys, and types from the same pools the runtime schema ops use. NewChecker
// seeds the same declarations so the model's schema state matches the server's
// from the start. Declaring a type creates no index (populateInitialSchema only
// records the schema), so a later remove drops nothing.
func initialSchema(src *generation.Source) []*commonpb.SetMetadataFieldTypeCommand {
	n := int(generation.Choice(src, []uint8{0, 1, 2, 3}))
	cmds := make([]*commonpb.SetMetadataFieldTypeCommand, 0, n)
	for range n {
		cmds = append(cmds, &commonpb.SetMetadataFieldTypeCommand{
			TargetType: generation.Choice(src, metaTargetPool),
			Key:        metaKey(src),
			Type:       generation.Choice(src, metaTypePool),
		})
	}

	return cmds
}

// Per-run fleet names: model-<runID>-0, model-<runID>-1, ... PrefixModel
// is in internal.ownedLedgerPrefixes so generic drivers skip them.
func ledgerNames(runID string, n int) []string {
	out := make([]string, n)
	for i := range n {
		out[i] = internal.PrefixModel.WithSuffix(fmt.Sprintf("%s-%d", runID, i))
	}

	return out
}

// clusterNodes keeps the connections to the EXPECTED_VOTERS nodes the cluster
// runs, closing the rest. The k8s per-node address list is sized for the main
// template's scaling drivers; the model never resizes the cluster, and the
// readiness poller requires every connection to answer, so an address with no
// node behind it would keep every index ambiguous and every retype window open.
func clusterNodes(conns internal.PerNodeConns) internal.PerNodeConns {
	voters := envInt("EXPECTED_VOTERS", len(conns))
	if voters >= len(conns) {
		return conns
	}

	conns[voters:].Close()

	return conns[:voters]
}

// envInt reads an int from env, defaulting on missing or invalid.
func envInt(key string, def int) int {
	raw := os.Getenv(key)
	if raw == "" {
		return def
	}

	v, err := strconv.Atoi(raw)
	if err != nil || v < 1 {
		log.Printf("warning: invalid %q=%q, using default %d", key, raw, def) // #nosec G706 -- quoting escapes control characters.

		return def
	}

	return v
}

// Creates each ledger. CreateLedger carries an idempotency key, so a create whose
// commit response was lost replays to the committed success instead of
// AlreadyExists; with the unique per-run names, AlreadyExists cannot occur here.
// Any error is therefore a genuine setup failure: the model can't run against a
// missing ledger, so it asserts Unreachable. Shutdown (ctx cancelled) is teardown,
// not a finding. Returns false to stop the run; the chart is left empty for
// workers to fill.
func setupLedgers(ctx context.Context, client servicepb.BucketServiceClient, names []string, schemas map[string][]*commonpb.SetMetadataFieldTypeCommand) bool {
	for _, name := range names {
		err := internal.CreateLedger(ctx, client, name, schemas[name]...)
		if err == nil {
			continue
		}
		if isShutdownError(err) {
			return false
		}

		assert.Unreachable("singleton_driver_model: ledger setup failed", internal.Details{
			"ledger": name,
			"error":  err.Error(),
		})

		return false
	}

	return true
}
