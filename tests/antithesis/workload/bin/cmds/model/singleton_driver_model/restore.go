package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/antithesishq/antithesis-sdk-go/assert"

	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal"
	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/generation"
)

// The restore cycle periodically hands the live ledger to an external
// orchestrator that captures a flushed checkpoint, restores it into a fresh
// store, and brings a node back up on it. The driver keeps
// running against the restored node afterward, so its ordinary read/commit
// checks validate the restored state — no separate comparison. The driver owns
// only the timing and the quiescence; the environment-specific work lives
// behind the file rendezvous — run_model_test.sh locally, the
// restore-orchestrator sidecar (driving the operator) on Antithesis k8s.

// awaitResume blocks while a restore cycle has paused dispatch, returning false
// if ctx ends. Safe to call without holding mu.
func (c *Checker) awaitResume(ctx context.Context) bool {
	for {
		c.mu.Lock()
		if !c.paused {
			c.mu.Unlock()

			return true
		}
		ch := c.resumeCh
		c.mu.Unlock()

		select {
		case <-ch:
		case <-ctx.Done():
			return false
		}
	}
}

// pauseAndDrain stops new dispatch, then waits until every dispatched operation
// (in-flight bulk, outstanding read, buffered success) has drained — at which
// point modelState is the exact committed state the backup will capture. Returns
// false if ctx ends first. Pair with resume.
func (c *Checker) pauseAndDrain(ctx context.Context) bool {
	c.mu.Lock()
	if !c.paused {
		c.paused = true
		c.resumeCh = make(chan struct{})
	}
	c.mu.Unlock()

	waited := time.Duration(0)

	for {
		c.mu.Lock()
		_, empty := c.earliestOutstanding()
		if empty {
			// Nothing is in flight; flush the re-order buffer defensively before
			// checking for quiescence.
			c.tryDrain()
		}
		idle := empty && len(c.pending) == 0
		inflight, reads, pending := len(c.inflight), len(c.reads), len(c.pending)
		c.mu.Unlock()
		if idle {
			return true
		}

		// A quiesce that never completes parks every worker for the rest of the
		// run, so name what is holding it rather than stalling silently.
		if waited > 0 && waited%quiesceReportEvery == 0 {
			log.Printf("restore cycle: still draining after %s (inflight=%d reads=%d pending=%d)", waited, inflight, reads, pending)
		}

		select {
		case <-ctx.Done():
			return false
		case <-time.After(quiescePoll):
			waited += quiescePoll
		}
	}
}

// quiesceReportEvery is how often a quiesce that has not completed names its
// blockers.
const quiesceReportEvery = 10 * time.Second

// resume releases workers parked in awaitResume.
func (c *Checker) resume() {
	c.mu.Lock()
	if c.paused {
		c.paused = false
		close(c.resumeCh)
	}
	c.mu.Unlock()
}

// RestoreTrigger fires one backup+restore cycle and returns once the ledger is
// serving again from restored state. Fire runs while the driver is quiesced.
type RestoreTrigger interface {
	Fire(ctx context.Context) error
}

// runRestoreCycle quiesces the driver, fires a restore, and resumes, on a jittered
// interval. A cycle that errors (e.g. an injected fault interrupted the backup) is
// logged and skipped: only wrong restored state — caught by the normal checks once
// the driver resumes against the restored node — or an orchestrator invariant
// report (see fileTrigger) is a finding. resume always runs
// so a stuck trigger cannot leave workers parked.
func runRestoreCycle(ctx context.Context, c *Checker, trigger RestoreTrigger, interval time.Duration) {
	for {
		var jitter time.Duration
		runGeneration(func(src *generation.Source) { jitter = time.Duration(src.Int63n(int64(interval/2) + 1)) })
		select {
		case <-ctx.Done():
			return
		case <-time.After(interval + jitter):
		}

		log.Printf("restore cycle: quiescing")
		if !c.pauseAndDrain(ctx) {
			c.resume()

			return
		}

		log.Printf("restore cycle: drained, firing restore")
		err := func() error {
			defer c.resume()
			// LIFO: demote before workers wake. The restored node rebuilds its
			// read-store from the log, so its indexes re-enter BUILDING until the
			// backfill catches up; the model must tolerate a not-ready rejection
			// again until the poller reconfirms readiness.
			defer c.demoteAllIndexes()

			return trigger.Fire(ctx)
		}()
		if err != nil {
			log.Printf("restore cycle: %v (continuing)", err)
		} else {
			// The report-visible proof that restore coverage actually ran: a
			// green run with this never hit exercised nothing (the local
			// runner's zero-cycles guard, for Antithesis).
			assert.Sometimes(true, "singleton_driver_model: restore cycle completed", internal.Details{})

			// The restored nodes rebuild their read-stores from the log under
			// the live schema, so nothing serves an old-typed index anymore:
			// open retype windows are over, and their pre-restore closure
			// observations describe fold cursors that no longer exist.
			c.closeAllRetypeWindows()

			log.Printf("restore cycle: complete, resumed")
		}
	}
}

// fileTrigger signals the environment's orchestrator (run_model_test.sh
// locally, a sidecar on Antithesis) through a request/response file
// rendezvous: it writes a request file, then waits for the orchestrator's
// response file. A file rendezvous — not a socket — because the local
// orchestrator is bash, which polls files far more robustly than it speaks
// sockets.
type fileTrigger struct {
	reqPath  string
	respPath string
}

// Fire runs one restore cycle: the orchestrator does the backup, restore, and
// node relaunch.
func (t *fileTrigger) Fire(ctx context.Context) error {
	line, err := t.exchange(ctx, "restore", restoreTimeout())
	if err != nil {
		return err
	}
	if line != "" && line != "ok" {
		// Faults may fail a cycle; an orchestrator invariant may not.
		if report, ok := strings.CutPrefix(line, "invariant:"); ok {
			assert.Unreachable("singleton_driver_model: restore orchestrator invariant violated", internal.Details{
				"report": strings.TrimSpace(report),
			})
		}

		return fmt.Errorf("orchestrator reported: %s", line)
	}

	return nil
}

// exchange writes request and returns the orchestrator's trimmed response
// line. budget is the lease: an unclaimed request is withdrawn once it
// expires, while a claimed one is waited for however long it takes, since the
// orchestrator may be past a point where giving up would corrupt the run.
func (t *fileTrigger) exchange(ctx context.Context, request string, budget time.Duration) (string, error) {
	_ = os.Remove(t.respPath)
	if err := os.WriteFile(t.reqPath, []byte(request+"\n"), 0o600); err != nil {
		return "", fmt.Errorf("writing %q request: %w", request, err)
	}

	timeout := time.NewTimer(budget)
	defer timeout.Stop()

	for {
		if data, err := os.ReadFile(t.respPath); err == nil {
			_ = os.Remove(t.respPath)
			_ = os.Remove(t.reqPath)

			return strings.TrimSpace(string(data)), nil
		}

		select {
		case <-ctx.Done():
			t.withdraw()

			return "", ctx.Err()
		case <-timeout.C:
			if t.withdraw() {
				return "", fmt.Errorf("%q timed out after %s (request never claimed)", request, budget)
			}
			log.Printf("orchestrator: %q lease %s expired but the request is claimed; waiting", request, budget)
			timeout.Reset(budget)
		case <-time.After(restorePoll):
		}
	}
}

// withdraw atomically takes the request back, returning false if the
// orchestrator claimed it first (its claim is a rename too, so exactly one
// side wins). A withdrawn request can never trigger a cycle later, when the
// driver is no longer quiesced.
func (t *fileTrigger) withdraw() bool {
	if os.Rename(t.reqPath, t.reqPath+".expired") != nil {
		return false
	}
	_ = os.Remove(t.reqPath + ".expired")

	return true
}

// restoreTimeout is the per-cycle lease, from MODEL_RESTORE_TIMEOUT seconds.
func restoreTimeout() time.Duration {
	return time.Duration(envInt("MODEL_RESTORE_TIMEOUT", defaultRestoreTimeoutSecs)) * time.Second
}

// selectRestoreTrigger returns the configured trigger, or nil when the restore
// cycle is not enabled for this run. Local runs set MODEL_RESTORE_REQ/RESP.
func selectRestoreTrigger() RestoreTrigger {
	if req, resp := os.Getenv("MODEL_RESTORE_REQ"), os.Getenv("MODEL_RESTORE_RESP"); req != "" && resp != "" {
		return &fileTrigger{reqPath: req, respPath: resp}
	}

	return nil
}

// restoreInterval is the base cycle interval, from MODEL_RESTORE_INTERVAL seconds.
func restoreInterval() time.Duration {
	return time.Duration(envInt("MODEL_RESTORE_INTERVAL", defaultRestoreIntervalSecs)) * time.Second
}
