package events

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"
	libtime "github.com/formancehq/go-libs/v5/pkg/types/time"

	"github.com/formancehq/ledger/v3/internal/infra/node"
	"github.com/formancehq/ledger/v3/internal/infra/plan"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/commands"
	"github.com/formancehq/ledger/v3/internal/pkg/futures"
	"github.com/formancehq/ledger/v3/internal/pkg/sensitive"
	"github.com/formancehq/ledger/v3/internal/pkg/signal"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/eventspb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

//go:generate mockgen -write_source_comment=false -write_package_comment=false -source emitter.go -destination emitter_generated_test.go -typed -package events . Proposer

// Proposer proposes commands to the Raft cluster.
type Proposer interface {
	Propose(ctx context.Context, proposal *node.Proposal) (*futures.Future[state.ApplyResult], error)
}

// EmitterConfig holds configuration for the event emitter.
type EmitterConfig struct {
	BatchSize  int
	BatchDelay time.Duration
	Format     Format
	EventTypes map[commonpb.EventType]struct{} // nil or empty = all events
}

const deliveredCursorUpdateTimeout = 2 * time.Second

// DefaultEmitterConfig returns the default emitter configuration.
func DefaultEmitterConfig() EmitterConfig {
	return EmitterConfig{
		BatchSize:  64,
		BatchDelay: 10 * time.Millisecond,
		Format:     FormatJSON,
	}
}

// Emitter tails the primary audit history and delivers audit envelopes to a sink.
// It runs as a background goroutine and is gated by the node's leader status.
// Each Emitter is associated with a named sink and tracks its own cursor.
type Emitter struct {
	store    *dal.Store
	sink     Sink
	sinkName string
	proposer Proposer
	builder  *plan.Builder
	config   EmitterConfig
	logger   logging.Logger
	redactor *sensitive.Service

	notify  signal.Signal
	cancel  context.CancelFunc
	stopCh  chan struct{}
	stopped chan struct{}
	started chan struct{}
	// startupReady lets the Manager clear an earlier startup error before
	// delivery can report a newer error or advance the cursor.
	startupReady <-chan struct{}
	readCursor   func(dal.PebbleGetter, string) (uint64, error)
	mu           sync.Mutex
	running      bool

	// startErr is written exactly once by run before started is closed. WaitStarted
	// reads it only after observing that close, which provides the happens-before edge.
	startErr error

	// Reusable proposal struct for proposeSinkUpdate (single-goroutine, no
	// lock needed). The marshal output is NOT reused — see vtmarshal.MarshalCopy.
	proposal raftcmdpb.Proposal

	// failure tracks consecutive publish failures so we don't spam Raft
	// (or the sink) when an external dependency is unhealthy. See
	// sink_failure_state.go for the policy.
	failure sinkFailureState

	// now overridable for tests; defaults to time.Now.
	now func() time.Time
}

// NewEmitter creates a new event emitter for a named sink.
func NewEmitter(store *dal.Store, sink Sink, sinkName string, proposer Proposer, builder *plan.Builder, logger logging.Logger, config EmitterConfig, redactor *sensitive.Service) *Emitter {
	if config.BatchSize <= 0 {
		config.BatchSize = 64
	}

	if config.BatchDelay <= 0 {
		config.BatchDelay = 10 * time.Millisecond
	}

	return &Emitter{
		store:      store,
		sink:       sink,
		sinkName:   sinkName,
		proposer:   proposer,
		builder:    builder,
		config:     config,
		logger:     logger.WithFields(map[string]any{"cmp": "event-emitter", "sink": sinkName}),
		redactor:   redactor,
		notify:     signal.New(),
		now:        time.Now,
		readCursor: query.ReadSinkCursor,
	}
}

// WaitStarted waits until the emitter has completed its startup read.
func (e *Emitter) WaitStarted(ctx context.Context) error {
	select {
	case <-e.started:
		return e.startErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Notify sends a non-blocking signal that new logs are available.
func (e *Emitter) Notify() {
	e.notify.Notify()
}

// Start begins the background event emission loop.
// It is idempotent — calling Start on an already-running emitter is a no-op.
func (e *Emitter) Start() {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.running {
		return
	}

	e.running = true
	e.stopCh = make(chan struct{})
	e.stopped = make(chan struct{})
	e.started = make(chan struct{})
	e.startErr = nil

	ctx, cancel := context.WithCancel(context.Background())
	e.cancel = cancel

	go e.run(ctx)
}

// Stop gracefully stops the background emission loop.
// It is idempotent — calling Stop on an already-stopped emitter is a no-op.
func (e *Emitter) Stop() {
	e.mu.Lock()
	defer e.mu.Unlock()

	if !e.running {
		return
	}

	e.running = false
	e.cancel()
	close(e.stopCh)
	<-e.stopped
}

func (e *Emitter) run(ctx context.Context) {
	defer close(e.stopped)

	cursor, err := e.readCursor(e.store, e.sinkName)
	if err != nil {
		e.logger.Errorf("Failed to read sink cursor: %v", err)
		e.signalStarted(err)

		return
	}

	e.logger.WithFields(map[string]any{"cursor": cursor}).Infof("Event emitter started")
	e.signalStarted(nil)
	if e.startupReady != nil {
		select {
		case <-e.startupReady:
		case <-ctx.Done():
			return
		}
	}

	ticker := time.NewTicker(e.config.BatchDelay)
	defer ticker.Stop()

	// Queue the first batch through the main loop so startup never waits for
	// full catch-up and stop requests are observed at the same boundary as
	// notification-driven work.
	e.notify.Notify()

	for {
		select {
		case <-e.stopCh:
			e.logger.Infof("Event emitter stopped")

			return
		default:
		}

		select {
		case <-e.stopCh:
			e.logger.Infof("Event emitter stopped")

			return
		case <-e.notify.C():
		case <-ticker.C:
		}

		select {
		case <-e.stopCh:
			e.logger.Infof("Event emitter stopped")

			return
		default:
		}

		var more bool
		cursor, more, err = e.processAuditBatch(ctx, cursor)
		if err != nil {
			e.logger.Errorf("Error delivering audit entries: %v", err)
		}

		if more {
			e.notify.Notify()
		}
	}
}

func (e *Emitter) signalStarted(err error) {
	e.startErr = err
	close(e.started)
}

// processAuditBatch advances the checkpoint only after all selected entries
// in the scanned interval have been acknowledged by the sink.
func (e *Emitter) processAuditBatch(ctx context.Context, cursor uint64) (uint64, bool, error) {
	if !e.failure.shouldRetry(e.now()) {
		return cursor, false, nil
	}

	batch, scanned, more, err := e.collectAuditBatch(ctx, cursor)
	if err != nil {
		return cursor, false, err
	}
	if len(batch) != 0 {
		if err := e.publishBatch(ctx, batch, scanned); err != nil {
			return cursor, false, err
		}
	} else if scanned != cursor {
		if err := e.proposeSinkUpdate(ctx, &raftcmdpb.EventsSinkUpdate{SinkName: e.sinkName, Cursor: scanned}); err != nil {
			return cursor, false, err
		}
	}

	return scanned, more, nil
}

func (e *Emitter) collectAuditBatch(ctx context.Context, cursor uint64) ([]*eventspb.AuditEvent, uint64, bool, error) {
	handle, err := e.store.NewReadHandle()
	if err != nil {
		return nil, cursor, false, fmt.Errorf("creating read handle for audit delivery: %w", err)
	}
	defer func() { _ = handle.Close() }()

	records, err := query.ReadAuditRecords(ctx, handle, &cursor)
	if err != nil {
		return nil, cursor, false, err
	}
	defer func() { _ = records.Close() }()

	batchSize := max(e.config.BatchSize, 1)
	batch := make([]*eventspb.AuditEvent, 0, batchSize)
	scanned := cursor
	// Bound work by scanned entries as well as delivered entries so a selective
	// filter does not pin the primary snapshot for a full historical scan.
	for range batchSize {
		if err := ctx.Err(); err != nil {
			return nil, cursor, false, err
		}
		record, err := records.Next()
		if errors.Is(err, io.EOF) {
			return batch, scanned, false, nil
		}
		if err != nil {
			return nil, cursor, false, err
		}
		if err := record.VerifyEffects(); err != nil {
			return nil, cursor, false, err
		}
		entry := record.GetEntry()
		if entry.GetSequence() != scanned+1 {
			return nil, cursor, false, fmt.Errorf("audit delivery gap after %d", scanned)
		}
		if entry.GetSuccess() == nil && entry.GetFailure() == nil {
			return nil, cursor, false, fmt.Errorf("audit delivery entry %d has no outcome", entry.GetSequence())
		}
		scanned = entry.GetSequence()
		logs := record.GetEffects().GetCompactLogs()
		if len(logs) == 0 {
			logs = record.GetEffects().GetLogs()
		}
		if !matchesAuditEvent(e.config.EventTypes, logs) {
			continue
		}

		items, err := query.ReadAuditItems(ctx, handle, scanned)
		if err != nil {
			return nil, cursor, false, err
		}
		if int(entry.GetOrderCount()) != len(items) {
			return nil, cursor, false, fmt.Errorf("incomplete audit items at sequence %d", scanned)
		}
		for i, item := range items {
			if uint64(item.GetOrderIndex()) != uint64(i) {
				return nil, cursor, false, fmt.Errorf("non-contiguous audit items at sequence %d", scanned)
			}
		}
		batch = append(batch, projectAuditEvent(e.redactor, record, items))
	}

	return batch, scanned, true, nil
}

func (e *Emitter) publishBatch(ctx context.Context, batch []*eventspb.AuditEvent, lastSeq uint64) error {
	err := e.sink.Publish(ctx, batch)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}

		// Report the error via Raft (best-effort), with dedup/backoff.
		e.reportError(ctx, err)

		return err
	}

	// Sink is healthy again — reset failure bookkeeping before we
	// propose the cursor advance so a follow-up failure starts from
	// a clean state.
	e.failure.recordSuccess()

	// Advance cursor via Raft and clear any previous error

	// A delivered batch should get a best-effort cursor advance even if Stop
	// races the proposal. Keep it bounded so leadership loss cannot wait forever.
	updateCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), deliveredCursorUpdateTimeout)
	defer cancel()

	err = e.proposeSinkUpdate(updateCtx, &raftcmdpb.EventsSinkUpdate{
		SinkName:   e.sinkName,
		Cursor:     lastSeq,
		ClearError: true,
	})
	if err != nil {
		return err
	}

	if e.logger.Enabled(logging.TraceLevel) {
		e.logger.WithFields(map[string]any{
			"count":    len(batch),
			"last_seq": lastSeq,
		}).Tracef("Published event batch")
	}

	return nil
}

// reportError records a publish failure and proposes a sink error
// status via Raft when the failure is worth reporting (first failure,
// message changed, or remind interval elapsed — see sinkFailureState).
// The Raft proposal itself remains best-effort: failures to propose
// are logged but do not propagate.
func (e *Emitter) reportError(ctx context.Context, publishErr error) {
	now := e.now()

	if !e.failure.recordFailure(now, publishErr) {
		// Same error within the remind interval — skip the Raft
		// roundtrip. The SinkStatus already carries this message
		// from the previous report.
		return
	}

	update := &raftcmdpb.EventsSinkUpdate{
		SinkName: e.sinkName,
		Error: &commonpb.SinkError{
			Message:    publishErr.Error(),
			OccurredAt: commonpb.NewTimestamp(libtime.New(now)),
		},
	}

	if err := e.proposeSinkUpdate(ctx, update); err != nil {
		e.logger.Errorf("Failed to report sink error via Raft: %v", err)
	}
}

// proposeSinkUpdate proposes a Raft command to update per-sink state,
// routed through plan.SubmitTechnical so command-ID generation,
// PredictedIndex, IndexTracker mutex ordering and the (fast-path)
// no-preload flow are identical to every other proposer.
//
// Stale rejections must be retried here, not returned to the caller:
// publishBatch has already delivered the events to the external sink
// before this function is reached, so a returned error makes the
// emitter restart from the unchanged cursor and re-publish the same
// batch. plan.SubmitTechnical's bounded retry provides that.
func (e *Emitter) proposeSinkUpdate(ctx context.Context, update *raftcmdpb.EventsSinkUpdate) error {
	// Prepare the reusable proposal buffer once per cursor update. The
	// shared submitter resets only the per-attempt fields (Id,
	// PredictedIndex, ExecutionPlan) on each retry, so the caller owns
	// stamping CallerSnapshot and the technical update here.
	e.proposal.Reset()
	e.proposal.Payload = &raftcmdpb.Proposal_Batch{Batch: &raftcmdpb.ExecutionBatch{}}
	e.proposal.CallerSnapshot = commands.SystemCallerSnapshot(commands.ComponentEventsSink)
	e.proposal.GetBatch().TechnicalUpdates = []*raftcmdpb.TechnicalUpdate{{
		Kind: &raftcmdpb.TechnicalUpdate_EventsSink{EventsSink: update},
	}}

	// One WriteOperation per TU. applyEventsSinkUpdate reads no cache
	// state, so Coverage stays nil and the runner takes the fast path.
	operations := []plan.WriteOperation{{
		Target: &e.proposal.GetBatch().GetTechnicalUpdates()[0].CoverageBits,
	}}

	return plan.SubmitTechnical(ctx, e.builder, e.proposer, &e.proposal, operations, "proposeSinkUpdate")
}
