package state

import (
	"context"
	"errors"
	"fmt"

	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/crypto/keystore"
	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/cache"
	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// AuditReplayer executes chain-verified orders against an isolated empty FSM
// state. It is used by the store checker to derive logs and projections from
// the audit chain instead of treating the persisted Log projection as truth.
type AuditReplayer struct {
	machine   *Machine
	writeSet  *WriteSet
	store     *dal.Store
	cleanup   func() error
	replaySeq uint64
}

type auditReplayScopeFactory struct{ scope processing.Scope }

type auditReplayScope struct{ *WriteSet }

func (s *auditReplayScope) CheckCoverage(byte, processing.CoverageKey) error { return nil }
func (s *auditReplayScope) ForOrder(_, _ []byte) processing.Scope            { return s }

func (f auditReplayScopeFactory) NewScope(_ []byte) (processing.Scope, error) {
	return f.scope, nil
}

func (f auditReplayScopeFactory) NewProposalScope() (processing.Scope, error) {
	return f.scope, nil
}

type auditReplayNotifier struct{}

func (auditReplayNotifier) NotifyLogsCommitted(uint64) {}
func (auditReplayNotifier) NotifyConfigChanged()       {}

// NewAuditReplayer creates a replay engine backed by an isolated, empty store
// and cache. Coverage is ignored only for chain-verified orders. The optional
// configure callback may select derived stores before the write set is created;
// neither the machine nor the write set is exposed to the caller.
// If the cache can rotate, the derived stores must reconstruct evicted entries.
//
// On success the replayer owns the store. Its Close, or the cursor returned by
// Finish, closes the store and then calls cleanup if supplied. On failure the
// caller retains ownership.
func NewAuditReplayer(
	logger logging.Logger,
	auditKey string,
	store *dal.Store,
	replayCache *cache.Cache,
	configure func(*StateRegistry, *DerivedRegistry),
	cleanup func() error,
) (*AuditReplayer, error) {
	meterProvider := noop.NewMeterProvider()
	registry := NewStateRegistry(replayCache, attributes.New())
	machine, err := NewMachine(
		logger,
		registry,
		NewCacheSnapshotter(logger, registry, nil),
		store,
		dal.NewSentinelFactory(store, false),
		meterProvider,
		keystore.NewKeyStore(),
		NewSharedState(),
		auditReplayNotifier{},
		nil,
		auditKey,
		0,
		func(_ *raftpb.Entry, _ *dal.WriteSession) error { return nil }, NoopCapabilityPolicyCommitHandler,
	)
	if err != nil {
		return nil, fmt.Errorf("creating audit replay machine: %w", err)
	}
	if err := NewRecovery(machine, store).RecoverState(); err != nil {
		return nil, fmt.Errorf("initializing audit replay state: %w", err)
	}
	if auditKey != "" {
		machine.State.InstallAuditKey([]byte(auditKey))
	}

	derived := NewDerivedRegistry(registry)
	if configure != nil {
		configure(registry, derived)
	}

	return &AuditReplayer{
		machine:  machine,
		writeSet: newWriteSet(machine, derived),
		store:    store,
		cleanup:  cleanup,
	}, nil
}

func (r *AuditReplayer) Close() error {
	if r.store == nil {
		return nil
	}
	err := closeReplayStore(r.store, r.cleanup)
	r.store, r.machine, r.writeSet, r.cleanup = nil, nil, nil, nil

	return err
}

func closeReplayStore(store *dal.Store, cleanup func() error) error {
	err := store.Close()
	if cleanup != nil {
		return errors.Join(err, cleanup())
	}

	return err
}

type auditReplayLogCursor struct {
	cursor.Cursor[*commonpb.Log]

	reader  *dal.ReadHandle
	store   *dal.Store
	cleanup func() error
}

func (c *auditReplayLogCursor) Close() error {
	return errors.Join(c.Cursor.Close(), c.reader.Close(), closeReplayStore(c.store, c.cleanup))
}

// Finish returns the logs already written by Replay in sequence order. The
// cursor owns the store and its cleanup. After Finish succeeds,
// the replayer releases its FSM and can no longer be used for replay.
func (r *AuditReplayer) Finish(ctx context.Context) (cursor.Cursor[*commonpb.Log], error) {
	if r.store == nil {
		return nil, errors.New("audit replayer no longer owns its store")
	}
	reader, err := r.store.NewDirectReadHandle()
	if err != nil {
		return nil, err
	}
	logs, err := query.ReadLogsSince(ctx, reader, 0)
	if err != nil {
		return nil, errors.Join(err, reader.Close())
	}
	result := &auditReplayLogCursor{Cursor: logs, reader: reader, store: r.store, cleanup: r.cleanup}
	r.store, r.machine, r.writeSet, r.cleanup = nil, nil, nil, nil

	return result, nil
}

// LedgerInfos returns the persisted ledger policies produced solely by the
// verified orders replayed so far, including retained deletion tombstones.
// Read-time metadata and mirror progress are not populated here.
func (r *AuditReplayer) LedgerInfos() (map[string]*commonpb.LedgerInfo, error) {
	reader, err := r.store.NewReadHandle()
	if err != nil {
		return nil, err
	}
	defer func() { _ = reader.Close() }()
	rows, err := r.machine.Registry.Attrs.Ledger.ComputeAllForPrefix(reader, nil)
	if err != nil {
		return nil, err
	}
	infos := make(map[string]*commonpb.LedgerInfo, len(rows))
	for _, row := range rows {
		infos[string(row.CanonicalKey)] = row.Value
	}

	return infos, nil
}

// LedgerBoundaries returns allocation state produced only by replayed orders.
// This includes effects absent from ledger logs, such as mirror fill gaps, and
// excludes boundaries removed by canonical ledger deletion.
func (r *AuditReplayer) LedgerBoundaries() (map[string]*raftcmdpb.LedgerBoundaries, error) {
	reader, err := r.store.NewReadHandle()
	if err != nil {
		return nil, err
	}
	defer func() { _ = reader.Close() }()
	rows, err := r.machine.Registry.Attrs.Boundary.ComputeAllForPrefix(reader, nil)
	if err != nil {
		return nil, err
	}
	boundaries := make(map[string]*raftcmdpb.LedgerBoundaries, len(rows))
	for _, row := range rows {
		var ledger domain.LedgerKey
		if err := ledger.Unmarshal(row.CanonicalKey); err != nil {
			return nil, fmt.Errorf("decoding audit-derived boundary key: %w", err)
		}
		boundaries[ledger.Name] = row.Value
	}

	return boundaries, nil
}

// Replay applies one successful audited proposal and returns the exact logs
// produced by the canonical request processor. Call proposals in audit order.
// The returned logs are read-only and only valid until the next Replay call.
func (r *AuditReplayer) Replay(at *commonpb.Timestamp, orders []*raftcmdpb.Order, requiredCapabilities ...uint32) ([]*commonpb.Log, error) {
	buffer := r.writeSet
	buffer.Reset(at)

	// Admission-only technical fields are outside the order's logical identity,
	// and older audit rows predate some of them. Reconstruct a missing revert
	// observation from the audit-derived replay state so the current processor
	// can execute the historical business order.
	for _, order := range orders {
		ls := order.GetLedgerScoped()
		revert := ls.GetApply().GetRevertTransaction()
		if revert == nil || len(order.GetTechnical().GetRevertTargetDigest()) != 0 {
			continue
		}
		stored, err := buffer.TransactionStates().Get(domain.TransactionKey{
			LedgerName: ls.GetLedger(),
			ID:         revert.GetTransactionId(),
		})
		if err != nil && !errors.Is(err, domain.ErrNotFound) {
			return nil, fmt.Errorf("reading audit replay revert target: %w", err)
		}
		if order.GetTechnical() == nil {
			order.Technical = &raftcmdpb.OrderTechnical{}
		}
		var postings []*commonpb.Posting
		if stored != nil {
			postings = stored.Mutate().GetPostings()
		}
		order.Technical.RevertTargetDigest = domain.RevertTargetDigest(postings, stored != nil)
	}

	scope := &auditReplayScope{WriteSet: buffer}
	var result *processing.OrdersResult
	var processErr domain.Describable
	result, processErr = r.machine.processor.ProcessAuditedOrders(orders, auditReplayScopeFactory{scope: scope}, buffer, requiredCapabilities)
	if processErr != nil {
		return nil, fmt.Errorf("processing audited orders: %w", processErr)
	}
	if validateErr := buffer.ValidateTransientVolumes(scope); validateErr != nil {
		return nil, fmt.Errorf("validating audited transient volumes: %w", validateErr)
	}

	batch := r.store.OpenWriteSession()
	defer func() { _ = batch.Cancel() }()

	if err := buffer.Merge(batch, result.Logs); err != nil {
		return nil, fmt.Errorf("merging audited orders: %w", err)
	}
	if err := batch.Commit(); err != nil {
		return nil, fmt.Errorf("committing audited orders: %w", err)
	}

	// Only callers that can reconstruct evicted entries should configure
	// a finite rotation interval for this isolated cache.
	r.replaySeq++
	r.machine.Registry.Cache.CheckRotationNeeded(r.replaySeq)

	return result.CreatedLogs, nil
}
