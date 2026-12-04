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
	machine     *Machine
	writeSet    *WriteSet
	store       *dal.Store
	scratch     AuditReplayScratch
	cleanup     func() error
	logStore    AuditReplayLogStore
	replaySeq   uint64
	terminalErr error

	readLiveCheckpoint func(uint64) (bool, error)
	signingIndex       AuditReplaySigningIndex
	accountTypes       AuditReplayAccountTypes
	metadataSchema     AuditReplayMetadataSchema
	txMetadata         AuditReplayTransactionMetadata
}

type auditReplayScopeFactory struct{ scope processing.Scope }

type auditReplayScope struct {
	*WriteSet

	readLiveCheckpoint func(uint64) (bool, error)
	checkpointReadErr  error
	signingIndex       AuditReplaySigningIndex
	signingReadErr     error
	openScratchWrite   func() *dal.WriteSession
	signingCascades    AuditReplaySigningCascades
	signingJournal     []replaySigningEvent
	accountTypes       AuditReplayAccountTypes
	accountTypeChanges map[string]map[string]*commonpb.AccountType
	metadataSchema     AuditReplayMetadataSchema
	metadataChanges    map[auditMetadataSchemaKey]*commonpb.MetadataFieldSchema
	txFields           auditReplayTransactionFields
}

// The live processing interface returns bool. The isolated adapter retains
// scratch errors so Replay checks them before interpreting the result or
// persisting any writes for this proposal.
func (s *auditReplayScope) QueryCheckpointExists(id uint64) bool {
	if s.readLiveCheckpoint == nil {
		return s.WriteSet.QueryCheckpointExists(id)
	}
	if exists, staged := s.stagedQueryCheckpoint(id); staged {
		return exists
	}
	if s.checkpointReadErr != nil {
		return false
	}
	exists, err := s.readLiveCheckpoint(id)
	if err != nil {
		s.checkpointReadErr = err

		return false
	}

	return exists
}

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

// AuditReplayLogStore owns the expected log stream. Append receives fresh
// logs after their proposal and signing side effects have committed.
// Finish transfers ownership to the cursor only on success.
type AuditReplayLogStore interface {
	Append([]*commonpb.Log) error
	Finish(context.Context) (cursor.Cursor[*commonpb.Log], error)
	Close() error
}

// AuditReplayScratch owns the disposable state written during replay. It
// hands out only write sessions for batches and ordered reads for comparisons.
type AuditReplayScratch interface {
	dal.OrderedReader
	NewReplayWrite() *dal.WriteSession
	FinishWrites()
	Close() error
}

// AuditReplaySetup selects the isolated engine's optional replay backends.
// The live write set does not use this setup.
type AuditReplaySetup struct {
	ConfigureDerived    func(*StateRegistry, *DerivedRegistry)
	ReadReversionWord   func(ledger string, index uint64) (uint64, error)
	ReadLiveCheckpoint  func(id uint64) (bool, error)
	SigningIndex        AuditReplaySigningIndex
	AccountTypes        AuditReplayAccountTypes
	MetadataSchema      AuditReplayMetadataSchema
	TransactionMetadata AuditReplayTransactionMetadata
	LogStore            AuditReplayLogStore
	Scratch             AuditReplayScratch
}

// NewAuditReplayer creates a replay engine backed by an isolated, empty store
// and cache. The checker supplies Scratch and starts from the fresh FSM
// defaults. A Pebble store may instead be supplied by replay fixtures.
// Coverage is ignored only for chain-verified orders. The optional
// setup selects derived stores before the write set is created;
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
	setup AuditReplaySetup,
	cleanup func() error,
) (*AuditReplayer, error) {
	if (store == nil) == (setup.Scratch == nil) {
		return nil, errors.New("audit replay requires exactly one scratch backend")
	}
	if setup.Scratch != nil && setup.LogStore == nil {
		return nil, errors.New("file-backed audit replay requires a log spool")
	}
	meterProvider := noop.NewMeterProvider()
	registry := NewStateRegistry(replayCache, attributes.New())
	var signingKeys *keystore.KeyStore
	if setup.SigningIndex == nil {
		signingKeys = keystore.NewKeyStore()
	}
	machine, err := NewMachine(
		logger,
		registry,
		NewCacheSnapshotter(logger, registry, nil),
		store,
		dal.NewSentinelFactory(store, false),
		meterProvider,
		signingKeys,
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
	if store != nil {
		if err := NewRecovery(machine, store).RecoverState(); err != nil {
			return nil, fmt.Errorf("initializing audit replay state: %w", err)
		}
	} else {
		// Match recovery of an empty store. The replay has no query
		// checkpoint artifacts and never calls Raft's recovery path.
		machine.State.NextQueryCheckpointID = 1
	}
	if auditKey != "" {
		machine.State.InstallAuditKey([]byte(auditKey))
	}

	derived := NewDerivedRegistry(registry)
	if setup.ConfigureDerived != nil {
		setup.ConfigureDerived(registry, derived)
	}
	derived.replayReversionWord = setup.ReadReversionWord

	writes := newWriteSet(machine, derived)
	writes.auditReplay = true
	writes.spoolAuditReplayLogs = setup.LogStore != nil
	writes.skipLiveCheckpointIndex = setup.ReadLiveCheckpoint != nil

	return &AuditReplayer{
		machine:            machine,
		writeSet:           writes,
		store:              store,
		scratch:            setup.Scratch,
		cleanup:            cleanup,
		logStore:           setup.LogStore,
		readLiveCheckpoint: setup.ReadLiveCheckpoint,
		signingIndex:       setup.SigningIndex,
		accountTypes:       setup.AccountTypes,
		metadataSchema:     setup.MetadataSchema,
		txMetadata:         setup.TransactionMetadata,
	}, nil
}

func (r *AuditReplayer) Close() error {
	if r.machine == nil {
		return nil
	}
	var logErr error
	if r.logStore != nil {
		logErr = r.logStore.Close()
		r.logStore = nil
	}
	err := errors.Join(logErr, closeReplayStore(r.store, r.scratch, r.cleanup))
	r.store, r.machine, r.writeSet, r.scratch, r.cleanup = nil, nil, nil, nil, nil

	return err
}

func closeReplayStore(store *dal.Store, scratch AuditReplayScratch, cleanup func() error) error {
	var err error
	if scratch != nil {
		err = scratch.Close()
	} else {
		err = store.Close()
	}
	if cleanup != nil {
		return errors.Join(err, cleanup())
	}

	return err
}

// AuditReplayResult owns the immutable scratch store after audit replay.
type AuditReplayResult struct {
	cursor.Cursor[*commonpb.Log]

	reader          dal.OrderedReader
	closeReader     func() error
	scratch         AuditReplayScratch
	store           *dal.Store
	cleanup         func() error
	signingCascades AuditReplaySigningCascades
}

// VisitSigningCascade visits descendants stored separately from an expected
// log. The bool distinguishes a split log from an ordinary revocation.
func (c *AuditReplayResult) VisitSigningCascade(ctx context.Context, sequence uint64, visit func(string)) (bool, error) {
	if c.signingCascades == nil {
		return false, nil
	}

	return c.signingCascades.VisitCascade(ctx, c.Reader(), sequence, visit)
}

// CloseLogs releases the log scan while keeping the final projections readable.
func (c *AuditReplayResult) CloseLogs() error {
	if c.Cursor == nil {
		return nil
	}
	err := c.Cursor.Close()
	c.Cursor = nil

	return err
}

func (c *AuditReplayResult) Close() error {
	return errors.Join(c.CloseLogs(), c.closeReader(), closeReplayStore(c.store, c.scratch, c.cleanup))
}

// Reader exposes the completed projections for streaming comparisons. The
// caller must close its iterators before closing the result.
func (c *AuditReplayResult) Reader() dal.OrderedReader {
	return c.reader
}

// Finish returns the logs already written by Replay in sequence order. The
// cursor owns the store and its cleanup. After Finish succeeds,
// the replayer releases its FSM and can no longer be used for replay.
func (r *AuditReplayer) Finish(ctx context.Context) (*AuditReplayResult, error) {
	if r.terminalErr != nil {
		return nil, r.terminalErr
	}
	if r.machine == nil {
		return nil, errors.New("audit replayer no longer owns its store")
	}
	var (
		reader       dal.OrderedReader
		pebbleReader *dal.ReadHandle
		closeReader  = func() error { return nil }
	)
	if r.scratch == nil {
		handle, err := r.store.NewDirectReadHandle()
		if err != nil {
			return nil, err
		}
		reader = dal.OrderedPebble(handle)
		pebbleReader = handle
		closeReader = handle.Close
	} else {
		reader = r.scratch
	}
	var logs cursor.Cursor[*commonpb.Log]
	var err error
	if r.logStore != nil {
		logs, err = r.logStore.Finish(ctx)
	} else {
		logs, err = query.ReadLogsSince(ctx, pebbleReader, 0)
	}
	if err != nil {
		return nil, errors.Join(err, closeReader())
	}
	if r.scratch != nil {
		r.scratch.FinishWrites()
	}
	cascades, _ := r.signingIndex.(AuditReplaySigningCascades)
	result := &AuditReplayResult{
		Cursor: logs, reader: reader, closeReader: closeReader, store: r.store,
		scratch: r.scratch, cleanup: r.cleanup, signingCascades: cascades,
	}
	r.store, r.machine, r.writeSet, r.scratch, r.cleanup = nil, nil, nil, nil, nil
	r.logStore = nil

	return result, nil
}

// Replay applies one successful audited proposal and returns its log headers
// and payloads. A configured cascade store holds revocation descendants out of
// line; read them by sequence from Finish's result. Call proposals in audit order.
// The returned logs are read-only and only valid until the next Replay call.
func (r *AuditReplayer) Replay(at *commonpb.Timestamp, orders []*raftcmdpb.Order, requiredCapabilities ...uint32) (_ []*commonpb.Log, retErr error) {
	if r.terminalErr != nil {
		return nil, r.terminalErr
	}
	if r.machine == nil {
		return nil, errors.New("audit replayer no longer owns its store")
	}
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

	cascades, _ := r.signingIndex.(AuditReplaySigningCascades)
	scope := &auditReplayScope{
		WriteSet: buffer, readLiveCheckpoint: r.readLiveCheckpoint, signingIndex: r.signingIndex,
		openScratchWrite: r.openScratchWrite, signingCascades: cascades,
		accountTypes:   r.accountTypes,
		metadataSchema: r.metadataSchema,
		txFields:       auditReplayTransactionFields{backend: r.txMetadata},
	}
	committed := false
	defer func() {
		if !committed {
			if err := scope.discardSigningCascades(); err != nil {
				retErr = errors.Join(retErr, fmt.Errorf("cleaning up audit replay cascades: %w", err))
				r.terminalErr = retErr
			}
		}
	}()
	var result *processing.OrdersResult
	var processErr domain.Describable
	result, processErr = r.machine.processor.ProcessAuditedOrders(orders, auditReplayScopeFactory{scope: scope}, scope, requiredCapabilities)
	if scope.signingReadErr != nil {
		return nil, fmt.Errorf("reading audit replay signing index: %w", scope.signingReadErr)
	}
	if scope.txFields.err != nil {
		return nil, fmt.Errorf("recording audit replay transaction metadata: %w", scope.txFields.err)
	}
	if scope.checkpointReadErr != nil {
		return nil, fmt.Errorf("reading audit replay checkpoint: %w", scope.checkpointReadErr)
	}
	if processErr != nil {
		return nil, fmt.Errorf("processing audited orders: %w", processErr)
	}
	if validateErr := buffer.ValidateTransientVolumes(scope); validateErr != nil {
		return nil, fmt.Errorf("validating audited transient volumes: %w", validateErr)
	}

	batch := r.openScratchWrite()
	defer func() { _ = batch.Cancel() }()

	if err := scope.stageSigningCascades(batch); err != nil {
		return nil, err
	}
	if err := scope.stageAccountTypes(batch); err != nil {
		return nil, err
	}
	if err := scope.stageMetadataFields(batch); err != nil {
		return nil, err
	}
	if err := scope.txFields.stage(batch); err != nil {
		return nil, fmt.Errorf("staging audit replay transaction metadata: %w", err)
	}
	if r.signingIndex != nil && len(buffer.pendingSigningKeyUpdates) != 0 {
		if err := r.signingIndex.Stage(batch, buffer.auditReplaySigningUpdates); err != nil {
			return nil, fmt.Errorf("staging audit replay signing index: %w", err)
		}
	}
	if err := buffer.Merge(batch, result.Logs); err != nil {
		r.terminalErr = fmt.Errorf("merging audited orders: %w", err)

		return nil, r.terminalErr
	}
	if err := batch.Commit(); err != nil {
		r.terminalErr = fmt.Errorf("committing audited orders: %w", err)

		return nil, r.terminalErr
	}
	committed = true
	if err := scope.commitSigningJournal(); err != nil {
		r.terminalErr = fmt.Errorf("committing audit replay signing journal: %w", err)

		return nil, r.terminalErr
	}
	if r.logStore != nil {
		if err := r.logStore.Append(result.CreatedLogs); err != nil {
			r.terminalErr = fmt.Errorf("writing expected audit replay logs: %w", err)

			return nil, r.terminalErr
		}
	}

	// Only callers that can reconstruct evicted entries should configure
	// a finite rotation interval for this isolated cache.
	r.replaySeq++
	r.machine.Registry.Cache.CheckRotationNeeded(r.replaySeq)

	return result.CreatedLogs, nil
}

func (r *AuditReplayer) openScratchWrite() *dal.WriteSession {
	if r.scratch != nil {
		return r.scratch.NewReplayWrite()
	}

	return r.store.OpenWriteSession()
}
