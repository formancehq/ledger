package state

import (
	"errors"
	"fmt"

	"go.opentelemetry.io/otel/metric"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/crypto/keystore"
	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/cache"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// IsolatedOrderExecutor applies audited business orders against a private
// write set. The caller owns the cache and storage, and must discard them
// if Err reports that a write may have partially applied. Calls are serial.
type IsolatedOrderExecutor struct {
	processor     *processing.RequestProcessor
	writeSet      *WriteSet
	openWrite     func() *dal.WriteSession
	checkCoverage func(byte, processing.CoverageKey) error
	terminalErr   error

	readLiveCheckpoint func(uint64) (bool, error)
	signingIndex       AuditReplaySigningIndex
	accountTypes       AuditReplayAccountTypes
	metadataSchema     AuditReplayMetadataSchema
	txMetadata         AuditReplayTransactionMetadata
}

// IsolatedOrderSetup supplies the isolated write path with storage adapters
// and an explicit coverage policy. It does not configure live Raft apply.
type IsolatedOrderSetup struct {
	ConfigureDerived    func(*StateRegistry, *DerivedRegistry)
	ReadReversionWord   func(ledger string, index uint64) (uint64, error)
	ReadLiveCheckpoint  func(id uint64) (bool, error)
	SigningIndex        AuditReplaySigningIndex
	AccountTypes        AuditReplayAccountTypes
	MetadataSchema      AuditReplayMetadataSchema
	TransactionMetadata AuditReplayTransactionMetadata
	CheckCoverage       func(byte, processing.CoverageKey) error
	PersistLogs         bool // write history rows into the batch instead of just returning them
}

// NewIsolatedOrderExecutor starts at empty business state, with no Raft,
// live restore or snapshot dependencies. The supplied write sessions must
// address only the caller's private state.
func NewIsolatedOrderExecutor(
	logger logging.Logger,
	meter metric.Meter,
	replayCache *cache.Cache,
	openWrite func() *dal.WriteSession,
	setup IsolatedOrderSetup,
) (*IsolatedOrderExecutor, error) {
	if openWrite == nil || setup.CheckCoverage == nil {
		return nil, errors.New("isolated execution requires write sessions and an explicit coverage policy")
	}
	processor, err := processing.NewRequestProcessor(meter, 0)
	if err != nil {
		return nil, fmt.Errorf("creating isolated order processor: %w", err)
	}
	registry := NewStateRegistry(replayCache, attributes.New())
	derived := NewDerivedRegistry(registry)
	if setup.ConfigureDerived != nil {
		setup.ConfigureDerived(registry, derived)
	}
	derived.replayReversionWord = setup.ReadReversionWord

	initial := NewFSMState("")
	initial.NextQueryCheckpointID = 1
	var signingKeys *keystore.KeyStore
	if setup.SigningIndex == nil {
		signingKeys = keystore.NewKeyStore()
	}
	writes := newWriteSet(writeSetContext{
		state: &initial, registry: registry, keys: signingKeys,
		shared: NewSharedState(), logger: logger,
	}, derived)
	writes.auditReplay = true
	writes.skipLogPersistence = !setup.PersistLogs
	writes.skipLiveCheckpointIndex = setup.ReadLiveCheckpoint != nil

	return &IsolatedOrderExecutor{
		processor: processor, writeSet: writes, openWrite: openWrite, checkCoverage: setup.CheckCoverage,
		readLiveCheckpoint: setup.ReadLiveCheckpoint, signingIndex: setup.SigningIndex,
		accountTypes: setup.AccountTypes, metadataSchema: setup.MetadataSchema,
		txMetadata: setup.TransactionMetadata,
	}, nil
}

// Err reports a terminal failure that can leave partial isolated state.
func (r *IsolatedOrderExecutor) Err() error { return r.terminalErr }

type auditReplayScopeFactory struct{ scope processing.Scope }

type auditReplayScope struct {
	*WriteSet

	checkCoverage func(byte, processing.CoverageKey) error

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
// scratch errors so Execute checks them before interpreting the result or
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

func (s *auditReplayScope) CheckCoverage(kind byte, key processing.CoverageKey) error {
	return s.checkCoverage(kind, key)
}
func (s *auditReplayScope) ForOrder(_, _ []byte) processing.Scope { return s }

func (f auditReplayScopeFactory) NewScope(_ []byte) (processing.Scope, error) {
	return f.scope, nil
}

func (f auditReplayScopeFactory) NewProposalScope() (processing.Scope, error) {
	return f.scope, nil
}

// Execute applies one successful audited proposal and returns its log headers
// and payloads. A configured cascade store holds revocation descendants out of
// line; the caller can read them by sequence after execution. Execute proposals
// in audit order.
// The returned logs are read-only and only valid until the next Execute call.
func (r *IsolatedOrderExecutor) Execute(at *commonpb.Timestamp, orders []*raftcmdpb.Order, requiredCapabilities ...uint32) (_ []*commonpb.Log, retErr error) {
	if r.terminalErr != nil {
		return nil, r.terminalErr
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
		openScratchWrite: r.openWrite, signingCascades: cascades,
		checkCoverage:  r.checkCoverage,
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
	result, processErr = r.processor.ProcessAuditedOrders(orders, auditReplayScopeFactory{scope: scope}, scope, requiredCapabilities)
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

	batch := r.openWrite()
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

	return result.CreatedLogs, nil
}
