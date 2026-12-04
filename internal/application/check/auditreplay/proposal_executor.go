package auditreplay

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
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// proposalExecutor applies audited business orders against a private
// write set. The caller owns the cache and storage, and must discard them
// if err reports that a write may have partially applied. Calls are serial.
type proposalExecutor struct {
	processor   *processing.RequestProcessor
	writeSet    *state.WriteSet
	openWrite   func() *dal.WriteSession
	terminalErr error

	readLiveCheckpoint func(uint64) (bool, error)
	signingIndex       auditReplaySigningIndex
	accountTypes       auditReplayAccountTypes
	metadataSchema     auditReplayMetadataSchema
	txMetadata         auditReplayTransactionMetadata
}

// replaySetup supplies the isolated write path with storage adapters
// for committed replay state. It does not configure live Raft apply.
type replaySetup struct {
	ConfigureDerived    func(*state.StateRegistry, *state.DerivedRegistry)
	ReadReversionWord   func(ledger string, index uint64) (uint64, error)
	ReadLiveCheckpoint  func(id uint64) (bool, error)
	SigningIndex        auditReplaySigningIndex
	AccountTypes        auditReplayAccountTypes
	MetadataSchema      auditReplayMetadataSchema
	TransactionMetadata auditReplayTransactionMetadata
	PersistLogs         bool // write history rows into the batch instead of just returning them
}

// newProposalExecutor starts at empty business state, with no Raft,
// live restore or snapshot dependencies. The supplied write sessions must
// address only the caller's private state.
func newProposalExecutor(
	logger logging.Logger,
	meter metric.Meter,
	replayCache *cache.Cache,
	openWrite func() *dal.WriteSession,
	setup replaySetup,
) (*proposalExecutor, error) {
	if openWrite == nil {
		return nil, errors.New("audit replay requires scratch write sessions")
	}
	processor, err := processing.NewRequestProcessor(meter, 0)
	if err != nil {
		return nil, fmt.Errorf("creating isolated order processor: %w", err)
	}
	registry := state.NewStateRegistry(replayCache, attributes.New())
	derived := state.NewDerivedRegistry(registry)
	if setup.ConfigureDerived != nil {
		setup.ConfigureDerived(registry, derived)
	}
	var signingKeys *keystore.KeyStore
	if setup.SigningIndex == nil {
		signingKeys = keystore.NewKeyStore()
	}
	writes := state.NewIsolatedWriteSet(logger, registry, derived, state.IsolatedWriteSetOptions{
		SigningKeys: signingKeys, ReadReversionWord: setup.ReadReversionWord,
		PersistLogs: setup.PersistLogs, TrackCheckpoints: setup.ReadLiveCheckpoint == nil,
	})

	return &proposalExecutor{
		processor: processor, writeSet: writes, openWrite: openWrite,
		readLiveCheckpoint: setup.ReadLiveCheckpoint, signingIndex: setup.SigningIndex,
		accountTypes: setup.AccountTypes, metadataSchema: setup.MetadataSchema,
		txMetadata: setup.TransactionMetadata,
	}, nil
}

// err reports a terminal failure that can leave partial isolated state.
func (r *proposalExecutor) err() error { return r.terminalErr }

type auditReplayScopeFactory struct{ scope processing.Scope }

type auditReplayScope struct {
	*state.WriteSet

	readLiveCheckpoint func(uint64) (bool, error)
	checkpointReadErr  error
	signingIndex       auditReplaySigningIndex
	signingReadErr     error
	stagedSigning      bool
	openScratchWrite   func() *dal.WriteSession
	signingCascades    auditReplaySigningCascades
	signingJournal     []replaySigningEvent
	accountTypes       auditReplayAccountTypes
	accountTypeChanges map[string]map[string]*commonpb.AccountType
	metadataSchema     auditReplayMetadataSchema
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
	if exists, staged := s.StagedQueryCheckpoint(id); staged {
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

// A verified audit proposal has no Raft preload plan. Every canonical read
// here uses only the isolated write set and its audit-derived state.
func (*auditReplayScope) CheckCoverage(byte, processing.CoverageKey) error { return nil }
func (s *auditReplayScope) ForOrder(_, _ []byte) processing.Scope          { return s }

func (f auditReplayScopeFactory) NewScope(_ []byte) (processing.Scope, error) {
	return f.scope, nil
}

func (f auditReplayScopeFactory) NewProposalScope() (processing.Scope, error) {
	return f.scope, nil
}

// executeStream applies exactly one proposal with a common write set. The
// returned logs are read-only and only valid until the next execution.
func (r *proposalExecutor) executeStream(at *commonpb.Timestamp, visit OrderVisit, requiredCapabilities ...uint32) (_ []*commonpb.Log, retErr error) {
	if r.terminalErr != nil {
		return nil, r.terminalErr
	}
	buffer := r.writeSet
	buffer.Reset(at)

	// Admission-only technical fields are outside the order's logical identity,
	// and older audit rows predate some of them. Reconstruct a missing revert
	// observation from the audit-derived replay state so the current processor
	// can execute the historical business order.
	var (
		count         int
		metadataBytes uint64
		revertDigests map[int][]byte
		preflightErr  error
	)
	if err := visit(func(order *raftcmdpb.Order) bool {
		index := count
		count++
		metadataBytes += domain.OrderMetadataSize(order)
		ls := order.GetLedgerScoped()
		revert := ls.GetApply().GetRevertTransaction()
		if revert == nil || len(order.GetTechnical().GetRevertTargetDigest()) != 0 {
			return true
		}
		stored, err := buffer.TransactionStates().Get(domain.TransactionKey{
			LedgerName: ls.GetLedger(),
			ID:         revert.GetTransactionId(),
		})
		if err != nil && !errors.Is(err, domain.ErrNotFound) {
			preflightErr = fmt.Errorf("reading audit replay revert target: %w", err)

			return false
		}
		var postings []*commonpb.Posting
		if stored != nil {
			postings = stored.Mutate().GetPostings()
		}
		if revertDigests == nil {
			revertDigests = make(map[int][]byte)
		}
		revertDigests[index] = domain.RevertTargetDigest(postings, stored != nil)

		return true
	}); err != nil {
		return nil, err
	}
	if preflightErr != nil {
		return nil, preflightErr
	}

	cascades, _ := r.signingIndex.(auditReplaySigningCascades)
	scope := &auditReplayScope{
		WriteSet: buffer, readLiveCheckpoint: r.readLiveCheckpoint, signingIndex: r.signingIndex,
		openScratchWrite: r.openWrite, signingCascades: cascades,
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
	var readErr error
	result, processErr := r.processor.ProcessAuditedOrderStream(func(yield func(int, *raftcmdpb.Order) bool) {
		index := 0
		extra, stopped := false, false
		readErr = visit(func(order *raftcmdpb.Order) bool {
			if index >= count {
				extra = true

				return false
			}
			if digest, ok := revertDigests[index]; ok {
				if order.GetTechnical() == nil {
					order.Technical = &raftcmdpb.OrderTechnical{}
				}
				order.Technical.RevertTargetDigest = digest
			}
			i := index
			index++

			stopped = !yield(i, order)

			return !stopped
		})
		if readErr == nil && extra {
			readErr = errors.New("audit order stream grew after preflight")
		} else if readErr == nil && !stopped && index != count {
			readErr = fmt.Errorf("audit order stream ended after %d of %d orders", index, count)
		}
	}, count, metadataBytes, auditReplayScopeFactory{scope: scope}, scope, requiredCapabilities)
	if readErr != nil {
		return nil, readErr
	}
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
	if validateErr := buffer.ValidateTransientVolumesWithAccountTypes(scope, accountTypeVisitor(scope)); validateErr != nil {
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
	if r.signingIndex != nil && scope.stagedSigning {
		if err := r.signingIndex.Stage(batch, func(yield func(auditReplaySigningUpdate) bool) {
			buffer.VisitStagedSigningUpdates(func(key, parent string, remove bool) bool {
				return yield(auditReplaySigningUpdate{KeyID: key, ParentKeyID: parent, Remove: remove})
			})
		}); err != nil {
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

// accountTypeVisitor uses the checker index when configured. Pebble fixtures
// may keep definitions inline while still validating them one at a time.
func accountTypeVisitor(scope *auditReplayScope) func(string, func(string, commonpb.AccountTypeReader) bool) error {
	if view := scope.AuditAccountTypes(); view != nil {
		return view.VisitLedgerAccountTypes
	}

	return nil
}
