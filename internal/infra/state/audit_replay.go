package state

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"

	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/crypto/keystore"
	"github.com/formancehq/ledger/v3/internal/domain/processing"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/cache"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// AuditReplayer executes chain-verified orders against an isolated empty FSM
// state. It is used by the store checker to derive logs and projections from
// the audit chain instead of treating the persisted Log projection as truth.
type AuditReplayer struct {
	machine *Machine
	store   *dal.Store
	dir     string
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

// NewAuditReplayer creates an isolated replay engine. Coverage bits are
// deliberately ignored: they are an admission/performance contract, while the
// checker already has the complete chain-bound orders and must reproduce their
// business effects without consulting the live projections.
func NewAuditReplayer(logger logging.Logger, auditKey string) (*AuditReplayer, error) {
	dir, err := os.MkdirTemp("", "checker-audit-replay-*")
	if err != nil {
		return nil, fmt.Errorf("creating audit replay directory: %w", err)
	}

	meterProvider := noop.NewMeterProvider()
	meter := meterProvider.Meter("checker.audit_replay")
	storeConfig := dal.DefaultConfig()
	// The audit replayer is disposable: it is never reopened or used as a
	// recovery source after a process restart. Avoiding a WAL prevents a failed
	// WAL rotation from taking down CheckStore while preserving same-process
	// read-after-write semantics for the replay.
	store, err := dal.NewEphemeralStore(dir, logger, meter, storeConfig)
	if err != nil {
		_ = os.RemoveAll(dir)

		return nil, fmt.Errorf("creating audit replay store: %w", err)
	}

	c, err := cache.New(1000, meter)
	if err != nil {
		_ = store.Close()
		_ = os.RemoveAll(dir)

		return nil, fmt.Errorf("creating audit replay cache: %w", err)
	}

	registry := NewStateRegistry(c, attributes.New())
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
		_ = store.Close()
		_ = os.RemoveAll(dir)

		return nil, fmt.Errorf("creating audit replay machine: %w", err)
	}
	if err := NewRecovery(machine, store).RecoverState(); err != nil {
		_ = store.Close()
		_ = os.RemoveAll(dir)

		return nil, fmt.Errorf("initializing audit replay state: %w", err)
	}
	if auditKey != "" {
		machine.State.InstallAuditKey([]byte(auditKey))
	}

	return &AuditReplayer{machine: machine, store: store, dir: dir}, nil
}

func (r *AuditReplayer) Close() error {
	err := r.store.Close()
	_ = os.RemoveAll(r.dir)

	return err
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
func (r *AuditReplayer) Replay(at *commonpb.Timestamp, orders []*raftcmdpb.Order, requiredCapabilities ...uint32) ([]*commonpb.Log, error) {
	buffer := r.machine.writeSet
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
	// Audited orders have no execution-plan coverage bits. The live FSM opens
	// touched account lifetimes after transient validation and before Merge;
	// replay must do the same so subsequent orders resolve the same volume base.
	if incarnationErr := buffer.ensureAccountIncarnations(scope, result.MinLogSequence); incarnationErr != nil {
		return nil, fmt.Errorf("opening audited account incarnations: %w", incarnationErr)
	}
	if err := r.reclassifyAccounts(scope, result.CreatedLogs); err != nil {
		return nil, fmt.Errorf("reclassifying audited account incarnations: %w", err)
	}

	batch := r.store.OpenWriteSession()
	defer func() { _ = batch.Cancel() }()

	if err := buffer.Merge(batch, result.Logs); err != nil {
		return nil, fmt.Errorf("merging audited orders: %w", err)
	}
	if err := batch.Commit(); err != nil {
		return nil, fmt.Errorf("committing audited orders: %w", err)
	}

	logs := make([]*commonpb.Log, len(result.CreatedLogs))
	for i, log := range result.CreatedLogs {
		logs[i] = log.CloneVT()
	}

	return logs, nil
}

// reclassifyAccounts derives candidates from replayed chart changes and the
// isolated store, since admission's scan and horizon are absent from the
// audit orders. Actual writes in this proposal were already classified.
func (r *AuditReplayer) reclassifyAccounts(scope *auditReplayScope, logs []*commonpb.Log) error {
	var reader *dal.ReadHandle
	defer func() {
		if reader != nil {
			_ = reader.Close()
		}
	}()
	var candidates []accountReclassification
	seen := make(map[domain.AccountKey]struct{})
	staged := scope.Derived.AccountIncarnations.DirtyValues()
	for _, log := range logs {
		apply := log.GetPayload().GetApply()
		if slices.Contains(scope.deletedLedgers, apply.GetLedgerName()) {
			continue
		}
		data := apply.GetLog().GetData()
		pattern := data.GetAddedAccountType().GetAccountType()
		removed := data.GetRemovedAccountType()
		if removed == nil && (pattern == nil || pattern.GetPersistence() != commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL) {
			continue
		}
		if reader == nil {
			var err error
			reader, err = r.store.NewReadHandle()
			if err != nil {
				return fmt.Errorf("opening reclassification snapshot: %w", err)
			}
		}

		var include func(string) bool
		if removed != nil {
			info, err := query.GetLedgerByName(context.Background(), reader, apply.GetLedgerName())
			if errors.Is(err, domain.ErrNotFound) {
				continue
			}
			if err != nil {
				return err
			}
			pattern, include = attributes.AccountTypeRemovalScan(info.GetAccountTypes(), removed.GetName())
		}

		if err := attributes.ScanAccountTypeReclassification(context.Background(), reader, apply.GetLedgerName(), pattern, include, func(key domain.AccountKey, row *commonpb.AccountIncarnation) error {
			if _, touched := staged[key]; touched {
				return nil
			}
			if _, duplicate := seen[key]; !duplicate {
				seen[key] = struct{}{}
				candidates = append(candidates, accountReclassification{key: key, row: row})
			}

			return nil
		}); err != nil {
			return err
		}
	}
	if err := scope.stageAccountTypeReclassifications(scope, candidates); err != nil {
		return err
	}

	return nil
}
