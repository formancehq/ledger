package state

import (
	"context"
	"errors"
	"fmt"
	"os"

	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/protobuf/proto"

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
	"github.com/formancehq/ledger/v3/internal/storage/pebblecfg"
)

// AuditReplayer executes chain-verified orders against an isolated empty FSM
// state. It is used by the store checker to derive logs and projections from
// the audit chain instead of treating the persisted Log projection as truth.
type AuditReplayer struct {
	machine   *Machine
	store     *dal.Store
	dir       string
	replaySeq uint64
}

// attachAuditReplayFallback wires a Pebble read-through loader onto a
// KeyStore in the isolated AuditReplayer so its dual-generation cache can
// rotate and bound memory without losing previously committed state.
func attachAuditReplayFallback[K attributes.Key, V proto.Message](
	entry *CacheAwareEntry[K, V],
	store *dal.Store,
	loadOldOnPut bool,
	bloomBytes int,
) {
	attr := entry.Attr()
	entry.KeyStore().SetFallbackLoader(func(canonical []byte) (V, bool, error) {
		val, err := attr.Get(store, canonical)
		if err != nil {
			var zero V

			return zero, false, err
		}
		if any(val) == nil || !val.ProtoReflect().IsValid() {
			var zero V

			return zero, false, nil
		}

		return val, true, nil
	}, loadOldOnPut, bloomBytes)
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
	// Size its Pebble resources for a short-lived scratch store rather than the
	// primary production store (which defaults to a 1 GiB block cache and 256 MiB
	// memtables).
	storeConfig.DisableWAL = true
	storeConfig.CacheSize = 16 << 20
	storeConfig.MemTableSize = 16 << 20
	storeConfig.MemTableStopWritesThreshold = 2
	storeConfig.TargetFileSize = 16 << 20
	storeConfig.LBaseMaxBytes = 64 << 20
	storeConfig.MaxConcurrentCompactions = 1
	storeConfig.Compression = pebblecfg.LevelCompression{
		pebblecfg.NoCompression,
		pebblecfg.NoCompression,
		pebblecfg.NoCompression,
		pebblecfg.NoCompression,
		pebblecfg.NoCompression,
		pebblecfg.NoCompression,
		pebblecfg.NoCompression,
	}
	store, err := dal.NewStore(dir, logger, meter, storeConfig)
	if err != nil {
		_ = os.RemoveAll(dir)

		return nil, fmt.Errorf("creating audit replay store: %w", err)
	}

	c, err := cache.New(5000, meter)
	if err != nil {
		_ = store.Close()
		_ = os.RemoveAll(dir)

		return nil, fmt.Errorf("creating audit replay cache: %w", err)
	}

	registry := NewStateRegistry(c, attributes.New())
	// Fixed-size Bloom filters (~1.9 MiB total) let cache misses on
	// never-written keys (especially unique transaction references) avoid most
	// fallback Pebble reads during replay (false positives still consult
	// Pebble), while cache rotation bounds live heap memory.
	attachAuditReplayFallback(registry.Volumes, store, true, 256<<10)
	attachAuditReplayFallback(registry.AccountMetadata, store, false, 256<<10)
	attachAuditReplayFallback(registry.References, store, false, 1<<20)
	attachAuditReplayFallback(registry.Ledgers, store, false, 16<<10)
	attachAuditReplayFallback(registry.Boundaries, store, false, 16<<10)
	attachAuditReplayFallback(registry.SinkConfigs, store, false, 16<<10)
	attachAuditReplayFallback(registry.NumscriptVersions, store, false, 16<<10)
	attachAuditReplayFallback(registry.Transactions, store, false, 256<<10)
	attachAuditReplayFallback(registry.NumscriptContents, store, false, 16<<10)
	attachAuditReplayFallback(registry.PreparedQueries, store, false, 16<<10)
	attachAuditReplayFallback(registry.LedgerMetadata, store, false, 16<<10)
	attachAuditReplayFallback(registry.Indexes, store, false, 16<<10)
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
	if r.store == nil {
		return nil
	}
	err := errors.Join(r.store.Close(), os.RemoveAll(r.dir))
	r.store, r.machine, r.dir = nil, nil, ""

	return err
}

type auditReplayLogCursor struct {
	cursor.Cursor[*commonpb.Log]

	reader *dal.ReadHandle
	store  *dal.Store
	dir    string
}

func (c *auditReplayLogCursor) Close() error {
	return errors.Join(c.Cursor.Close(), c.reader.Close(), c.store.Close(), os.RemoveAll(c.dir))
}

// Finish returns the logs already written by Replay in sequence order. The
// cursor owns the temporary store and removes it on Close. After Finish succeeds,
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
	result := &auditReplayLogCursor{Cursor: logs, reader: reader, store: r.store, dir: r.dir}
	r.store, r.machine, r.dir = nil, nil, ""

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

	batch := r.store.OpenWriteSession()
	defer func() { _ = batch.Cancel() }()

	if err := buffer.Merge(batch, result.Logs); err != nil {
		return nil, fmt.Errorf("merging audited orders: %w", err)
	}
	if err := batch.Commit(); err != nil {
		return nil, fmt.Errorf("committing audited orders: %w", err)
	}

	// Rotate the replayer's isolated dual-generation cache periodically so
	// committed entries do not accumulate unboundedly in RAM across long audit
	// histories. Any evicted entry is transparently reloaded from r.store
	// through the fallback loader.
	r.replaySeq++
	r.machine.Registry.Cache.CheckRotationNeeded(r.replaySeq)

	return result.CreatedLogs, nil
}
