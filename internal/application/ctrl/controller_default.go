package ctrl

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"github.com/cockroachdb/pebble/v2"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/analysis"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/pkg/cursor"
	"github.com/formancehq/ledger/v3/internal/pkg/sensitive"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
	"github.com/formancehq/ledger/v3/internal/storage/usagestore"
	"github.com/formancehq/ledger/v3/pkg/pagecursor"
)

const (
	// DefaultPageSize is used when callers pass pageSize=0 (unspecified).
	DefaultPageSize uint32 = query.DefaultPageSize
	// MaxPageSize is the hard server-side upper bound for user-visible list
	// queries (number of items rendered per page).
	MaxPageSize uint32 = query.MaxPageSize
	// MaxFetchSize is the internal cap on what the controller can fetch from
	// the read store. It is MaxPageSize+1 to give the gRPC handler one extra
	// item for peek-ahead — sendPagedToStream uses that extra item to decide
	// whether to publish an x-next-cursor trailer without ever sending it to
	// the client.
	MaxFetchSize uint32 = MaxPageSize + 1
)

// releasingCloser closes a read handle and drops the reclamation hold taken
// with it (see query.OpenQueryHandle), so a cursor that outlives the
// handler frees both at the same moment.
type releasingCloser struct {
	handle  io.Closer
	release func()
}

type joinedCloser []io.Closer

func (c joinedCloser) Close() error {
	var err error
	for _, closer := range c {
		err = errors.Join(err, closer.Close())
	}

	return err
}

func (c releasingCloser) Close() error {
	defer c.release()

	return c.handle.Close()
}

// ClampPageSize applies the shared default and maximum to a user-visible page.
func ClampPageSize(pageSize uint32) uint32 {
	return query.ClampPageSize(pageSize)
}

// ClampFetchSize is the internal variant used by controllers to size their
// actual read-store query. It allows one extra item past MaxPageSize so the
// gRPC handler can peek-ahead: sendPagedToStream uses the extra item to
// decide whether to publish an x-next-cursor trailer without ever sending it
// to the client.
func ClampFetchSize(pageSize uint32) uint32 {
	if pageSize == 0 {
		return DefaultPageSize
	}

	if pageSize > MaxFetchSize {
		return MaxFetchSize
	}

	return pageSize
}

var (
	tracer         = otel.Tracer("ctrl")
	base64Encoding = base64.RawURLEncoding
)

//go:generate mockgen -write_source_comment=false -write_package_comment=false -source controller_default.go -destination controller_default_generated_test.go -package ctrl . Admission
type Admission interface {
	Admit(ctx context.Context, req *servicepb.ApplyRequest) (*domain.ApplyResult, error)
	AdmitClusterPolicy(ctx context.Context, policy *commonpb.ClusterPolicy) (*domain.ApplyResult, error)
	Barrier(ctx context.Context) (uint64, error)
}

// DefaultController is the default implementation of the Controller interface.
// It is responsible for forwarding requests to the Raft admission layer.
// The FSM is responsible for interpreting requests, validating, and applying changes.
// Idempotency is handled in the FSM to ensure consistency in the Raft log.
type DefaultController struct {
	logger       logging.Logger
	admission    Admission
	store        *dal.Store
	attrs        *attributes.Attributes
	readStore    *readstore.Store
	usageStore   *usagestore.Store
	redactor     *sensitive.Service
	accountTypes *accountTypeCache

	// historical is true on clones produced by WithStores — reads are then
	// served from a point-in-time checkpoint. usage counters are excluded
	// from historical responses because the usagestore does not participate
	// in the query-checkpoint mechanism; serving live values inside an
	// otherwise historical response would produce a non-deterministic view.
	historical bool

	applyDuration metric.Float64Histogram
}

// NewDefaultController creates a new default controller.
func NewDefaultController(
	admission Admission,
	store *dal.Store,
	logger logging.Logger,
	attrs *attributes.Attributes,
	readStore *readstore.Store,
	usageStore *usagestore.Store,
	meter metric.Meter,
	redactor *sensitive.Service,
) *DefaultController {
	applyDuration, err := meter.Float64Histogram(
		"ctrl.apply.duration",
		metric.WithDescription("End-to-end duration of a batch Apply call"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(
			0, 0.0001, 0.0005, 0.002, 0.01, 0.05, 0.2, 1,
		),
	)
	if err != nil {
		panic(err)
	}

	return &DefaultController{
		logger:        logger,
		admission:     admission,
		store:         store,
		attrs:         attrs,
		readStore:     readStore,
		usageStore:    usageStore,
		redactor:      redactor,
		accountTypes:  newAccountTypeCache(128),
		applyDuration: applyDuration,
	}
}

// ListLedgers returns a cursor over all active (non-deleted) ledgers.
func (ctrl *DefaultController) ListLedgers(ctx context.Context) (cursor.Cursor[*commonpb.LedgerInfo], error) {
	handle, err := ctrl.store.NewReadHandle()
	if err != nil {
		return nil, fmt.Errorf("creating read handle: %w", err)
	}

	c, err := query.ReadLedgers(ctx, handle)
	if err != nil {
		_ = handle.Close()

		return nil, err
	}
	// Filter out soft-deleted ledgers, enrich with metadata, close handle when cursor closes
	filtered := cursor.NewFilteredCursor(c, func(ledger *commonpb.LedgerInfo) bool {
		if ledger.GetDeletedAt() != nil {
			return false
		}

		// Best-effort enrichment — metadata is decorative, not critical for listing
		_ = query.EnrichLedgerMetadata(handle, ctrl.attrs, ledger)

		return true
	})

	return &ledgerInfoCursor{Cursor: cursor.NewClosingCursor(filtered, handle), ctx: ctx, handle: handle, attrs: ctrl.attrs}, nil
}

func (ctrl *DefaultController) GetTransaction(ctx context.Context, ledgerName string, transactionID uint64) (*commonpb.Transaction, error) {
	return ctrl.GetTransactionFrom(ctx, ctrl.store, ledgerName, transactionID)
}

// WithStores returns a shallow copy of the controller whose reads are served
// from the given main store and read index instead of the live ones. It is
// intended for read-only query-checkpoint access: callers open a checkpoint's
// stores and route GetAccount/ListAccounts/GetLedgerStats/etc. through the
// returned controller. Write paths must not be used on the result.

func (ctrl *DefaultController) WithStores(store *dal.Store, readStore *readstore.Store) *DefaultController {
	clone := *ctrl
	clone.store = store
	clone.readStore = readStore
	clone.historical = true

	return &clone
}

// GetTransactionFrom reads a transaction using the provided store (live or checkpoint).
func (ctrl *DefaultController) GetTransactionFrom(ctx context.Context, store *dal.Store, ledgerName string, transactionID uint64) (*commonpb.Transaction, error) {
	_, span := tracer.Start(ctx, "ctrl.get_transaction",
		trace.WithAttributes(
			attribute.String("ledger", ledgerName),
			attribute.Int64("transaction_id", int64(transactionID)), // #nosec G115 -- The span uses a signed integer attribute for the transaction ID; no ledger operation uses that representation.
		))
	defer span.End()

	handle, err := store.NewReadHandle()
	if err != nil {
		return nil, fmt.Errorf("creating read handle: %w", err)
	}

	defer func() { _ = handle.Close() }()

	ledgerInfo, err := query.GetLedgerByName(ctx, handle, ledgerName)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return nil, commonpb.NewNotFoundError("ledger %s not found", ledgerName)
		}

		return nil, err
	}

	return ctrl.buildTransaction(ctx, handle, ledgerInfo.GetName(), transactionID)
}

// buildTransaction builds a transaction from its stored state and creation log.
func (ctrl *DefaultController) buildTransaction(ctx context.Context, reader dal.PebbleReader, ledgerName string, transactionID uint64) (*commonpb.Transaction, error) {
	state, err := query.ReadTransactionState(ctx, reader, ctrl.attrs.Transaction, ledgerName, transactionID)
	if err != nil {
		return nil, fmt.Errorf("reading transaction state for %d: %w", transactionID, err)
	}

	if state == nil || state.GetCreatedByLog() == 0 {
		return nil, commonpb.NewNotFoundError("transaction %d not found", transactionID)
	}

	return assembleTransactionFromState(ctx, reader, transactionID, state)
}

// assembleTransactionFromState builds a transaction from its TransactionState and the creation log.
// Metadata values are returned verbatim — declared_type is an index hint, not
// an API contract, so reads do not coerce.
func assembleTransactionFromState(ctx context.Context, reader dal.PebbleReader, transactionID uint64, state *commonpb.TransactionState) (*commonpb.Transaction, error) {
	log, err := query.ReadLogBySequence(ctx, reader, state.GetCreatedByLog())
	if err != nil {
		return nil, fmt.Errorf("getting system log %d: %w", state.GetCreatedByLog(), err)
	}

	if log == nil {
		// Log history is permanent: a transaction whose state exists but whose
		// creation log is missing is a corrupt store, never a routine miss.
		return nil, fmt.Errorf("invariant: transaction %d has state but its creation log %d is missing", transactionID, state.GetCreatedByLog())
	}

	applyLog, ok := log.GetPayload().GetType().(*commonpb.LogPayload_Apply)
	if !ok || applyLog.Apply == nil || applyLog.Apply.GetLog() == nil {
		return nil, fmt.Errorf("log %d does not contain an apply log", state.GetCreatedByLog())
	}

	ledgerLog := applyLog.Apply.GetLog()

	var tx *commonpb.Transaction

	switch payload := ledgerLog.GetData().GetPayload().(type) {
	case *commonpb.LedgerLogPayload_CreatedTransaction:
		if payload.CreatedTransaction == nil || payload.CreatedTransaction.GetTransaction() == nil {
			return nil, errors.New("invalid log payload: missing transaction")
		}

		tx = payload.CreatedTransaction.GetTransaction()
	case *commonpb.LedgerLogPayload_RevertedTransaction:
		if payload.RevertedTransaction == nil || payload.RevertedTransaction.GetRevertTransaction() == nil {
			return nil, errors.New("invalid log payload: missing revert transaction")
		}

		tx = payload.RevertedTransaction.GetRevertTransaction()
	default:
		return nil, fmt.Errorf("ledger log %d does not contain a transaction", ledgerLog.GetId())
	}

	tx.Reverted = state.GetRevertedByTransaction() > 0

	// The revert relationship is tracked structurally on the state, not in the
	// create log: reverted_by_transaction + reverted_at on the reverted original,
	// reverts_transaction on the compensating transaction.
	tx.RevertedByTransaction = state.GetRevertedByTransaction()
	tx.RevertedAt = state.GetRevertedAt()
	tx.RevertsTransaction = state.GetRevertsTransaction()

	// Absent when nothing changed the transaction after its creation, or when
	// every change predates capability TransactionUpdatedAt.
	if updatedAt := state.GetUpdatedAt(); updatedAt != nil {
		tx.UpdatedAt = updatedAt
	}

	// The state carries the current metadata (the create-time snapshot plus
	// every applied add/delete) and is authoritative even when empty; the
	// create log only holds the create-time snapshot.
	tx.Metadata = state.GetMetadata()

	return tx, nil
}

// ListTransactions returns a cursor over transactions for a ledger.
// API convention: reverse=false means newest-first (descending), reverse=true means oldest-first.
// Internally listEntities uses reverse=true for descending, so we invert the flag here.
func (ctrl *DefaultController) ListTransactions(ctx context.Context, ledgerName string, pageSize uint32, afterTxID *uint64, filter *commonpb.QueryFilter, reverse bool) (cursor.Cursor[*commonpb.Transaction], error) {
	return ctrl.ListTransactionsFrom(ctx, ctrl.store, ctrl.readStore, ledgerName, pageSize, afterTxID, filter, reverse)
}

// ListTransactionsFrom returns a cursor over transactions using the provided stores (live or checkpoint).
func (ctrl *DefaultController) ListTransactionsFrom(ctx context.Context, store *dal.Store, rs *readstore.Store, ledgerName string, pageSize uint32, afterTxID *uint64, filter *commonpb.QueryFilter, reverse bool) (cursor.Cursor[*commonpb.Transaction], error) {
	ctx, span := tracer.Start(ctx, "ctrl.list_transactions",
		trace.WithAttributes(
			attribute.String("ledger", ledgerName),
			attribute.Int("page_size", int(pageSize)),
			attribute.Bool("reverse", reverse),
		))
	defer span.End()

	profile := query.ProfileFromContext(ctx)

	// Create a Pebble snapshot first so that GetLedgerByName and the listing
	// read from the same consistent point-in-time view.
	handle, releaseHold, err := query.OpenQueryHandle(ctrl.readStore, store, filter, commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS)
	if err != nil {
		return nil, fmt.Errorf("creating read handle: %w", err)
	}

	ledgerInfo, err := query.GetLedgerByName(ctx, handle, ledgerName)
	if err != nil {
		releaseHold()
		_ = handle.Close()

		if errors.Is(err, domain.ErrNotFound) {
			return nil, commonpb.NewNotFoundError("ledger %s not found", ledgerName)
		}

		return nil, err
	}

	// Defense in depth: server callers already clamp, but a missed call
	// site (or a non-public caller) must not be able to ask for
	// math.MaxUint32 here and force the cursor to materialise an
	// unbounded slice.
	pageSize = ClampFetchSize(pageSize)

	schemaFields := query.SchemaFieldsForTarget(ledgerInfo.GetMetadataSchema(), commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS)

	indexStart := time.Now()

	result, err := listEntities(ctx, rs, entityListParams[uint64]{
		target:        commonpb.QueryTarget_QUERY_TARGET_TRANSACTIONS,
		ledgerName:    ledgerInfo.GetName(),
		pageSize:      pageSize,
		after:         valueOrZero(afterTxID),
		hasAfter:      afterTxID != nil,
		filter:        filter,
		reverse:       !reverse, // API: reverse=false → newest-first (desc); listEntities: reverse=true → desc
		schema:        schemaFields,
		info:          ledgerInfo,
		profile:       profile,
		pebbleReader:  handle,
		releaseHold:   releaseHold,
		indexRegistry: query.NewPebbleIndexReader(ctrl.attrs.Index, handle),
		// indexVersionFor deliberately omitted — listEntities binds
		// it to its own iteration snapshot.
		afterToBytes: func(id uint64) []byte {
			b := make([]byte, 8)
			binary.BigEndian.PutUint64(b, id)

			return b
		},
	})

	if profile != nil {
		profile.IndexDuration = time.Since(indexStart)
	}

	if err != nil {
		releaseHold()
		_ = handle.Close()

		return nil, fmt.Errorf("listing transactions from index: %w", err)
	}

	// Enrich each transaction ID from Pebble
	enrichStart := time.Now()

	txns, err := query.EnrichTransactions(ctx, result.entityIDs, ctrl.entityEnricher(), handle, ledgerInfo.GetName())
	if err != nil {
		releaseHold()
		_ = handle.Close()

		return nil, err
	}

	if profile != nil {
		profile.EnrichmentDuration = time.Since(enrichStart)
		profile.EnrichedCount = len(txns)
		profile.ItemsCollected = len(result.entityIDs)
	}

	return cursor.NewClosingCursor(cursor.NewSliceCursor(txns), releasingCloser{handle: handle, release: releaseHold}), nil
}

// ListAccounts returns a cursor over accounts for a ledger.
// Default order (reverse=false) is ascending (A→Z); reverse=true gives reverse-alphabetical (Z→A).
// Uses the Pebble read index for entity discovery and Pebble for enrichment.
func (ctrl *DefaultController) ListAccounts(ctx context.Context, ledgerName string, pageSize uint32, afterAddress string, filter *commonpb.QueryFilter, reverse bool) (cursor.Cursor[*commonpb.Account], error) {
	ctx, span := tracer.Start(ctx, "ctrl.list_accounts",
		trace.WithAttributes(
			attribute.String("ledger", ledgerName),
			attribute.Int("page_size", int(pageSize)),
			attribute.Bool("reverse", reverse),
		))
	defer span.End()

	profile := query.ProfileFromContext(ctx)

	// Create a Pebble snapshot first so that GetLedgerByName and the listing
	// read from the same consistent point-in-time view.
	handle, releaseHold, err := query.OpenQueryHandle(ctrl.readStore, ctrl.store, filter, commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS)
	if err != nil {
		return nil, fmt.Errorf("creating read handle: %w", err)
	}

	ledgerInfo, err := query.GetLedgerByName(ctx, handle, ledgerName)
	if err != nil {
		releaseHold()
		_ = handle.Close()

		if errors.Is(err, domain.ErrNotFound) {
			return nil, commonpb.NewNotFoundError("ledger %s not found", ledgerName)
		}

		return nil, err
	}

	// Defense in depth — see ListTransactionsFrom for rationale.
	pageSize = ClampFetchSize(pageSize)

	schemaFields := query.SchemaFieldsForTarget(ledgerInfo.GetMetadataSchema(), commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS)

	indexStart := time.Now()

	result, err := listEntities(ctx, ctrl.readStore, entityListParams[string]{
		target:        commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS,
		ledgerName:    ledgerInfo.GetName(),
		pageSize:      pageSize,
		after:         afterAddress,
		hasAfter:      afterAddress != "",
		filter:        filter,
		reverse:       reverse,
		schema:        schemaFields,
		info:          ledgerInfo,
		profile:       profile,
		pebbleReader:  handle,
		releaseHold:   releaseHold,
		indexRegistry: query.NewPebbleIndexReader(ctrl.attrs.Index, handle),
		// indexVersionFor deliberately omitted — listEntities binds
		// it to its own iteration snapshot.
		afterToBytes: func(addr string) []byte {
			return []byte(addr)
		},
	})

	if profile != nil {
		profile.IndexDuration = time.Since(indexStart)
	}

	if err != nil {
		releaseHold()
		_ = handle.Close()

		return nil, fmt.Errorf("listing accounts from index: %w", err)
	}

	// Enrich each account from Pebble
	enrichStart := time.Now()

	accounts, err := query.EnrichAccounts(result.entityIDs, ctrl.entityEnricher(), handle, ledgerInfo.GetName())
	if err != nil {
		releaseHold()
		_ = handle.Close()

		return nil, err
	}

	if profile != nil {
		profile.EnrichmentDuration = time.Since(enrichStart)
		profile.EnrichedCount = len(accounts)
		profile.ItemsCollected = len(result.entityIDs)
	}

	return cursor.NewClosingCursor(cursor.NewSliceCursor(accounts), releasingCloser{handle: handle, release: releaseHold}), nil
}

func (ctrl *DefaultController) GetAccount(ctx context.Context, ledgerName string, address string, opts GetAccountOptions) (*commonpb.Account, error) {
	_, span := tracer.Start(ctx, "ctrl.get_account",
		trace.WithAttributes(
			attribute.String("ledger", ledgerName),
			attribute.String("address", address),
		))
	defer span.End()

	// One snapshot so the existence check and the account scan observe the same
	// committed state.
	handle, err := ctrl.store.NewReadHandle()
	if err != nil {
		return nil, fmt.Errorf("creating read handle: %w", err)
	}

	defer func() { _ = handle.Close() }()

	ledgerInfo, err := query.GetLedgerByName(ctx, handle, ledgerName)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return nil, commonpb.NewNotFoundError("ledger %s not found", ledgerName)
		}

		return nil, err
	}

	return scanAccount(handle, ctrl.attrs, ledgerInfo.GetName(), address, opts.CollapseColors, ctrl.logger)
}

// GetLedgerStats returns aggregate statistics for a ledger.
// TransactionCount and LogCount come from the LedgerBoundaries attribute —
// they are ID-generator state used by the FSM itself. Every projected
// counter (PostingCount, RevertCount, NumscriptExecutionCount, ReferenceCount,
// VolumeCount) is derived from the audit chain by the usagebuilder and read from the
// usagestore side-store through a single Pebble snapshot. The projection may
// lag the live FSM while the usagebuilder drains pending batches. See EN-1420
// and EN-1422.
//
// MetadataCount is intentionally not returned: the admission preload no
// longer injects old metadata values, so the FSM-side counter could no
// longer distinguish "new key" from "overwrite". It is disabled until it
// comes back on a sound foundation (open question, no ticket yet).
func (ctrl *DefaultController) GetLedgerStats(ctx context.Context, ledgerName string) (*commonpb.LedgerStats, error) {
	handle, err := ctrl.store.NewReadHandle()
	if err != nil {
		return nil, fmt.Errorf("creating read handle: %w", err)
	}

	defer func() { _ = handle.Close() }()

	if _, err := query.GetLedgerByName(ctx, handle, ledgerName); err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return nil, &domain.ErrLedgerNotFound{Name: ledgerName}
		}

		return nil, err
	}

	boundaries, err := ctrl.attrs.Boundary.Get(handle, domain.LedgerKey{Name: ledgerName}.Bytes())
	if err != nil {
		return nil, fmt.Errorf("reading boundaries for stats: %w", err)
	}

	var stats commonpb.LedgerStats
	if boundaries != nil {
		if nextTxID := boundaries.GetNextTransactionId(); nextTxID > 0 {
			stats.TransactionCount = nextTxID - 1
		}

		if nextLogID := boundaries.GetNextLogId(); nextLogID > 0 {
			stats.LogCount = nextLogID - 1
		}
	}

	// Historical (checkpoint-scoped) reads intentionally return zero
	// usage counters: the usagestore is a projection of the LIVE audit
	// chain and does not participate in query-checkpoint machinery, so
	// serving live counters alongside checkpointed boundary values would
	// produce a non-deterministic response for the same checkpoint id.
	// This is the same trade-off that keeps read-index rebuild scoped to
	// live state — future work can add checkpointed usage projections if
	// clients need them. The contract is documented on the openapi /stats
	// endpoint so a client can read a checkpoint `0` as "not available at
	// this checkpoint" rather than a live value; only TransactionCount /
	// LogCount are checkpoint-consistent here.
	if ctrl.historical {
		return &stats, nil
	}

	// Projected counters from the usagebuilder side-store. All reads go
	// against a single Pebble snapshot so a concurrent usagebuilder commit
	// cannot land a partial view between them. Missing keys read as 0.
	usageSnap := ctrl.usageStore.NewSnapshot()
	defer func() { _ = usageSnap.Close() }()

	if stats.PostingCount, err = usageSnap.GetCounter(ledgerName, usagestore.CounterPosting); err != nil {
		return nil, fmt.Errorf("reading posting counter: %w", err)
	}

	if stats.RevertCount, err = usageSnap.GetCounter(ledgerName, usagestore.CounterRevert); err != nil {
		return nil, fmt.Errorf("reading revert counter: %w", err)
	}

	if stats.NumscriptExecutionCount, err = usageSnap.GetCounter(ledgerName, usagestore.CounterNumscriptExecution); err != nil {
		return nil, fmt.Errorf("reading numscript execution counter: %w", err)
	}

	if stats.ReferenceCount, err = usageSnap.GetCounter(ledgerName, usagestore.CounterReference); err != nil {
		return nil, fmt.Errorf("reading reference counter: %w", err)
	}

	if stats.VolumeCount, err = usageSnap.GetCounter(ledgerName, usagestore.CounterVolume); err != nil {
		return nil, fmt.Errorf("reading volume counter: %w", err)
	}

	return &stats, nil
}

func (ctrl *DefaultController) GetLedgerByName(ctx context.Context, name string) (*commonpb.LedgerInfo, error) {
	_, span := tracer.Start(ctx, "ctrl.get_ledger",
		trace.WithAttributes(attribute.String("ledger", name)))
	defer span.End()

	// The response stitches together the LedgerInfo (account types), optional mirror
	// sync progress, and ledger metadata. Must all be read from the same handle.
	handle, handleErr := ctrl.store.NewReadHandle()
	if handleErr != nil {
		return nil, fmt.Errorf("creating read handle: %w", handleErr)
	}

	defer func() { _ = handle.Close() }()

	ledgerInfo, err := query.GetLedgerByName(ctx, handle, name)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return nil, commonpb.NewNotFoundError("ledger %s not found", name)
		}

		return nil, err
	}

	if ledgerInfo.GetMode() == commonpb.LedgerMode_LEDGER_MODE_MIRROR {
		progress, err := query.ReadMirrorSyncProgress(ctx, handle, ctrl.attrs.Boundary, name)
		if err != nil {
			return nil, fmt.Errorf("reading mirror sync progress: %w", err)
		}

		ledgerInfo.MirrorSyncProgress = progress
	}

	if err := query.EnrichLedgerMetadata(handle, ctrl.attrs, ledgerInfo); err != nil {
		return nil, fmt.Errorf("enriching ledger metadata: %w", err)
	}

	return ledgerInfo, nil
}

// GetMetadataSchemaStatus returns the declared type of every metadata field.
func (ctrl *DefaultController) GetMetadataSchemaStatus(ctx context.Context, ledgerName string) (*servicepb.GetMetadataSchemaStatusResponse, error) {
	ledgerInfo, err := query.GetLedgerByName(ctx, ctrl.store, ledgerName)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return nil, commonpb.NewNotFoundError("ledger %s not found", ledgerName)
		}

		return nil, err
	}

	resp := &servicepb.GetMetadataSchemaStatusResponse{
		AccountFields:     make(map[string]*servicepb.MetadataFieldStatus),
		TransactionFields: make(map[string]*servicepb.MetadataFieldStatus),
		LedgerFields:      make(map[string]*servicepb.MetadataFieldStatus),
	}

	if ledgerInfo.GetMetadataSchema() != nil {
		for key, field := range ledgerInfo.GetMetadataSchema().GetAccountFields() {
			resp.AccountFields[key] = &servicepb.MetadataFieldStatus{DeclaredType: field.GetType()}
		}

		for key, field := range ledgerInfo.GetMetadataSchema().GetTransactionFields() {
			resp.TransactionFields[key] = &servicepb.MetadataFieldStatus{DeclaredType: field.GetType()}
		}

		for key, field := range ledgerInfo.GetMetadataSchema().GetLedgerFields() {
			resp.LedgerFields[key] = &servicepb.MetadataFieldStatus{DeclaredType: field.GetType()}
		}
	}

	return resp, nil
}

// AnalyzeAccounts scans all accounts in a ledger and suggests a Chart of Accounts.
// Uses a direct Pebble key scan to extract account addresses, asset names, and
// metadata key names without reading values or going through the read index.
func (ctrl *DefaultController) AnalyzeAccounts(ctx context.Context, ledgerName string, variableThreshold uint32, onProgress func(processed, total uint64)) (*servicepb.AnalyzeAccountsResponse, error) {
	handle, err := ctrl.store.NewReadHandle()
	if err != nil {
		return nil, fmt.Errorf("creating read handle: %w", err)
	}

	defer func() { _ = handle.Close() }()

	ledgerInfo, err := query.GetLedgerByName(ctx, handle, ledgerName)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return nil, commonpb.NewNotFoundError("ledger %s not found", ledgerName)
		}

		return nil, fmt.Errorf("validating ledger for analysis: %w", err)
	}

	it, err := query.NewCompactAccountIterator(handle, ledgerInfo.GetName())
	if err != nil {
		return nil, err
	}

	defer func() { _ = it.Close() }()

	return analysis.AnalyzeFromIterator(it.Next, variableThreshold, onProgress)
}

// AnalyzeTransactions scans all transactions in a ledger and discovers flow patterns.
// Uses two sequential Pebble log scans with streaming processing to avoid loading
// all transactions into memory (O(unique addresses + unique signatures) instead of O(N)).
func (ctrl *DefaultController) AnalyzeTransactions(ctx context.Context, ledgerName string, variableThreshold uint32, onProgress func(processed, total uint64)) (*servicepb.AnalyzeTransactionsResponse, error) {
	handle, err := ctrl.store.NewReadHandle()
	if err != nil {
		return nil, fmt.Errorf("creating read handle: %w", err)
	}

	defer func() { _ = handle.Close() }()

	if _, err := query.GetLedgerByName(ctx, handle, ledgerName); err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return nil, commonpb.NewNotFoundError("ledger %s not found", ledgerName)
		}

		return nil, fmt.Errorf("validating ledger for analysis: %w", err)
	}

	// makeStreamIter returns an iterator function that streams CompactTransactions
	// from a fresh log scan. Each call creates a new scan cursor.
	var (
		totalReverted uint64
		pass1Done     bool
	)

	makeStreamIter := func() (func() (analysis.CompactTransaction, error), func()) {
		var (
			cursor cursor.Cursor[*commonpb.Log]
			done   bool
		)

		next := func() (analysis.CompactTransaction, error) {
			if err := ctx.Err(); err != nil {
				return analysis.CompactTransaction{}, err
			}
			if done {
				return analysis.CompactTransaction{}, io.EOF
			}
			// Lazy cursor creation on first call
			if cursor == nil {
				var err error

				cursor, err = query.ReadLogsSince(ctx, handle, 0, dal.WithReuse())
				if err != nil {
					return analysis.CompactTransaction{}, fmt.Errorf("creating log cursor for analysis: %w", err)
				}
			}

			ct, err := nextAnalysisTransaction(ctx, cursor, ledgerName, pass1Done, &totalReverted)
			if errors.Is(err, io.EOF) {
				done = true
			}

			return ct, err
		}
		cleanup := func() {
			if cursor != nil {
				_ = cursor.Close()
			}
		}

		return next, cleanup
	}

	pass1, cleanup1 := makeStreamIter()
	defer cleanup1()

	pass2Fn, cleanup2 := makeStreamIter()
	defer cleanup2()

	// After pass1 completes inside AnalyzeTransactionsFromIterators, totalReverted
	// will have been counted. Mark pass1Done to avoid double counting during pass2.
	wrappedPass1 := func() (analysis.CompactTransaction, error) {
		ct, err := pass1()
		if errors.Is(err, io.EOF) {
			pass1Done = true
		}

		return ct, err
	}

	return analysis.AnalyzeTransactionsFromIterators(wrappedPass1, pass2Fn, func() uint64 { return totalReverted }, variableThreshold, onProgress)
}

// nextAnalysisTransaction checks cancellation on every log, including logs
// skipped while searching for the next transaction in the requested ledger.
func nextAnalysisTransaction(ctx context.Context, logs cursor.Cursor[*commonpb.Log], ledgerName string, pass1Done bool, totalReverted *uint64) (analysis.CompactTransaction, error) {
	for {
		if err := ctx.Err(); err != nil {
			return analysis.CompactTransaction{}, err
		}
		log, err := logs.Next()
		if errors.Is(err, io.EOF) {
			return analysis.CompactTransaction{}, io.EOF
		}
		if err != nil {
			return analysis.CompactTransaction{}, fmt.Errorf("reading log for analysis: %w", err)
		}
		if log.GetPayload() == nil {
			continue
		}
		applyLog, ok := log.GetPayload().GetType().(*commonpb.LogPayload_Apply)
		if !ok || applyLog.Apply.GetLedgerName() != ledgerName {
			continue
		}
		ledgerLog := applyLog.Apply.GetLog()
		if ledgerLog == nil || ledgerLog.GetData() == nil {
			continue
		}
		switch p := ledgerLog.GetData().GetPayload().(type) {
		case *commonpb.LedgerLogPayload_CreatedTransaction:
			if p.CreatedTransaction.GetTransaction() == nil {
				continue
			}

			return analysis.ExtractCompactTransaction(p.CreatedTransaction.GetTransaction()), nil
		case *commonpb.LedgerLogPayload_RevertedTransaction:
			if !pass1Done {
				*totalReverted++
			}
			if p.RevertedTransaction.GetRevertTransaction() != nil {
				return analysis.ExtractCompactTransaction(p.RevertedTransaction.GetRevertTransaction()), nil
			}
		default:
			continue
		}
	}
}

// MaxAggregateVolumesDuration bounds cancellable work for a single aggregate read.
const MaxAggregateVolumesDuration = 30 * time.Second

// AggregateVolumes returns per-asset aggregated volumes for filtered accounts.
func (ctrl *DefaultController) AggregateVolumes(ctx context.Context, ledgerName string, filter *commonpb.QueryFilter, opts query.AggregateOptions) (*commonpb.AggregateResult, error) {
	ctx, cancel := context.WithTimeout(ctx, MaxAggregateVolumesDuration)
	defer cancel()
	ctx, span := tracer.Start(ctx, "ctrl.aggregate_volumes",
		trace.WithAttributes(attribute.String("ledger", ledgerName)))
	defer span.End()

	profile := query.ProfileFromContext(ctx)

	handle, releaseHold, err := query.OpenQueryHandle(ctrl.readStore, ctrl.store, filter, commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS)
	if err != nil {
		return nil, fmt.Errorf("creating read handle: %w", err)
	}
	defer releaseHold()
	defer func() { _ = handle.Close() }()

	ledgerInfo, err := query.GetLedgerByName(ctx, handle, ledgerName)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return nil, commonpb.NewNotFoundError("ledger %s not found", ledgerName)
		}

		return nil, err
	}

	// Fast path: unfiltered aggregation scans Pebble volumes in a single pass.
	// No index interaction needed — Pebble snapshot is the source of truth.
	if filter == nil {
		enrichStart := time.Now()

		result, aggErr := query.AggregateAllVolumesWithContext(ctx, handle, ctrl.attrs.Volume, ledgerInfo.GetName(), opts)
		if aggErr != nil {
			return nil, fmt.Errorf("aggregating volumes: %w", aggErr)
		}

		if profile != nil {
			profile.EnrichmentDuration = time.Since(enrichStart)
		}

		return result, nil
	}

	var (
		indexReader     dal.PebbleReader
		indexVersionFor readstore.IndexVersionResolver
		mainSeq         uint64
		horizonKeep     func([]byte) (bool, error)
	)

	if query.AlignmentOwed(filter, commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS) {
		snap, alignedMainSeq, releaseLease, alignErr := query.AlignedIndexSnapshot(ctx, ctrl.readStore, handle, ledgerInfo.GetName(), releaseHold)
		if alignErr != nil {
			return nil, alignErr
		}

		defer releaseLease()
		defer func() { _ = snap.Close() }()

		indexReader = snap
		mainSeq = alignedMainSeq
		indexVersionFor = ctrl.readStore.PinnedVersionResolver(snap, ledgerInfo.GetName(), mainSeq)
		horizonKeep = query.MainHorizonKeep(commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, handle, snap, ledgerInfo.GetName(), mainSeq)
	} else {
		// Main-store-only filters still go through Compile for validation and
		// boolean semantics, but must not wait for or lease the read projection.
		releaseHold()

		snap := ctrl.readStore.NewSnapshot()
		defer func() { _ = snap.Close() }()

		indexReader = snap
		indexVersionFor = ctrl.readStore.SnapshotVersionResolver(snap, ledgerInfo.GetName())
	}

	return ctrl.aggregateFiltered(ctx, handle, ledgerInfo, filter, opts, indexReader, indexVersionFor, mainSeq, horizonKeep, profile)
}

// aggregateFiltered compiles an account filter against an already-chosen
// index view and aggregates the matching accounts' volumes through handle.
// AggregateVolumes and BatchAggregateVolumes share it so a batch item and a
// single call run the same compile and enrichment once their views are fixed.
func (ctrl *DefaultController) aggregateFiltered(
	ctx context.Context,
	handle *dal.ReadHandle,
	ledgerInfo *commonpb.LedgerInfo,
	filter *commonpb.QueryFilter,
	opts query.AggregateOptions,
	indexReader dal.PebbleReader,
	indexVersionFor readstore.IndexVersionResolver,
	mainSeq uint64,
	horizonKeep func([]byte) (bool, error),
	profile *query.QueryProfile,
) (*commonpb.AggregateResult, error) {
	schemaFields := query.SchemaFieldsForTarget(ledgerInfo.GetMetadataSchema(), commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS)

	indexStart := time.Now()

	compiled, err := query.Compile(filter, query.CompileOptions{
		IndexReader:     indexReader,
		KeyBuilder:      dal.NewKeyBuilder(),
		Target:          commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS,
		LedgerName:      ledgerInfo.GetName(),
		Schema:          schemaFields,
		LedgerInfo:      ledgerInfo,
		IndexRegistry:   query.NewPebbleIndexReader(ctrl.attrs.Index, handle),
		IndexVersionFor: indexVersionFor,
		Profile:         profile,
		MainReader:      handle,
		Pin:             mainSeq,
	})
	if err != nil {
		return nil, domain.WrapCompileError(err)
	}

	var iter = compiled
	if horizonKeep != nil {
		iter = readstore.Filter(compiled, horizonKeep)
	}
	defer iter.Close()

	if profile != nil {
		profile.IndexDuration += time.Since(indexStart)
	}

	enrichStart := time.Now()

	result, err := query.AggregateVolumesWithContext(ctx, handle, ctrl.attrs.Volume, ledgerInfo.GetName(), iter, opts)
	if err != nil {
		return nil, fmt.Errorf("aggregating volumes: %w", err)
	}

	if profile != nil {
		profile.EnrichmentDuration += time.Since(enrichStart)
	}

	return result, nil
}

// MaxBatchAggregateItems bounds the number of items one BatchAggregateVolumes
// call evaluates, so one request cannot hold a snapshot for an unbounded
// amount of work.
const MaxBatchAggregateItems = 64

// MaxBatchAggregateDuration caps the batch's cancellable work, including a
// scan of one exceptionally large item. An in-progress storage or compile
// operation must return before cancellation can release the read handle.
const MaxBatchAggregateDuration = 30 * time.Second

// BatchAggregateVolumes evaluates every item against one main-store read
// handle and, when any item consults the read index, one index snapshot
// aligned to that handle (EN-1480). The handle is bucket-wide, so items on
// distinct ledgers observe one log sequence, which is returned as the
// response's log_sequence. The call adds no Raft mutation and no persistent
// artifact: the handle, the snapshot and the read lease are released when it
// returns.
func (ctrl *DefaultController) BatchAggregateVolumes(ctx context.Context, items []*servicepb.AggregateVolumesItem) (*servicepb.BatchAggregateVolumesResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, MaxBatchAggregateDuration)
	defer cancel()
	ctx, span := tracer.Start(ctx, "ctrl.batch_aggregate_volumes",
		trace.WithAttributes(attribute.Int("items", len(items))))
	defer span.End()

	// The transport rejects empty and oversized batches; reaching here with
	// either means a caller bypassed it.
	if len(items) == 0 || len(items) > MaxBatchAggregateItems {
		return nil, fmt.Errorf("invariant: batch of %d items outside [1, %d]", len(items), MaxBatchAggregateItems)
	}

	alignedLedgers := make([]string, 0, len(items))
	for _, item := range items {
		if item.GetLedger() == "" {
			return nil, domain.ErrLedgerNameRequired
		}
		if query.AlignmentOwed(item.GetFilter(), commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS) {
			alignedLedgers = append(alignedLedgers, item.GetLedger())
		}
	}

	profile := query.ProfileFromContext(ctx)

	// One handle for every item: it is the shared cut. Reserve the reclaim
	// floor only when an item will align an index snapshot against it.
	var (
		handle      *dal.ReadHandle
		releaseHold func()
		err         error
	)
	if len(alignedLedgers) > 0 {
		handle, releaseHold, err = query.OpenReservedQueryHandle(ctrl.readStore, ctrl.store)
	} else {
		handle, releaseHold, err = query.OpenQueryHandle(ctrl.readStore, ctrl.store, nil, commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS)
	}
	if err != nil {
		return nil, fmt.Errorf("creating read handle: %w", err)
	}
	defer releaseHold()
	defer func() { _ = handle.Close() }()

	logSequence, err := query.ReadLastSequence(handle)
	if err != nil {
		return nil, fmt.Errorf("reading main-store sequence: %w", err)
	}

	// The audit-chain head in the same snapshot anchors the cut for a read
	// attestation (EN-1873). Apply writes a proposal's audit entry in the
	// same write session as its logs, so the head covers logSequence.
	auditHead, err := query.ReadLastAuditEntry(handle)
	if err != nil {
		return nil, fmt.Errorf("reading audit-chain head: %w", err)
	}

	ledgers := make(map[string]*commonpb.LedgerInfo, len(items))
	for _, item := range items {
		if _, ok := ledgers[item.GetLedger()]; ok {
			continue
		}
		info, err := query.GetLedgerByName(ctx, handle, item.GetLedger())
		if err != nil {
			if errors.Is(err, domain.ErrNotFound) {
				return nil, commonpb.NewNotFoundError("ledger %s not found", item.GetLedger())
			}

			return nil, err
		}
		ledgers[item.GetLedger()] = info
	}

	// One index snapshot aligned to the handle serves every indexed item: the
	// projection certificate is bucket-wide, only the liveness gate is per
	// ledger. A live view read after the snapshot opened is at or ahead of it,
	// so re-checking the other ledgers here keeps requireLedgerLive's proof.
	var (
		indexSnap    *pebble.Snapshot
		mainSeq      uint64
		releaseLease func()
	)
	defer func() {
		if indexSnap != nil {
			_ = indexSnap.Close()
		}
		if releaseLease != nil {
			releaseLease()
		}
	}()
	if len(alignedLedgers) > 0 {
		snap, alignedMainSeq, leaseRelease, alignErr := query.AlignedIndexSnapshot(ctx, ctrl.readStore, handle, alignedLedgers[0], releaseHold)
		if alignErr != nil {
			return nil, alignErr
		}
		indexSnap = snap
		releaseLease = leaseRelease

		if alignedMainSeq != logSequence {
			assert.Unreachable("ctrl: aligned batch sequence differs from its handle", map[string]any{
				"aligned": alignedMainSeq, "handle": logSequence,
			})

			return nil, fmt.Errorf("invariant: aligned snapshot sequence %d differs from handle sequence %d", alignedMainSeq, logSequence)
		}

		for _, name := range alignedLedgers[1:] {
			if err := query.RequireLedgerLive(handle, name); err != nil {
				return nil, err
			}
		}

		mainSeq = alignedMainSeq
	} else {
		releaseHold()
	}

	pinnedResolvers := make(map[string]readstore.IndexVersionResolver, len(alignedLedgers))
	results := make([]*commonpb.AggregateResult, 0, len(items))
	for i, item := range items {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		ledgerInfo := ledgers[item.GetLedger()]
		opts := query.AggregateOptions{
			UseMaxPrecision: item.GetUseMaxPrecision(),
			GroupByPrefixes: item.GetGroupByPrefixes(),
			CollapseColors:  item.GetCollapseColors(),
		}

		var result *commonpb.AggregateResult
		if item.GetFilter() == nil {
			enrichStart := time.Now()
			result, err = query.AggregateAllVolumesWithContext(ctx, handle, ctrl.attrs.Volume, ledgerInfo.GetName(), opts)
			if err == nil && profile != nil {
				profile.EnrichmentDuration += time.Since(enrichStart)
			}
		} else {
			// Open an index snapshot only when a filtered item needs one. If
			// another item already required alignment, reuse its certified view.
			if indexSnap == nil {
				indexSnap = ctrl.readStore.NewSnapshot()
			}
			versionFor := ctrl.readStore.SnapshotVersionResolver(indexSnap, ledgerInfo.GetName())
			var horizonKeep func([]byte) (bool, error)
			itemMainSeq := uint64(0)
			if query.AlignmentOwed(item.GetFilter(), commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS) {
				ledger := ledgerInfo.GetName()
				versionFor = pinnedResolvers[ledger]
				if versionFor == nil {
					versionFor = ctrl.readStore.StablePinnedVersionResolver(indexSnap, ledger, mainSeq)
					pinnedResolvers[ledger] = versionFor
				}
				horizonKeep = query.MainHorizonKeep(commonpb.QueryTarget_QUERY_TARGET_ACCOUNTS, handle, indexSnap, ledgerInfo.GetName(), mainSeq)
				itemMainSeq = mainSeq
			}
			result, err = ctrl.aggregateFiltered(ctx, handle, ledgerInfo, item.GetFilter(), opts,
				indexSnap, versionFor, itemMainSeq, horizonKeep, profile)
		}
		if err != nil {
			return nil, fmt.Errorf("items[%d] (ledger %s): %w", i, item.GetLedger(), err)
		}
		results = append(results, result)
	}

	return &servicepb.BatchAggregateVolumesResponse{
		Results:       results,
		LogSequence:   logSequence,
		AuditSequence: auditHead.GetSequence(),
		AuditHash:     auditHead.GetHash(),
	}, nil
}

// InspectIndex scans a metadata index and returns distinct values, facets, or a summary.
func (ctrl *DefaultController) InspectIndex(ctx context.Context, req *servicepb.InspectIndexRequest) (*servicepb.InspectIndexResponse, error) {
	ctx, span := tracer.Start(ctx, "ctrl.inspect_index",
		trace.WithAttributes(
			attribute.String("ledger", req.GetLedger()),
			attribute.String("metadata_key", req.GetMetadataKey()),
		))
	defer span.End()

	// Reserve event history before opening the main snapshot. Inspect resolves
	// append-only membership events at that snapshot's native sequence, so the
	// same reservation-to-lease handoff as an indexed entity query is required.
	handleForIndex, releaseHold, err := query.OpenReservedQueryHandle(ctrl.readStore, ctrl.store)
	if err != nil {
		return nil, fmt.Errorf("creating read handle for index lookup: %w", err)
	}
	defer releaseHold()
	defer func() { _ = handleForIndex.Close() }()

	ledgerInfo, err := query.GetLedgerByName(ctx, handleForIndex, req.GetLedger())
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return nil, commonpb.NewNotFoundError("ledger %s not found", req.GetLedger())
		}

		return nil, err
	}

	var (
		fields    map[string]*commonpb.MetadataFieldSchema
		namespace string
	)

	switch req.GetTargetType() {
	case commonpb.TargetType_TARGET_TYPE_TRANSACTION:
		fields = ledgerInfo.GetMetadataSchema().GetTransactionFields()
		namespace = readstore.NamespaceTransaction
	default:
		fields = ledgerInfo.GetMetadataSchema().GetAccountFields()
		namespace = readstore.NamespaceAccount
	}

	metaKey := req.GetMetadataKey()

	if _, ok := fields[metaKey]; !ok {
		return nil, &domain.BusinessError{Err: &domain.ErrIndexNotFound{
			Index: fmt.Sprintf("metadata[%q] on %s", metaKey, req.GetTargetType()),
		}}
	}

	indexReader := query.NewPebbleIndexReader(ctrl.attrs.Index, handleForIndex)

	indexID := indexes.MetadataID(req.GetTargetType(), metaKey)
	idx, err := indexes.Find(indexReader, ledgerInfo.GetName(), indexID)
	if err != nil {
		return nil, fmt.Errorf("looking up index for inspect: %w", err)
	}

	if idx == nil {
		return nil, &domain.BusinessError{Err: &domain.ErrIndexNotFound{
			Index: fmt.Sprintf("metadata[%q] on %s", metaKey, req.GetTargetType()),
		}}
	}

	// Wait for a certificate covering this fixed main snapshot, then pin its
	// native sequence while resolving version and membership history from the
	// certified index snapshot. The projection may be ahead of the main view;
	// the sequence returned here is the trimming horizon below.
	snap, mainSeq, releaseLease, err := query.AlignedIndexSnapshot(ctx, ctrl.readStore, handleForIndex, ledgerInfo.GetName(), releaseHold)
	if err != nil {
		return nil, err
	}
	defer releaseLease()
	defer func() { _ = snap.Close() }()

	// Per-replica readiness is pin-aware (EN-1323): the snapshot's
	// CurrentVersion is servable only when its ActivationSequence is at or
	// below mainSeq. Resolve both through the same snapshot the Inspect scan
	// uses, so a concurrent atomic version switch cannot make the gate select a
	// keyspace that was not yet active at the main horizon. For a promotion
	// committed but not yet flushed the resolver serves the version it
	// replaced while the state retains one, and version zero otherwise, so
	// the scan never reads a keyspace a kill could still take away.
	version, primed, err := ctrl.readStore.PinnedVersionResolver(snap, ledgerInfo.GetName(), mainSeq)(indexes.Canonical(indexID))
	if err != nil {
		return nil, fmt.Errorf("reading index version state: %w", err)
	}

	if !primed {
		return nil, &domain.BusinessError{Err: &domain.ErrIndexNotFound{
			Index: fmt.Sprintf("metadata[%q] on %s", metaKey, req.GetTargetType()),
		}}
	}

	if version.Version == 0 {
		return nil, &domain.BusinessError{Err: &domain.ErrIndexBuilding{
			Index: fmt.Sprintf("metadata[%q] on %s", metaKey, req.GetTargetType()),
		}}
	}

	page, err := query.DecodeCursor(req.GetCursor())
	if err != nil {
		return nil, err
	}

	cursorBytes, err := base64Encoding.DecodeString(page.Key)
	if err != nil {
		return nil, &query.ErrInvalidCursor{Err: fmt.Errorf("%w: key is not a base64url value encoding", pagecursor.ErrInvalid)}
	}

	var mode readstore.InspectMode
	switch req.GetMode() {
	case servicepb.InspectIndexMode_INSPECT_INDEX_MODE_FACETS:
		mode = readstore.InspectFacetsMode
	case servicepb.InspectIndexMode_INSPECT_INDEX_MODE_SUMMARY:
		mode = readstore.InspectSummaryMode
	default:
		mode = readstore.InspectDistinctValuesMode
	}

	inspectResult, err := readstore.InspectIndex(readstore.InspectParams{
		Reader:          snap,
		KB:              dal.NewKeyBuilder(),
		LedgerName:      ledgerInfo.GetName(),
		Namespace:       namespace,
		MetadataKey:     metaKey,
		Version:         version.Version,
		HorizonSequence: mainSeq,
		Mode:            mode,
		PageSize:        req.GetPageSize(),
		CursorBytes:     cursorBytes,
		Backward:        page.Back,
	})
	if err != nil {
		return nil, fmt.Errorf("inspecting index: %w", err)
	}

	return toInspectIndexResponse(mode, page, inspectResult), nil
}

// toInspectIndexResponse builds the arm the request asked for. The arm is the
// answer to which question was asked, so it comes from the mode and never from
// which result slice the scan happened to populate: an index holding no live
// values answers on its own arm with an empty list. A back page was scanned
// in descending order and is returned ascending.
func toInspectIndexResponse(mode readstore.InspectMode, page pagecursor.Cursor, r *readstore.InspectResult) *servicepb.InspectIndexResponse {
	first, last := r.FirstValue, r.LastValue
	if page.Back {
		slices.Reverse(r.Values)
		slices.Reverse(r.Facets)
		first, last = last, first
	}

	rows := max(len(r.Values), len(r.Facets))
	nextCursor, previousCursor := page.Links(valueCursorKey(first), valueCursorKey(last), rows, r.HasMore)
	hasMore := nextCursor != ""

	switch mode { //exhaustive:enforce
	case readstore.InspectDistinctValuesMode:
		return &servicepb.InspectIndexResponse{
			Result: &servicepb.InspectIndexResponse_DistinctValues{
				DistinctValues: &servicepb.InspectDistinctValues{
					Values:         r.Values,
					HasMore:        hasMore,
					NextCursor:     nextCursor,
					PreviousCursor: previousCursor,
				},
			},
		}

	case readstore.InspectFacetsMode:
		facets := make([]*servicepb.InspectFacet, len(r.Facets))
		for i, f := range r.Facets {
			facets[i] = &servicepb.InspectFacet{
				Value: f.Value,
				Count: f.Count,
			}
		}

		return &servicepb.InspectIndexResponse{
			Result: &servicepb.InspectIndexResponse_Facets{
				Facets: &servicepb.InspectFacets{
					Facets:         facets,
					HasMore:        hasMore,
					NextCursor:     nextCursor,
					PreviousCursor: previousCursor,
				},
			},
		}

	case readstore.InspectSummaryMode:
		return &servicepb.InspectIndexResponse{
			Result: &servicepb.InspectIndexResponse_Summary{
				Summary: &servicepb.InspectSummary{
					Cardinality:      r.Cardinality,
					Min:              r.Min,
					Max:              r.Max,
					EntitiesWithKey:  r.EntitiesWithKey,
					EntitiesWithNull: r.EntitiesWithNull,
				},
			},
		}
	}

	// Unreachable when the exhaustive linter is enabled. Distinct values is
	// what the request-side mode resolution assigns to an unrecognized mode.
	return &servicepb.InspectIndexResponse{
		Result: &servicepb.InspectIndexResponse_DistinctValues{
			DistinctValues: &servicepb.InspectDistinctValues{
				Values:         r.Values,
				HasMore:        hasMore,
				NextCursor:     nextCursor,
				PreviousCursor: previousCursor,
			},
		},
	}
}

// valueCursorKey renders an encoded index value as an inspection cursor key.
// A nil value yields no key.
func valueCursorKey(value []byte) string {
	if value == nil {
		return ""
	}

	return base64Encoding.EncodeToString(value)
}

// GetIndexStatus returns the aggregated index registry status (per-index
// backfill cursor + per-replica IndexVersionState) exposed on the wire.
//
// The response is pinned to two point-in-time views: `handle` is a direct
// read handle on the primary store used for the registry iteration and the
// live-ledger set; `readSnap` is a Pebble snapshot on the read index used
// for LastIndexedSequence, backfill cursors, and per-replica version
// state. Without the read-index snapshot the backfill map, LastIndexed,
// and IndexVersionState could each read a different revision as the
// indexer commits underneath — the response would look coherent on the
// wire but the numbers would drift within a single call.
func (ctrl *DefaultController) GetIndexStatus(ctx context.Context, req *servicepb.GetIndexStatusRequest) (*servicepb.GetIndexStatusResponse, error) {
	ledgerFilter := req.GetLedger()

	readSnap := ctrl.readStore.NewSnapshot()
	defer func() { _ = readSnap.Close() }()

	lastIndexed, err := ctrl.readStore.LastIndexedSequenceFrom(readSnap)
	if err != nil {
		return nil, fmt.Errorf("reading last indexed sequence: %w", err)
	}

	handle, err := ctrl.store.NewDirectReadHandle()
	if err != nil {
		return nil, fmt.Errorf("creating read handle: %w", err)
	}
	defer func() { _ = handle.Close() }()

	lastLog, err := query.ReadLastSequence(handle)
	if err != nil {
		return nil, fmt.Errorf("reading last log sequence: %w", err)
	}

	var lag uint64
	if lastLog > lastIndexed {
		lag = lastLog - lastIndexed
	}

	fileSize := ctrl.readStore.DiskSpaceUsage()

	backfillEntries, err := ctrl.readStore.ListBackfillProgressFrom(readSnap)
	if err != nil {
		return nil, fmt.Errorf("reading backfill progress: %w", err)
	}

	type cursorKey struct {
		ledger    string
		canonical string
	}

	cursors := make(map[cursorKey]uint64, len(backfillEntries))

	for _, e := range backfillEntries {
		id := indexIDFromBackfillEntry(e)
		if id == nil {
			continue
		}

		cursors[cursorKey{ledger: e.LedgerName, canonical: indexes.Canonical(id)}] = e.Cursor
	}

	ledgerCursor, err := query.ReadLedgers(ctx, handle)
	if err != nil {
		return nil, fmt.Errorf("reading ledgers: %w", err)
	}
	defer func() { _ = ledgerCursor.Close() }()

	ledgerNameToID := make(map[string]uint32)

	for {
		info, lErr := ledgerCursor.Next()
		if lErr != nil {
			if errors.Is(lErr, io.EOF) {
				break
			}

			return nil, fmt.Errorf("iterating ledgers: %w", lErr)
		}

		if info.GetDeletedAt() != nil {
			continue
		}

		ledgerNameToID[info.GetName()] = info.GetId()
	}

	idxIter, err := ctrl.attrs.Index.NewStreamingIter(handle, nil)
	if err != nil {
		return nil, fmt.Errorf("opening index registry iterator: %w", err)
	}
	defer func() { _ = idxIter.Close() }()

	var entries []*servicepb.IndexEntry

	for idxIter.Next() {
		idx := idxIter.Entry().Value
		if idx == nil || idx.GetId() == nil {
			continue
		}

		name := idx.GetLedger()

		if name != "" {
			if _, ok := ledgerNameToID[name]; !ok {
				continue // orphan or tombstoned ledger — skip
			}
		}

		if ledgerFilter != "" && name != ledgerFilter {
			continue
		}

		canonical := indexes.Canonical(idx.GetId())
		entry := &servicepb.IndexEntry{
			Ledger: name,
			Index:  idx,
			Cursor: cursors[cursorKey{ledger: name, canonical: canonical}],
		}

		state, ok, stateErr := readstore.ReadIndexVersionStateFrom(readSnap, name, canonical)
		if stateErr != nil {
			ctrl.logger.WithFields(map[string]any{
				"ledger":    name,
				"canonical": canonical,
				"error":     stateErr,
			}).Errorf("Reading IndexVersionState for GetIndexStatus")
		} else if ok {
			entry.CurrentVersion = state.CurrentVersion
			entry.PendingVersion = state.PendingVersion
		}

		entries = append(entries, entry)
	}

	if err := idxIter.Err(); err != nil {
		return nil, fmt.Errorf("iterating index registry: %w", err)
	}

	return &servicepb.GetIndexStatusResponse{
		LastIndexedSequence: lastIndexed,
		LastLogSequence:     lastLog,
		Lag:                 lag,
		IndexFileSize:       fileSize,
		Indexes:             entries,
	}, nil
}

// GetIndex returns the Index registry entry for the (ledger, id) tuple.
// Ledger existence is checked upfront for ledger-scoped queries so
// callers can distinguish "no such ledger" from "index not registered
// on this ledger". Bucket-scoped queries (empty ledger) skip that check.
func (ctrl *DefaultController) GetIndex(ctx context.Context, req *servicepb.GetIndexRequest) (*commonpb.Index, error) {
	if req.GetId() == nil {
		return nil, domain.NewValidationSentinel("ID_REQUIRED", "id is required")
	}

	handle, err := ctrl.store.NewDirectReadHandle()
	if err != nil {
		return nil, fmt.Errorf("creating read handle: %w", err)
	}
	defer func() { _ = handle.Close() }()

	if ledger := req.GetLedger(); ledger != "" {
		if _, err := query.GetLedgerByName(ctx, handle, ledger); err != nil {
			if errors.Is(err, domain.ErrNotFound) {
				return nil, commonpb.NewNotFoundError("ledger %s not found", ledger)
			}

			return nil, fmt.Errorf("checking ledger %q: %w", ledger, err)
		}
	}

	reader := query.NewPebbleIndexReader(ctrl.attrs.Index, handle)

	idx, err := indexes.Find(reader, req.GetLedger(), req.GetId())
	if err != nil {
		return nil, fmt.Errorf("looking up index: %w", err)
	}

	if idx == nil {
		return nil, commonpb.NewNotFoundError("index %s not found on ledger %q", indexes.Canonical(req.GetId()), req.GetLedger())
	}

	return idx.Mutate(), nil
}

// GetIndexEntryStatus returns the per-replica status view (registry
// entry + backfill cursor + IndexVersionState) for a single index. Both
// the primary handle and the read-store snapshot pin a coherent view so
// the returned IndexEntry does not drift under the reader's feet.
func (ctrl *DefaultController) GetIndexEntryStatus(ctx context.Context, req *servicepb.GetIndexEntryStatusRequest) (*servicepb.IndexEntry, error) {
	if req.GetId() == nil {
		return nil, domain.NewValidationSentinel("ID_REQUIRED", "id is required")
	}

	handle, err := ctrl.store.NewDirectReadHandle()
	if err != nil {
		return nil, fmt.Errorf("creating read handle: %w", err)
	}
	defer func() { _ = handle.Close() }()

	if ledger := req.GetLedger(); ledger != "" {
		if _, err := query.GetLedgerByName(ctx, handle, ledger); err != nil {
			if errors.Is(err, domain.ErrNotFound) {
				return nil, commonpb.NewNotFoundError("ledger %s not found", ledger)
			}

			return nil, fmt.Errorf("checking ledger %q: %w", ledger, err)
		}
	}

	reader := query.NewPebbleIndexReader(ctrl.attrs.Index, handle)

	idx, err := indexes.Find(reader, req.GetLedger(), req.GetId())
	if err != nil {
		return nil, fmt.Errorf("looking up index: %w", err)
	}

	if idx == nil {
		return nil, commonpb.NewNotFoundError("index %s not found on ledger %q", indexes.Canonical(req.GetId()), req.GetLedger())
	}

	canonical := indexes.Canonical(req.GetId())
	entry := &servicepb.IndexEntry{
		Ledger: req.GetLedger(),
		Index:  idx.Mutate(),
	}

	readSnap := ctrl.readStore.NewSnapshot()
	defer func() { _ = readSnap.Close() }()

	backfillEntries, err := ctrl.readStore.ListBackfillProgressFrom(readSnap)
	if err != nil {
		return nil, fmt.Errorf("reading backfill progress: %w", err)
	}

	for _, e := range backfillEntries {
		if e.LedgerName != req.GetLedger() {
			continue
		}

		id := indexIDFromBackfillEntry(e)
		if id == nil {
			continue
		}

		if indexes.Canonical(id) == canonical {
			entry.Cursor = e.Cursor

			break
		}
	}

	state, ok, stateErr := readstore.ReadIndexVersionStateFrom(readSnap, req.GetLedger(), canonical)
	if stateErr != nil {
		ctrl.logger.WithFields(map[string]any{
			"ledger":    req.GetLedger(),
			"canonical": canonical,
			"error":     stateErr,
		}).Errorf("Reading IndexVersionState for GetIndexEntryStatus")
	} else if ok {
		entry.CurrentVersion = state.CurrentVersion
		entry.PendingVersion = state.PendingVersion
	}

	return entry, nil
}

// ListIndexes returns a cursor over the bucket-scoped index registry,
// filtered by req.Scope: SCOPE_ALL streams every entry (dropping orphans
// whose owning ledger no longer exists), SCOPE_BUCKET keeps only entries
// with empty Ledger (audit-style bucket indexes), SCOPE_LEDGER keeps only
// entries owned by req.Ledger. SCOPE_LEDGER on an unknown ledger returns
// a NotFound error (the caller has to distinguish "empty" from "bad name").
func (ctrl *DefaultController) ListIndexes(ctx context.Context, req *servicepb.ListIndexesRequest) (cursor.Cursor[*commonpb.Index], error) {
	if req.GetScope() == servicepb.ListIndexesRequest_SCOPE_LEDGER && req.GetLedger() == "" {
		return nil, domain.ErrLedgerNameRequired
	}

	// One snapshot serves both the registry scan and every owner-ledger
	// liveness check, so the response matches a single committed state.
	handle, err := ctrl.store.NewReadHandle()
	if err != nil {
		return nil, fmt.Errorf("creating read handle: %w", err)
	}

	if req.GetScope() == servicepb.ListIndexesRequest_SCOPE_LEDGER {
		if _, err := query.GetLedgerByName(ctx, handle, req.GetLedger()); err != nil {
			_ = handle.Close()

			if errors.Is(err, domain.ErrNotFound) {
				return nil, commonpb.NewNotFoundError("ledger %s not found", req.GetLedger())
			}

			return nil, fmt.Errorf("checking ledger %q: %w", req.GetLedger(), err)
		}
	}

	var canonicalPrefix []byte
	if req.GetScope() == servicepb.ListIndexesRequest_SCOPE_LEDGER {
		canonicalPrefix = domain.IndexKey{LedgerName: req.GetLedger()}.Bytes()
	}

	idxIter, err := ctrl.attrs.Index.NewStreamingIter(handle, canonicalPrefix)
	if err != nil {
		_ = handle.Close()

		return nil, fmt.Errorf("opening index registry iterator: %w", err)
	}

	return &listIndexesCursor{
		ctx:          ctx,
		req:          req,
		iter:         idxIter,
		handle:       handle,
		activeLedger: make(map[string]bool),
	}, nil
}

// listIndexesCursor adapts the streaming index-registry iterator to the
// cursor.Cursor contract expected by the ListIndexes API. It applies the
// same per-scope filtering the gRPC handler used to do inline.
type listIndexesCursor struct {
	ctx          context.Context
	req          *servicepb.ListIndexesRequest
	iter         *attributes.StreamingIter[*commonpb.Index]
	handle       *dal.ReadHandle
	activeLedger map[string]bool
}

func (c *listIndexesCursor) Next() (*commonpb.Index, error) {
	for c.iter.Next() {
		idx := c.iter.Entry().Value
		if idx == nil || idx.GetId() == nil {
			continue
		}

		switch c.req.GetScope() {
		case servicepb.ListIndexesRequest_SCOPE_BUCKET:
			if idx.GetLedger() != "" {
				continue
			}
		case servicepb.ListIndexesRequest_SCOPE_LEDGER:
			if idx.GetLedger() != c.req.GetLedger() {
				continue
			}
		case servicepb.ListIndexesRequest_SCOPE_ALL:
			name := idx.GetLedger()
			if name != "" {
				alive, cached := c.activeLedger[name]
				if !cached {
					_, err := query.GetLedgerByName(c.ctx, c.handle, name)
					switch {
					case err == nil:
						alive = true
					case errors.Is(err, domain.ErrNotFound):
						alive = false
					default:
						return nil, fmt.Errorf("checking ledger %q: %w", name, err)
					}

					c.activeLedger[name] = alive
				}

				if !alive {
					continue
				}
			}
		}

		return idx, nil
	}

	if err := c.iter.Err(); err != nil {
		return nil, err
	}

	return nil, io.EOF
}

func (c *listIndexesCursor) Close() error {
	_ = c.iter.Close()

	return c.handle.Close()
}

// indexIDFromBackfillEntry rebuilds the IndexID associated with a persisted
// backfill cursor, given the BB-key encoding used by the indexbuilder.
func indexIDFromBackfillEntry(e readstore.BackfillEntry) *commonpb.IndexID {
	switch e.Kind {
	case readstore.BackfillKindTxBuiltin:
		if len(e.Details) < 1 {
			return nil
		}

		return &commonpb.IndexID{Kind: &commonpb.IndexID_TxBuiltin{
			TxBuiltin: commonpb.TransactionBuiltinIndex(e.Details[0]),
		}}
	case readstore.BackfillKindTxMetadata:
		return &commonpb.IndexID{Kind: &commonpb.IndexID_Metadata{Metadata: &commonpb.MetadataIndexID{
			Target: commonpb.TargetType_TARGET_TYPE_TRANSACTION,
			Key:    string(e.Details),
		}}}
	case readstore.BackfillKindAcctBuiltin:
		if len(e.Details) < 1 {
			return nil
		}

		return &commonpb.IndexID{Kind: &commonpb.IndexID_AccountBuiltin{
			AccountBuiltin: commonpb.AccountBuiltinIndex(e.Details[0]),
		}}
	case readstore.BackfillKindAcctMetadata:
		return &commonpb.IndexID{Kind: &commonpb.IndexID_Metadata{Metadata: &commonpb.MetadataIndexID{
			Target: commonpb.TargetType_TARGET_TYPE_ACCOUNT,
			Key:    string(e.Details),
		}}}
	case readstore.BackfillKindLogBuiltin:
		if len(e.Details) < 1 {
			return nil
		}

		return &commonpb.IndexID{Kind: &commonpb.IndexID_LogBuiltin{
			LogBuiltin: commonpb.LogBuiltinIndex(e.Details[0]),
		}}
	}

	return nil
}

// ListLogs returns a cursor over logs for a specific ledger, ordered by
// ledger-local log ID, ascending unless reverse. afterSequence is exclusive
// in either order. The per-ledger log index is unconditionally maintained by
// the indexbuilder, so every read uses the Compile framework — boolean
// filters and date ranges are honored on the single code path.
func (ctrl *DefaultController) ListLogs(ctx context.Context, ledgerName string, afterSequence uint64, pageSize uint32, filter *commonpb.QueryFilter, reverse bool) (cursor.Cursor[*commonpb.Log], error) {
	handle, releaseHold, err := query.OpenQueryHandle(ctrl.readStore, ctrl.store, filter, commonpb.QueryTarget_QUERY_TARGET_LOGS)
	if err != nil {
		return nil, fmt.Errorf("creating read handle: %w", err)
	}

	ledgerInfo, err := query.GetLedgerByName(ctx, handle, ledgerName)
	if err != nil {
		releaseHold()
		_ = handle.Close()

		if errors.Is(err, domain.ErrNotFound) {
			return nil, commonpb.NewNotFoundError("ledger %s not found", ledgerName)
		}

		return nil, err
	}

	pageSize = ClampFetchSize(pageSize)

	snap, mainSeq, releaseLease, err := query.AlignedIndexSnapshot(ctx, ctrl.readStore, handle, ledgerInfo.GetName(), releaseHold)
	if err != nil {
		releaseHold()
		_ = handle.Close()

		return nil, err
	}

	defer releaseLease()
	defer func() { _ = snap.Close() }()

	logIDs, paginateErr := ctrl.paginateLogIDs(handle, snap, mainSeq, ledgerInfo, filter, afterSequence, pageSize, reverse)
	if paginateErr != nil {
		releaseHold()
		_ = handle.Close()

		return nil, fmt.Errorf("paginating log filter: %w", paginateErr)
	}

	c, err := query.ReadLedgerLogsCompiled(ctx, handle, snap, ledgerInfo.GetName(), logIDs)
	if err != nil {
		releaseHold()
		_ = handle.Close()

		return nil, fmt.Errorf("reading ledger logs: %w", err)
	}

	return &historicalCursor[*commonpb.Log]{inner: cursor.NewClosingCursor(c, releasingCloser{handle: handle, release: releaseHold}), project: func(log *commonpb.Log) (*commonpb.Log, error) {
		return projectHistoricalLog(ctrl.redactor, log)
	}}, nil
}

// paginateLogIDs compiles filter over the ledger's logs in the requested
// order, trims to the main snapshot's horizon, and collects one page of
// ledger-local log ids past afterSequence (exclusive; zero is no position).
// The position is a paginator seek, so the read stays bounded by the page
// whatever the filter compiles to, and the client's filter keeps its whole
// MaxFilterDepth budget.
func (ctrl *DefaultController) paginateLogIDs(handle *dal.ReadHandle, snap *pebble.Snapshot, mainSeq uint64, ledgerInfo *commonpb.LedgerInfo, filter *commonpb.QueryFilter, afterSequence uint64, pageSize uint32, reverse bool) ([][]byte, error) {
	var after []byte
	if afterSequence > 0 {
		after = binary.BigEndian.AppendUint64(nil, afterSequence)
	}

	kb := dal.NewKeyBuilder()
	indexReader := query.NewPebbleIndexReader(ctrl.attrs.Index, handle)
	versionFor := ctrl.readStore.PinnedVersionResolver(snap, ledgerInfo.GetName(), mainSeq)
	keep := query.MainHorizonKeep(commonpb.QueryTarget_QUERY_TARGET_LOGS, handle, snap, ledgerInfo.GetName(), mainSeq)

	compileOptions := query.CompileOptions{
		IndexReader:     snap,
		KeyBuilder:      kb,
		Target:          commonpb.QueryTarget_QUERY_TARGET_LOGS,
		LedgerName:      ledgerInfo.GetName(),
		LedgerInfo:      ledgerInfo,
		IndexRegistry:   indexReader,
		IndexVersionFor: versionFor,
		MainReader:      handle,
		Pin:             mainSeq,
	}

	if reverse {
		compiled, err := query.CompileReverse(filter, compileOptions)
		if err != nil {
			return nil, fmt.Errorf("compiling log filter: %w", err)
		}

		iter := readstore.Filter(compiled, keep)
		defer iter.Close()

		logIDs, _, err := readstore.PaginateReverse(iter, pageSize, after)
		if err != nil {
			return nil, fmt.Errorf("paginating log filter: %w", err)
		}

		return logIDs, nil
	}

	compiled, err := query.Compile(filter, compileOptions)
	if err != nil {
		return nil, fmt.Errorf("compiling log filter: %w", err)
	}

	iter := readstore.Filter(compiled, keep)
	defer iter.Close()

	logIDs, _, err := readstore.PaginateForward(iter, pageSize, after)
	if err != nil {
		return nil, fmt.Errorf("paginating log filter: %w", err)
	}

	return logIDs, nil
}

// ListAuditEntries returns a cursor over audit entries against the live store,
// honoring the shared list contract (filter, reverse, cursor, page size). It
// delegates to ListAuditEntriesFrom bound to the controller's own stores.
//
// Audit has no dedicated top-level filters: ledger scope and outcome selection
// are expressed entirely through filter (bare audit fields: ledger, outcome, …).
//
// Ordering: the audit trail is chronological, so the default (reverse=false)
// iterates ascending by sequence (oldest first) — this is the audit trail's
// natural read order and is preserved from the pre-ListOptions behavior.
// reverse=true iterates descending (newest first).
func (ctrl *DefaultController) ListAuditEntries(ctx context.Context, pageSize uint32, afterSequence uint64, filter *commonpb.QueryFilter, reverse bool) (cursor.Cursor[*auditpb.AuditEntry], error) {
	return ctrl.ListAuditEntriesFrom(ctx, ctrl.store, ctrl.readStore, pageSize, afterSequence, filter, reverse)
}

// ListAuditEntriesFrom returns a cursor over audit entries using the provided
// stores (live or query checkpoint). Nil and sequence-only filters scan the
// authoritative audit zone directly. Indexed filters use a certificate-gated
// readstore snapshot (EN-1339), then trim candidates to the main snapshot's
// audit horizon. There is no scan-time predicate fallback for unsupported
// expressions; they are rejected with InvalidArgument.
func (ctrl *DefaultController) ListAuditEntriesFrom(ctx context.Context, store *dal.Store, rs *readstore.Store, pageSize uint32, afterSequence uint64, filter *commonpb.QueryFilter, reverse bool) (cursor.Cursor[*auditpb.AuditEntry], error) {
	ctx, span := tracer.Start(ctx, "ctrl.list_audit_entries",
		trace.WithAttributes(
			attribute.Int("page_size", int(pageSize)),
			attribute.Bool("reverse", reverse),
		))
	defer span.End()

	// Defense in depth: server callers already clamp, but a missed call site
	// must not be able to force an unbounded materialization.
	pageSize = ClampFetchSize(pageSize)

	handle, err := store.NewReadHandle()
	if err != nil {
		return nil, fmt.Errorf("creating read handle: %w", err)
	}
	closeHandle := true

	defer func() {
		if closeHandle {
			_ = handle.Close() // error paths only; the close error adds nothing to the one returned
		}
	}()

	mainAppliedIndex, err := query.ReadLastAppliedIndex(handle)
	if err != nil {
		return nil, fmt.Errorf("reading main-store applied index: %w", err)
	}
	if barrier, ok := query.ReadBarrierHorizon(ctx); ok && mainAppliedIndex < barrier {
		assert.Unreachable("linearizable audit snapshot covers its read barrier", map[string]any{
			"appliedIndex": mainAppliedIndex, "readBarrier": barrier,
		})

		return nil, fmt.Errorf("main-store snapshot applied index %d is behind ReadIndex horizon %d", mainAppliedIndex, barrier)
	}

	// The audit projection folds independently of this handle's main-store
	// view, so its index can hold sequences past the audit head visible here
	// (a live handle opened before the fold, or a frozen pair whose read index
	// was cut after the main store). Every candidate is materialized from this
	// handle, where such a sequence has no entry yet: trim to the head.
	mainAuditSequence, err := query.ReadLastAuditSequence(handle)
	if err != nil {
		return nil, fmt.Errorf("reading main-store audit horizon: %w", err)
	}
	if err := query.ValidateAuditFilter(filter); err != nil {
		return nil, err
	}

	var auditSnap *pebble.Snapshot
	indexReader := query.AuditIndexReader(rs)
	if query.AuditFilterNeedsIndex(filter) {
		for {
			disabled, rebuilding, auditGeneration := rs.AuditProjectionStateWithGeneration()
			if disabled {
				return nil, &domain.BusinessError{Err: domain.ErrAuditDisabled}
			}
			if rebuilding {
				return nil, &domain.BusinessError{Err: &domain.ErrIndexBuilding{Index: "audit (rebuilding)"}}
			}

			auditSnap = rs.NewSnapshot()
			progress, err := rs.ReadAuditRaftProgressFrom(auditSnap)
			if err != nil {
				_ = auditSnap.Close()

				return nil, fmt.Errorf("reading audit projection progress: %w", err)
			}
			if progress >= mainAppliedIndex {
				disabled, rebuilding, currentGeneration := rs.AuditProjectionStateWithGeneration()
				if disabled {
					_ = auditSnap.Close()

					return nil, &domain.BusinessError{Err: domain.ErrAuditDisabled}
				}
				if rebuilding {
					_ = auditSnap.Close()

					return nil, &domain.BusinessError{Err: &domain.ErrIndexBuilding{Index: "audit (rebuilding)"}}
				}
				if currentGeneration != auditGeneration {
					_ = auditSnap.Close()

					continue
				}
				indexReader = readstore.NewAuditIndexSnapshot(auditSnap)

				break
			}
			_ = auditSnap.Close()
			if rs.Frozen() {
				return nil, &domain.BusinessError{Err: &domain.ErrIndexBuilding{Index: "audit checkpoint"}}
			}
			if err := rs.WaitForAuditRaftProgress(ctx, mainAppliedIndex); errors.Is(err, readstore.ErrAuditProjectionUnavailable) {
				return nil, &domain.BusinessError{Err: domain.ErrAuditDisabled}
			} else if errors.Is(err, readstore.ErrAuditProjectionFailed) {
				return nil, &domain.BusinessError{Err: &domain.ErrIndexBuilding{Index: "audit (rebuilding)"}}
			} else if err != nil {
				return nil, fmt.Errorf("waiting for audit projection alignment at Raft index %d: %w", mainAppliedIndex, err)
			}
		}
	}

	seqs, loSeq, hiSeq, narrowed, err := query.CompileAuditFilter(indexReader, filter)
	if err != nil {
		if auditSnap != nil {
			_ = auditSnap.Close()
		}

		return nil, err
	}
	if hiSeq > mainAuditSequence {
		hiSeq = mainAuditSequence
	}

	// Audit default is chronological (ascending); ReadAuditEntriesPage takes
	// reverse=false as ascending, so pass reverse through directly.
	c, err := query.ReadAuditEntriesPage(ctx, handle, seqs, narrowed, loSeq, hiSeq, afterSequence, reverse, pageSize)
	if err != nil {
		if auditSnap != nil {
			_ = auditSnap.Close()
		}

		return nil, fmt.Errorf("listing audit entries: %w", err)
	}

	closeHandle = false
	if auditSnap != nil {
		return &historicalCursor[*auditpb.AuditEntry]{inner: cursor.NewClosingCursor(c, joinedCloser{auditSnap, handle}), project: func(entry *auditpb.AuditEntry) (*auditpb.AuditEntry, error) {
			return projectHistoricalAudit(ctrl.redactor, entry)
		}}, nil
	}

	return &historicalCursor[*auditpb.AuditEntry]{inner: cursor.NewClosingCursor(c, handle), project: func(entry *auditpb.AuditEntry) (*auditpb.AuditEntry, error) {
		return projectHistoricalAudit(ctrl.redactor, entry)
	}}, nil
}

// GetLog returns a single system log by sequence number.
func (ctrl *DefaultController) GetLog(ctx context.Context, sequence uint64) (*commonpb.Log, error) {
	handle, err := ctrl.store.NewReadHandle()
	if err != nil {
		return nil, fmt.Errorf("creating read handle: %w", err)
	}

	defer func() { _ = handle.Close() }()

	log, err := query.ReadLogBySequence(ctx, handle, sequence)
	if err != nil {
		return nil, fmt.Errorf("getting log %d: %w", sequence, err)
	}

	if log == nil {
		return nil, commonpb.NewNotFoundError("log %d not found", sequence)
	}

	return projectHistoricalLog(ctrl.redactor, log)
}

// GetAuditEntry returns a single audit entry by sequence number, with items populated.
func (ctrl *DefaultController) GetAuditEntry(ctx context.Context, sequence uint64) (*auditpb.AuditEntry, error) {
	handle, err := ctrl.store.NewReadHandle()
	if err != nil {
		return nil, fmt.Errorf("creating read handle: %w", err)
	}

	defer func() { _ = handle.Close() }()

	entry, err := query.ReadAuditEntry(ctx, handle, sequence)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return nil, commonpb.NewNotFoundError("audit entry %d not found", sequence)
		}

		return nil, fmt.Errorf("getting audit entry %d: %w", sequence, err)
	}

	items, err := query.ReadAuditItems(ctx, handle, sequence)
	if err != nil {
		return nil, fmt.Errorf("reading audit items for entry %d: %w", sequence, err)
	}

	entry.Items = items

	return projectHistoricalAudit(ctrl.redactor, entry)
}

// ListSigningKeys returns a cursor over all registered signing keys.
func (ctrl *DefaultController) ListSigningKeys(ctx context.Context) (cursor.Cursor[*commonpb.SigningKey], error) {
	handle, err := ctrl.store.NewReadHandle()
	if err != nil {
		return nil, fmt.Errorf("creating read handle: %w", err)
	}

	c, err := query.ReadSigningKeysCursor(ctx, handle)
	if err != nil {
		_ = handle.Close()

		return nil, err
	}

	return cursor.NewClosingCursor(c, handle), nil
}

// GetSigningConfig reads the persisted require-signatures flag; it is false
// until a SetSigningConfig order enables it.
func (ctrl *DefaultController) GetSigningConfig(_ context.Context) (bool, error) {
	handle, err := ctrl.store.NewReadHandle()
	if err != nil {
		return false, fmt.Errorf("creating read handle: %w", err)
	}
	defer func() { _ = handle.Close() }()

	return query.ReadSigningConfig(handle)
}

// ListPreparedQueries returns all prepared queries for a ledger.
func (ctrl *DefaultController) ListPreparedQueries(ctx context.Context, ledger string) ([]*commonpb.PreparedQuery, error) {
	handle, err := ctrl.store.NewReadHandle()
	if err != nil {
		return nil, fmt.Errorf("creating read handle: %w", err)
	}
	defer func() { _ = handle.Close() }()

	ledgerInfo, err := query.GetLedgerByName(ctx, handle, ledger)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return nil, &domain.ErrLedgerNotFound{Name: ledger}
		}

		return nil, err
	}

	return query.ReadPreparedQueries(ctx, ctrl.attrs.PreparedQuery, handle, ledgerInfo.GetName())
}

// entityEnricher returns an EntityEnricher that uses the controller's attributes
// and transaction assembly logic to hydrate raw entity IDs into full objects.
func (ctrl *DefaultController) entityEnricher() *query.EntityEnricher {
	return &query.EntityEnricher{
		EnrichAccount: func(reader dal.PebbleReader, ledgerName string, address string) (*commonpb.Account, error) {
			// List-style enrichment paths do not surface a per-call collapse
			// flag; entries are returned color-segregated and the caller can
			// collapse client-side if needed. Per-account GetAccount honors
			// the flag through the GetAccountOptions path.
			return scanAccount(reader, ctrl.attrs, ledgerName, address, false, ctrl.logger)
		},
		EnrichTransaction: func(ctx context.Context, reader dal.PebbleReader, ledgerName string, txID uint64) (*commonpb.Transaction, error) {
			return ctrl.buildTransaction(ctx, reader, ledgerName, txID)
		},
	}
}

// ExecutePreparedQuery executes a prepared query against the read index store.
func (ctrl *DefaultController) ExecutePreparedQuery(ctx context.Context, req *servicepb.ExecutePreparedQueryRequest) (*servicepb.ExecutePreparedQueryResponse, error) {
	profile := query.ProfileFromContext(ctx)

	return query.Execute(ctx, ctrl.readStore, ctrl.store, ctrl.attrs.Volume, ctrl.attrs.PreparedQuery, ctrl.attrs.Index, req, profile, ctrl.entityEnricher())
}

// GetNumscript returns a numscript by ledger, name and optional version ("" = latest).
func (ctrl *DefaultController) GetNumscript(ctx context.Context, ledger, name string, version string) (*commonpb.NumscriptInfo, error) {
	handle, err := ctrl.store.NewReadHandle()
	if err != nil {
		return nil, fmt.Errorf("creating read handle: %w", err)
	}

	defer func() { _ = handle.Close() }()

	ledgerInfo, err := query.GetLedgerByName(ctx, handle, ledger)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return nil, &domain.ErrLedgerNotFound{Name: ledger}
		}

		return nil, err
	}

	info, err := query.ReadNumscript(ctrl.attrs.NumscriptVersion, ctrl.attrs.NumscriptContent, handle, ledgerInfo.GetName(), name, version)
	if err != nil {
		return nil, fmt.Errorf("reading numscript %q: %w", name, err)
	}

	if info == nil {
		return nil, commonpb.NewNotFoundError("numscript %q not found", name)
	}

	return info, nil
}

// GetTemplateUsage returns the invocation counter and last-used timestamp
// for a Numscript template. Values are populated by the usagebuilder
// subsystem asynchronously from the audit chain: a template that was just
// invoked may not yet be reflected here while the worker drains pending
// batches. Returns a zero-valued TemplateUsage (never nil) when the template
// has never been invoked on an existing ledger.
//
// Ledger existence is validated first so an unknown or soft-deleted ledger
// surfaces the typed LEDGER_NOT_FOUND business error (HTTP 404) rather than a
// zero-valued 200 — the same missing-ledger contract as GetLedgerStats,
// GetNumscript, and ListNumscripts.
func (ctrl *DefaultController) GetTemplateUsage(ctx context.Context, ledger, name string) (*commonpb.TemplateUsage, error) {
	if _, err := query.GetLedgerByName(ctx, ctrl.store, ledger); err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return nil, &domain.ErrLedgerNotFound{Name: ledger}
		}

		return nil, err
	}

	usage, err := ctrl.usageStore.GetTemplateUsage(ledger, name)
	if err != nil {
		return nil, fmt.Errorf("reading template usage %q/%q: %w", ledger, name, err)
	}

	if usage == nil {
		return &commonpb.TemplateUsage{}, nil
	}

	return usage, nil
}

// ListNumscripts returns the greatest version of every numscript for a ledger.
func (ctrl *DefaultController) ListNumscripts(ctx context.Context, ledger string) ([]*commonpb.NumscriptInfo, error) {
	handle, err := ctrl.store.NewReadHandle()
	if err != nil {
		return nil, fmt.Errorf("creating read handle: %w", err)
	}

	defer func() { _ = handle.Close() }()

	ledgerInfo, err := query.GetLedgerByName(ctx, handle, ledger)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return nil, &domain.ErrLedgerNotFound{Name: ledger}
		}

		return nil, err
	}

	return query.ReadAllNumscripts(ctrl.attrs.NumscriptVersion, ctrl.attrs.NumscriptContent, handle, ledgerInfo.GetName())
}

// ListNumscriptVersions returns a numscript's current latest (greatest stored
// semver) and every stored version.
func (ctrl *DefaultController) ListNumscriptVersions(ctx context.Context, ledger, name string) (string, []*commonpb.NumscriptVersionEntry, error) {
	handle, err := ctrl.store.NewReadHandle()
	if err != nil {
		return "", nil, fmt.Errorf("creating read handle: %w", err)
	}

	defer func() { _ = handle.Close() }()

	ledgerInfo, err := query.GetLedgerByName(ctx, handle, ledger)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return "", nil, &domain.ErrLedgerNotFound{Name: ledger}
		}

		return "", nil, err
	}

	return query.ReadAllNumscriptVersions(ctrl.attrs.NumscriptVersion, ctrl.attrs.NumscriptContent, handle, ledgerInfo.GetName(), name)
}

func (ctrl *DefaultController) GetEventsSinks(_ context.Context) ([]*commonpb.SinkConfig, []*commonpb.SinkStatus, error) {
	handle, err := ctrl.store.NewReadHandle()
	if err != nil {
		return nil, nil, fmt.Errorf("creating read handle: %w", err)
	}

	defer func() { _ = handle.Close() }()

	sinks, err := query.ReadAllSinkConfigs(ctrl.attrs.SinkConfig, handle)
	if err != nil {
		return nil, nil, fmt.Errorf("loading sink configs: %w", err)
	}

	// Enrich with per-sink status (error status + last-emitted cursor) from the
	// same snapshot so every transport (gRPC and HTTP) returns identical,
	// point-in-time-consistent status data — the enrichment used to live inline
	// in the gRPC handler, which left the HTTP endpoint exposing configs only.
	statuses, err := query.BuildSinkStatuses(handle, sinks)
	if err != nil {
		return nil, nil, fmt.Errorf("loading sink statuses: %w", err)
	}

	return sinks, statuses, nil
}

// Barrier proposes a no-op through Raft consensus. When it returns, all
// previously proposed entries are guaranteed to have been applied.
// Returns the Raft commit index at which the barrier was applied.
func (ctrl *DefaultController) Barrier(ctx context.Context) (uint64, error) {
	return ctrl.admission.Barrier(ctx)
}

// Apply applies a list of envelopes and returns logs with execution provenance.
// The controller forwards envelopes to the Raft admission layer, which
// verifies signatures (for signed envelopes) and unwraps them into Requests.
// The FSM is responsible for interpreting orders, validating, and applying changes.
// Idempotency is handled in the FSM to ensure consistency.
func (ctrl *DefaultController) Apply(ctx context.Context, req *servicepb.ApplyRequest) (*domain.ApplyResult, error) {
	// Non-authoritative peek for metrics and the empty-batch guard. A signed
	// payload is opaque until admission verifies its signature over the raw
	// bytes, so a peek failure here (e.g. a tampered payload) must defer to
	// admission — which rejects a bad signature with PermissionDenied — rather
	// than reject early. Only guard an empty batch when the peek succeeded.
	peeked, peekErr := servicepb.PeekBatch(req)

	batchSize := 0
	if peekErr == nil {
		batchSize = len(peeked.GetRequests())
	}

	ctx, span := tracer.Start(ctx, "ctrl.apply",
		trace.WithAttributes(attribute.Int("request_count", batchSize)))
	defer span.End()

	start := time.Now()

	if peekErr == nil && batchSize == 0 {
		return nil, errors.New("at least one request is required")
	}

	result, err := ctrl.admission.Admit(ctx, req)

	status := "success"
	if err != nil {
		status = "error"
	}
	ctrl.applyDuration.Record(ctx, time.Since(start).Seconds(),
		metric.WithAttributes(attribute.Int("batch_size", batchSize), attribute.String("status", status)))

	if err != nil {
		return nil, fmt.Errorf("applying raft requests: %w", err)
	}

	return result, nil
}

var _ Controller = (*DefaultController)(nil)

// valueOrZero converts an absent transaction cursor for the generic list parameters.
func valueOrZero(id *uint64) uint64 {
	if id == nil {
		return 0
	}

	return *id
}
