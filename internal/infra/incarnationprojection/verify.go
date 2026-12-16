// Package incarnationprojection verifies the durable account incarnation projection
// against authenticated audit history without modifying the source store.
package incarnationprojection

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/big"
	"os"
	"slices"

	"github.com/cockroachdb/pebble/v2"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/accounttype"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

const batchSize = 256

// ProjectionMismatch identifies a durable incarnation row that differs from
// the projection reconstructed from audited history.
type ProjectionMismatch struct {
	Key []byte
}

// PurgeSignalMismatch identifies a stored execution annotation that disagrees
// with the account closures reconstructed from authenticated postings.
type PurgeSignalMismatch struct {
	Sequence         uint64
	Stored, Expected []string
}

func (e *PurgeSignalMismatch) Error() string {
	return fmt.Sprintf("account purge signal differs from audited history at log %d: stored %v, expected %v", e.Sequence, e.Stored, e.Expected)
}

func (e *ProjectionMismatch) Error() string {
	return fmt.Sprintf("account incarnation projection differs from audited history at key %x", e.Key)
}

// Verify reconstructs the account incarnation projection from the
// chain-checked audit history into a disposable bounded store, then compares
// both directions of the durable attribute range. Callers must first verify
// the audit chain itself.
func Verify(ctx context.Context, source dal.PebbleReader, logger logging.Logger) error {
	persistedConfig, err := dal.ReadProto[*commonpb.PersistedConfig](source, []byte{dal.ZoneClusterPersistent, dal.SubGlobPersistedConfig})
	if err != nil {
		return fmt.Errorf("reading storage schema before account incarnation verification: %w", err)
	}
	if persistedConfig == nil {
		// Isolated checker fixtures have no boot configuration.
		return nil
	}
	if persistedConfig.GetStorageSchemaVersion() != dal.CurrentStorageSchemaVersion {
		return fmt.Errorf("account incarnation verification requires storage schema %d, found %d", dal.CurrentStorageSchemaVersion, persistedConfig.GetStorageSchemaVersion())
	}
	dir, err := os.MkdirTemp("", "checker-incarnations-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(dir) }()
	expected, err := dal.NewEphemeralStore(dir, logger, noop.NewMeterProvider().Meter("checker.incarnations"), dal.DefaultConfig())
	if err != nil {
		return err
	}
	defer func() { _ = expected.Close() }()
	volumes, err := newVolumeTracker(dir)
	if err != nil {
		return err
	}
	defer func() { _ = volumes.close() }()
	cursor, err := query.ReadAuditEntries(ctx, source, nil)
	if err != nil {
		return err
	}
	defer func() { _ = cursor.Close() }()
	logs, err := newAuditLogReader(ctx, source)
	if err != nil {
		return err
	}
	defer func() { _ = logs.close() }()
	items, err := newAuditItemsReader(source)
	if err != nil {
		return err
	}
	defer func() { _ = items.close() }()
	fold := &folder{reader: source, logs: logs, items: items, current: expected, expected: expected, attrs: attributes.New(), types: make(map[string]map[string]*commonpb.AccountType), compiled: make(map[string][]accounttype.CompiledType), rows: make(map[domain.AccountKey]*commonpb.AccountIncarnation), deletes: make(map[string]struct{}), seen: newAccountSeen(), volumes: volumes}
	var sequence uint64
	var pending int
	for {
		entry, nextErr := cursor.Next()
		if errors.Is(nextErr, io.EOF) {
			break
		}
		if nextErr != nil {
			return nextErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.GetSequence() != sequence+1 {
			return fmt.Errorf("account history verification has an audit gap at %d", sequence+1)
		}
		sequence++
		if err := fold.process(ctx, entry); err != nil {
			return err
		}
		pending++
		if pending == batchSize {
			if err := fold.commit(expected); err != nil {
				return err
			}
			pending = 0
		}
	}
	if pending > 0 {
		if err := fold.commit(expected); err != nil {
			return err
		}
	}
	prefix := []byte{dal.ZoneAttributes, dal.SubAttrAccountIncarnation}
	options := &pebble.IterOptions{LowerBound: prefix, UpperBound: dal.PrefixUpperBound(prefix)}
	expectedReader, err := expected.NewReadHandle()
	if err != nil {
		return err
	}
	defer func() { _ = expectedReader.Close() }()
	want, err := expectedReader.NewIter(options)
	if err != nil {
		return err
	}
	defer func() { _ = want.Close() }()
	got, err := source.NewIter(options)
	if err != nil {
		return err
	}
	defer func() { _ = got.Close() }()
	var compared uint64
	for hasWant, hasGot := want.First(), got.First(); hasWant || hasGot; hasWant, hasGot = want.Next(), got.Next() {
		if compared%1024 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if !hasWant || !hasGot || !bytes.Equal(want.Key(), got.Key()) || !bytes.Equal(want.Value(), got.Value()) {
			if err := want.Error(); err != nil {
				return err
			}
			if err := got.Error(); err != nil {
				return err
			}
			key := got.Key()
			if !hasGot || (hasWant && bytes.Compare(want.Key(), key) < 0) {
				key = want.Key()
			}

			return &ProjectionMismatch{Key: bytes.Clone(key)}
		}
		compared++
	}
	if err := want.Error(); err != nil {
		return err
	}

	return got.Error()
}

type folder struct {
	operationPresence map[domain.VolumeKey]volumePresence
	operationCells    map[domain.AccountKey]map[domain.VolumeKey]struct{}
	transientCells    map[domain.VolumeKey]bool
	proposalMetadata  map[domain.AccountKey]map[string]struct{}
	proposalStart     uint64
	reader            dal.PebbleReader
	logs              *auditLogReader
	items             *auditItemsReader
	current           dal.PebbleGetter
	expected          *dal.Store
	attrs             *attributes.Attributes
	types             map[string]map[string]*commonpb.AccountType
	compiled          map[string][]accounttype.CompiledType
	rows              map[domain.AccountKey]*commonpb.AccountIncarnation
	closed            map[domain.AccountKey]struct{}
	deletes           map[string]struct{}
	seen              *accountSeen
	newKeys           [][]byte
	volumes           *volumeTracker
}

func (f *folder) applyPostings(ledger string, data *commonpb.LedgerLogPayload, touched, volumeTouched map[domain.AccountKey]struct{}, before map[domain.VolumeKey]volumePresence) error {
	if data == nil {
		return nil
	}
	var postings []*commonpb.Posting
	if created := data.GetCreatedTransaction(); created != nil {
		postings = created.GetTransaction().GetPostings()
	}
	if reverted := data.GetRevertedTransaction(); reverted != nil {
		postings = reverted.GetRevertTransaction().GetPostings()
	}
	for _, posting := range postings {
		if posting.GetAmount() == nil {
			return errors.New("audited posting has no amount")
		}
		amount := posting.GetAmount().ToBigInt()
		for _, endpoint := range []struct {
			account  string
			incoming bool
		}{{posting.GetSource(), false}, {posting.GetDestination(), true}} {
			key := domain.NewVolumeKey(ledger, endpoint.account, posting.GetAsset(), posting.GetColor())
			value, err := f.volumes.get(key)
			if err != nil {
				return err
			}
			if _, ok := before[key]; !ok {
				before[key] = presenceOf(value)
			}
			if value == nil {
				value = &volumeTotals{input: new(big.Int), output: new(big.Int)}
			}
			if endpoint.incoming {
				value.input.Add(value.input, amount)
			} else {
				value.output.Add(value.output, amount)
			}
			if err := f.volumes.set(key, value); err != nil {
				return err
			}
			touched[key.AccountKey] = struct{}{}
			volumeTouched[key.AccountKey] = struct{}{}
		}
	}

	return nil
}

func (f *folder) process(ctx context.Context, entry *auditpb.AuditEntry) error {
	success := entry.GetSuccess()
	if success == nil {
		return nil
	}
	items, err := f.items.read(ctx, entry.GetSequence())
	if err != nil {
		return err
	}
	if len(items) != int(entry.GetOrderCount()) {
		return errors.New("audit item count mismatch")
	}
	f.operationPresence = make(map[domain.VolumeKey]volumePresence)
	f.operationCells = make(map[domain.AccountKey]map[domain.VolumeKey]struct{})
	f.transientCells = make(map[domain.VolumeKey]bool)
	f.proposalMetadata = make(map[domain.AccountKey]map[string]struct{})
	f.proposalStart = success.GetMinLogSequence()
	for _, item := range items {
		sequence := item.GetLogSequence()
		if sequence == 0 || sequence < success.GetMinLogSequence() || sequence > success.GetMaxLogSequence() {
			continue
		}
		log, err := f.logs.get(ctx, sequence)
		if err != nil || log == nil {
			return fmt.Errorf("reading audit-linked log %d: %w", sequence, err)
		}
		if err := f.processOperation(log, entry.GetTimestamp()); err != nil {
			return err
		}
	}

	return f.finalizeTransientVolumes(entry.GetTimestamp())
}

// processOperation folds one authenticated operation before reading the next.
// A later funding or chart update cannot change this operation's lifetime.
func (f *folder) processOperation(log *commonpb.Log, date *commonpb.Timestamp) error {
	touched := make(map[domain.AccountKey]struct{})
	volumeTouched := make(map[domain.AccountKey]struct{})
	metadataWritten := f.proposalMetadata
	before := make(map[domain.VolumeKey]volumePresence)
	deletedHere := make(map[string]struct{})
	if err := f.processLog(log, proposalAccountWrites{
		touched: touched, metadata: metadataWritten, deletedLedgers: deletedHere,
	}); err != nil {
		return err
	}
	apply := log.GetPayload().GetApply()
	if apply == nil {
		return nil
	}
	if err := f.applyPostings(apply.GetLedgerName(), apply.GetLog().GetData(), touched, volumeTouched, before); err != nil {
		return err
	}
	volumeDeltas, liveDeltas, err := f.finalizeVolumes(before)
	if err != nil {
		return err
	}
	var expectedPurge []string
	for key := range touched {
		if _, deleted := deletedHere[key.LedgerName]; deleted {
			continue
		}
		if _, exists := f.types[key.LedgerName]; !exists {
			return fmt.Errorf("account write without live ledger %q", key.LedgerName)
		}
		persistence := commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL
		if matched := accounttype.FindMatchingType(key.Account, f.compiled[key.LedgerName]); matched != nil {
			persistence = matched.GetPersistence()
		}
		if persistence == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT {
			if err := f.touchWithVolumeDeltaMode(key, date, log.GetSequence(), persistence, volumeDeltas[key], liveDeltas[key], false, len(metadataWritten[key]) > 0); err != nil {
				return err
			}
			// An undated owner born only for this proposal's metadata is
			// unnecessary when later operations delete all of those keys.
			if row := f.rows[key]; row != nil && row.GetInsertedAt() == nil && row.GetBirthSequence() >= f.proposalStart && len(metadataWritten[key]) == 0 {
				delete(f.rows, key)
				if f.closed == nil {
					f.closed = make(map[domain.AccountKey]struct{})
				}
				f.closed[key] = struct{}{}
			}

			continue
		}
		_, volumeWrite := volumeTouched[key]
		if err := f.touchWithVolumeDelta(key, date, log.GetSequence(), persistence, volumeDeltas[key], liveDeltas[key], volumeWrite); err != nil {
			return err
		}
		if persistence == commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL {
			if _, closed := f.closed[key]; closed {
				if _, present := f.rows[key]; !present {
					expectedPurge = append(expectedPurge, key.Account)
					delete(metadataWritten, key)
					for cell := range f.operationCells[key] {
						delete(f.operationPresence, cell)
						delete(f.transientCells, cell)
					}
					delete(f.operationCells, key)
				}
			}
		}
	}
	slices.Sort(expectedPurge)
	actual := apply.GetLog().GetPurgedAccounts()
	if !slices.Equal(actual, expectedPurge) {
		return &PurgeSignalMismatch{Sequence: log.GetSequence(), Stored: slices.Clone(actual), Expected: slices.Clone(expectedPurge)}
	}

	return nil
}

// volumePresence captures the first state of a cell in an operation. Keeping
// presence and liveness separate preserves NORMAL zero-balance cells.
type volumePresence struct {
	present bool
	live    bool
}

func presenceOf(value *volumeTotals) volumePresence {
	return volumePresence{present: value != nil, live: value != nil && value.input.Cmp(value.output) != 0}
}

// finalizeVolumes applies this operation's chart and derives count changes
// only from touched cells. No account-wide scan is needed for either postings
// or metadata-only writes, even when an account retains many colors.
func (f *folder) finalizeVolumes(before map[domain.VolumeKey]volumePresence) (map[domain.AccountKey]int64, map[domain.AccountKey]int64, error) {
	volumeDeltas := make(map[domain.AccountKey]int64)
	liveDeltas := make(map[domain.AccountKey]int64)
	for key, initial := range before {
		persistence := commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL
		if matched := accounttype.FindMatchingType(key.Account, f.compiled[key.LedgerName]); matched != nil {
			persistence = matched.GetPersistence()
		}
		value, err := f.volumes.get(key)
		if err != nil {
			return nil, nil, err
		}
		if f.operationPresence == nil {
			f.operationPresence = make(map[domain.VolumeKey]volumePresence)
			f.transientCells = make(map[domain.VolumeKey]bool)
			f.operationCells = make(map[domain.AccountKey]map[domain.VolumeKey]struct{})
		}
		if projected, exists := f.operationPresence[key]; exists {
			initial = projected
		}
		after := presenceOf(value)
		if persistence == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT {
			// Keep logical cumulatives available to later operations, but only
			// an already persisted cell contributes to incarnation counts.
			f.transientCells[key] = initial.present
			if !initial.present {
				after = volumePresence{}
			}
		} else {
			delete(f.transientCells, key)
			if value != nil && value.input.Cmp(value.output) == 0 && persistence == commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL {
				if err := f.volumes.delete(key); err != nil {
					return nil, nil, err
				}
				after = volumePresence{}
			}
		}
		if f.operationCells[key.AccountKey] == nil {
			f.operationCells[key.AccountKey] = make(map[domain.VolumeKey]struct{})
		}
		f.operationCells[key.AccountKey][key] = struct{}{}
		f.operationPresence[key] = after
		if initial.present != after.present {
			if after.present {
				volumeDeltas[key.AccountKey]++
			} else {
				volumeDeltas[key.AccountKey]--
			}
		}
		if initial.live != after.live {
			if after.live {
				liveDeltas[key.AccountKey]++
			} else {
				liveDeltas[key.AccountKey]--
			}
		}
	}

	return volumeDeltas, liveDeltas, nil
}

// finalizeTransientVolumes preserves proposal-wide transient balancing: an
// intermediate zero does not discard a grandfathered cell before a refund.
func (f *folder) finalizeTransientVolumes(date *commonpb.Timestamp) error {
	for key, persisted := range f.transientCells {
		value, err := f.volumes.get(key)
		if err != nil {
			return err
		}
		if value == nil {
			continue
		}
		if persisted && value.input.Cmp(value.output) != 0 {
			continue
		}
		if err := f.volumes.delete(key); err != nil {
			return err
		}
		if persisted {
			if err := f.touchWithVolumeDeltaMode(key.AccountKey,
				date, 0, commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT, -1, 0, false, false); err != nil {
				return err
			}
		}
		f.operationPresence[key] = volumePresence{}
	}

	return nil
}

type proposalAccountWrites struct {
	touched        map[domain.AccountKey]struct{}
	metadata       map[domain.AccountKey]map[string]struct{}
	deletedLedgers map[string]struct{}
}

func (f *folder) processLog(log *commonpb.Log, writes proposalAccountWrites) error {
	payload := log.GetPayload()
	if create := payload.GetCreateLedger(); create != nil {
		accountTypes := maps.Clone(create.GetAccountTypes())
		if accountTypes == nil {
			accountTypes = make(map[string]*commonpb.AccountType)
		}
		f.types[create.GetName()] = accountTypes
		f.compiled[create.GetName()] = accounttype.CompileTypes(accountTypes)

		return nil
	}
	if deleted := payload.GetDeleteLedger(); deleted != nil {
		name := deleted.GetName()
		delete(f.types, name)
		delete(f.compiled, name)
		writes.deletedLedgers[name] = struct{}{}
		f.deletes[name] = struct{}{}
		for key := range f.rows {
			if key.LedgerName == name {
				delete(f.rows, key)
			}
		}
		if err := f.volumes.deleteLedger(name); err != nil {
			return err
		}

		return nil
	}
	apply := payload.GetApply()
	if apply == nil {
		return nil
	}
	ledger := apply.GetLedgerName()
	data := apply.GetLog().GetData()
	if added := data.GetAddedAccountType(); added != nil {
		if f.types[ledger] == nil {
			return fmt.Errorf("account type added to unknown ledger %q", ledger)
		}
		typ := added.GetAccountType()
		f.types[ledger][typ.GetName()] = typ
		f.compiled[ledger] = accounttype.CompileTypes(f.types[ledger])
	}
	if removed := data.GetRemovedAccountType(); removed != nil {
		delete(f.types[ledger], removed.GetName())
		f.compiled[ledger] = accounttype.CompileTypes(f.types[ledger])
	}
	add := func(account string) {
		writes.touched[domain.AccountKey{LedgerName: ledger, Account: account}] = struct{}{}
	}
	addMetadata := func(account string, values map[string]*commonpb.MetadataValue) {
		if len(values) == 0 {
			return
		}
		key := domain.AccountKey{LedgerName: ledger, Account: account}
		writes.touched[key] = struct{}{}
		if writes.metadata[key] == nil {
			writes.metadata[key] = make(map[string]struct{}, len(values))
		}
		for field := range values {
			writes.metadata[key][field] = struct{}{}
		}
	}

	if created := data.GetCreatedTransaction(); created != nil {
		for _, posting := range created.GetTransaction().GetPostings() {
			add(posting.GetSource())
			add(posting.GetDestination())
		}
		for account, metadata := range created.GetAccountMetadata() {
			addMetadata(account, metadata.GetValues())
		}
	}
	if updated := data.GetAccountMetadataUpdated(); updated != nil {
		for account, metadata := range updated.GetAccountMetadata() {
			addMetadata(account, metadata.GetValues())
		}
	}
	if reverted := data.GetRevertedTransaction(); reverted != nil {
		for _, posting := range reverted.GetRevertTransaction().GetPostings() {
			add(posting.GetSource())
			add(posting.GetDestination())
		}
	}
	if saved := data.GetSavedMetadata(); saved != nil && len(saved.GetMetadata()) > 0 {
		if account := saved.GetTarget().GetAccount(); account != nil {
			addMetadata(account.GetAddr(), saved.GetMetadata())
		}
	}
	if deleted := data.GetDeletedMetadata(); deleted != nil {
		if account := deleted.GetTarget().GetAccount(); account != nil {
			add(account.GetAddr())
			key := domain.AccountKey{LedgerName: ledger, Account: account.GetAddr()}
			delete(writes.metadata[key], deleted.GetKey())
		}
	}

	return nil
}

func (f *folder) touchWithVolumeDelta(key domain.AccountKey, date *commonpb.Timestamp, birthSequence uint64, persistence commonpb.AccountTypePersistence, delta, liveDelta int64, volumeWrite bool) error {
	return f.touchWithVolumeDeltaMode(key, date, birthSequence, persistence, delta, liveDelta, volumeWrite, true)
}

func (f *folder) touchWithVolumeDeltaMode(key domain.AccountKey, date *commonpb.Timestamp, birthSequence uint64, persistence commonpb.AccountTypePersistence, delta, liveDelta int64, volumeWrite, createIfMissing bool) error {
	if date == nil {
		return errors.New("accepted audit entry has no timestamp")
	}
	row := f.rows[key]
	if row == nil {
		canonicalKey := key.Bytes()
		// The verifier's own rows soon occupy large SSTs. Probing every
		// never-before-seen account would repeatedly read their filter blocks;
		// the checker-local filter avoids those guaranteed misses.
		_, closed := f.closed[key]
		if _, deleted := f.deletes[key.LedgerName]; !deleted && !closed && f.seen.mayContain(canonicalKey) {
			var err error
			row, err = f.attrs.AccountIncarnation.Get(f.current, canonicalKey)
			if err != nil {
				return err
			}
		}
		if row == nil {
			if !createIfMissing {
				return nil
			}
			if birthSequence == 0 {
				return errors.New("historical account mutation has no log sequence")
			}
			row = &commonpb.AccountIncarnation{Persistence: persistence, BirthSequence: birthSequence}
			f.newKeys = append(f.newKeys, canonicalKey)
			delete(f.closed, key)
		}
		f.rows[key] = row
	}
	row.Persistence = persistence
	if delta < 0 && uint64(-delta) > row.GetVolumeCount() {
		return errors.New("historical account incarnation volume count underflow")
	}
	if delta < 0 {
		row.VolumeCount -= uint64(-delta)
	} else {
		row.VolumeCount += uint64(delta)
	}
	if liveDelta < 0 && uint64(-liveDelta) > row.GetLiveVolumeCount() {
		return errors.New("historical account incarnation live volume count underflow")
	}
	if liveDelta < 0 {
		row.LiveVolumeCount -= uint64(-liveDelta)
	} else {
		row.LiveVolumeCount += uint64(liveDelta)
	}
	if persistence == commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL && row.GetLiveVolumeCount() == 0 {
		if err := f.volumes.deleteAccount(key); err != nil {
			return err
		}
		delete(f.rows, key)
		if f.closed == nil {
			f.closed = make(map[domain.AccountKey]struct{})
		}
		f.closed[key] = struct{}{}

		return nil
	}
	if persistence == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT && row.GetInsertedAt() == nil {
		return nil
	}
	if row.GetInsertedAt() == nil || date.GetData() < row.GetInsertedAt().GetData() {
		row.InsertedAt = date.CloneVT()
	}
	if row.GetUpdatedAt() == nil || date.GetData() > row.GetUpdatedAt().GetData() {
		row.UpdatedAt = date.CloneVT()
	}

	return nil
}

func (f *folder) commit(store *dal.Store) error {
	batch := store.OpenWriteSession()
	defer func() { _ = batch.Cancel() }()
	for ledger := range f.deletes {
		prefix := make([]byte, 2+dal.LedgerNameFixedSize)
		prefix[0], prefix[1] = dal.ZoneAttributes, dal.SubAttrAccountIncarnation
		copy(prefix[2:], ledger)
		if err := batch.DeleteRange(prefix, dal.PrefixUpperBound(prefix), nil); err != nil {
			return err
		}
	}
	for key := range f.closed {
		if err := f.attrs.AccountIncarnation.Delete(batch, key.Bytes()); err != nil {
			return err
		}
	}
	for key, row := range f.rows {
		if _, err := f.attrs.AccountIncarnation.Set(batch, key.Bytes(), row); err != nil {
			return err
		}
	}
	if err := batch.Commit(); err != nil {
		return err
	}
	for _, key := range f.newKeys {
		f.seen.add(key)
	}
	clear(f.rows)
	clear(f.closed)
	clear(f.deletes)
	f.newKeys = f.newKeys[:0]

	return nil
}
