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
	reader   dal.PebbleReader
	logs     *auditLogReader
	items    *auditItemsReader
	current  dal.PebbleGetter
	expected *dal.Store
	attrs    *attributes.Attributes
	types    map[string]map[string]*commonpb.AccountType
	compiled map[string][]accounttype.CompiledType
	rows     map[domain.AccountKey]*commonpb.AccountIncarnation
	closed   map[domain.AccountKey]struct{}
	deletes  map[string]struct{}
	seen     *accountSeen
	newKeys  [][]byte
	volumes  *volumeTracker
}

func (f *folder) applyPostings(ledger string, data *commonpb.LedgerLogPayload, touched map[domain.AccountKey]struct{}, volumeTouched map[domain.VolumeKey]struct{}, before map[domain.VolumeKey]volumePresence) error {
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
			volumeTouched[key] = struct{}{}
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
	firstUsages := make(map[domain.AccountKey]*commonpb.Timestamp)
	metadataWritten := make(map[domain.AccountKey]map[string]struct{})
	before := make(map[domain.VolumeKey]volumePresence)
	deletedHere := make(map[string]struct{})
	type counts struct{ rows, live int64 }
	applied := make(map[domain.VolumeKey]volumePresence)
	active := make(map[domain.AccountKey]map[domain.VolumeKey]struct{})
	for _, item := range items {
		sequence := item.GetLogSequence()
		if sequence == 0 || sequence < success.GetMinLogSequence() || sequence > success.GetMaxLogSequence() {
			continue
		}
		log, err := f.logs.get(ctx, sequence)
		if err != nil || log == nil {
			return fmt.Errorf("reading audit-linked log %d: %w", sequence, err)
		}
		touched := make(map[domain.AccountKey]struct{})
		if err := f.processLog(log, entry.GetTimestamp(), proposalAccountWrites{
			touched: touched, firstUsages: firstUsages, metadata: metadataWritten, deletedLedgers: deletedHere,
		}); err != nil {
			return err
		}
		apply := log.GetPayload().GetApply()
		if apply == nil {
			continue
		}

		ledger := apply.GetLedgerName()
		data := apply.GetLog().GetData()
		volumeTouched := make(map[domain.VolumeKey]struct{})
		if err := f.applyPostings(ledger, data, touched, volumeTouched, before); err != nil {
			return err
		}
		if data.GetAddedAccountType() != nil || data.GetRemovedAccountType() != nil {
			for key, volumes := range active {
				if key.LedgerName == ledger {
					touched[key] = struct{}{}
					maps.Copy(volumeTouched, volumes)
				}
			}
		}

		deltas := make(map[domain.AccountKey]counts)
		for volume := range volumeTouched {
			base := before[volume]
			prior, ok := applied[volume]
			if !ok {
				prior = base
			}
			after, err := f.effectiveVolumePresence(volume, base, false)
			if err != nil {
				return err
			}
			delta := deltas[volume.AccountKey]
			switch {
			case after.present && !prior.present:
				delta.rows++
			case prior.present && !after.present:
				delta.rows--
			}
			switch {
			case after.live && !prior.live:
				delta.live++
			case prior.live && !after.live:
				delta.live--
			}
			deltas[volume.AccountKey] = delta
			applied[volume] = after
			if active[volume.AccountKey] == nil {
				active[volume.AccountKey] = make(map[domain.VolumeKey]struct{})
			}
			active[volume.AccountKey][volume] = struct{}{}
		}

		var expected []string
		for key := range touched {
			if _, exists := f.types[key.LedgerName]; !exists {
				return fmt.Errorf("account write without live ledger %q", key.LedgerName)
			}
			persistence := f.accountPersistence(key)
			firstUsage := firstUsages[key]
			if firstUsage == nil {
				firstUsage = entry.GetTimestamp()
			}
			delta := deltas[key]
			create := persistence != commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT || len(metadataWritten[key]) > 0
			err := f.touchWithVolumeDeltaMode(key, entry.GetTimestamp(), firstUsage, sequence, persistence,
				delta.rows, delta.live, create)
			if err != nil {
				return err
			}
			if active[key] == nil {
				active[key] = make(map[domain.VolumeKey]struct{})
			}
			if persistence == commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL && f.rows[key] == nil {
				expected = append(expected, key.Account)
				for volume := range active[key] {
					delete(applied, volume)
					delete(before, volume)
				}
				delete(active, key)
				delete(firstUsages, key)
				delete(metadataWritten, key)
			}
		}
		slices.Sort(expected)
		if actual := apply.GetLog().GetPurgedAccounts(); !slices.Equal(actual, expected) {
			return &PurgeSignalMismatch{Sequence: sequence, Stored: slices.Clone(actual), Expected: expected}
		}
	}
	for key := range before {
		if _, deleted := deletedHere[key.LedgerName]; deleted {
			delete(before, key)
		}
	}

	for key := range active {
		row := f.rows[key]
		if row != nil && row.GetBirthSequence() >= success.GetMinLogSequence() &&
			row.GetPersistence() == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT &&
			row.GetInsertedAt() == nil && len(metadataWritten[key]) == 0 {
			delete(f.rows, key)
		}
	}

	_, _, err = f.volumeDeltas(before)

	return err
}

func (f *folder) accountPersistence(key domain.AccountKey) commonpb.AccountTypePersistence {
	if matched := accounttype.FindMatchingType(key.Account, f.compiled[key.LedgerName]); matched != nil {
		return matched.GetPersistence()
	}

	return commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL
}

// volumePresence captures the first state of a cell in a proposal. Keeping
// presence and liveness separate preserves NORMAL zero-balance cells.
type volumePresence struct {
	present bool
	live    bool
}

func presenceOf(value *volumeTotals) volumePresence {
	return volumePresence{present: value != nil, live: value != nil && value.input.Cmp(value.output) != 0}
}

// volumeDeltas computes counts for the touched accounts against the current
// chart. A zero cell keeps its cumulative values until proposal commit unless
// its entire account closes at an order boundary.
func (f *folder) volumeDeltas(before map[domain.VolumeKey]volumePresence) (map[domain.AccountKey]int64, map[domain.AccountKey]int64, error) {
	volumeDeltas := make(map[domain.AccountKey]int64)
	liveDeltas := make(map[domain.AccountKey]int64)
	for key, initial := range before {
		after, err := f.effectiveVolumePresence(key, initial, true)
		if err != nil {
			return nil, nil, err
		}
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

func (f *folder) effectiveVolumePresence(key domain.VolumeKey, initial volumePresence, purge bool) (volumePresence, error) {
	persistence := f.accountPersistence(key.AccountKey)
	value, err := f.volumes.get(key)
	if err != nil {
		return volumePresence{}, err
	}
	after := presenceOf(value)
	if after.present && (!after.live && persistence != commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL ||
		persistence == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT && !initial.present) {
		if purge {
			if err := f.volumes.delete(key); err != nil {
				return volumePresence{}, err
			}
		}

		return volumePresence{}, nil
	}

	return after, nil
}

type proposalAccountWrites struct {
	touched        map[domain.AccountKey]struct{}
	firstUsages    map[domain.AccountKey]*commonpb.Timestamp
	metadata       map[domain.AccountKey]map[string]struct{}
	deletedLedgers map[string]struct{}
}

func (f *folder) processLog(log *commonpb.Log, date *commonpb.Timestamp, writes proposalAccountWrites) error {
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
	var missingTimestamp bool
	domain.VisitAccountWrites(data, date, func(account string, at *commonpb.Timestamp) {
		if at == nil {
			missingTimestamp = true

			return
		}
		key := domain.AccountKey{LedgerName: ledger, Account: account}
		if current := writes.firstUsages[key]; current == nil || at.GetData() < current.GetData() {
			writes.firstUsages[key] = at
		}
	})
	if missingTimestamp {
		return fmt.Errorf("account write in ledger %q has no effective date", ledger)
	}

	return nil
}

func (f *folder) touchWithVolumeDelta(key domain.AccountKey, date, firstUsage *commonpb.Timestamp, birthSequence uint64, persistence commonpb.AccountTypePersistence, delta, liveDelta int64) error {
	return f.touchWithVolumeDeltaMode(key, date, firstUsage, birthSequence, persistence, delta, liveDelta, true)
}

func (f *folder) touchWithVolumeDeltaMode(key domain.AccountKey, date, firstUsage *commonpb.Timestamp, birthSequence uint64, persistence commonpb.AccountTypePersistence, delta, liveDelta int64, createIfMissing bool) error {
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
	if row.GetFirstUsage() == nil || firstUsage.GetData() < row.GetFirstUsage().GetData() {
		row.FirstUsage = firstUsage.CloneVT()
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
