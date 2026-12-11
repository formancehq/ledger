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

func (f *folder) applyPostings(ledger string, data *commonpb.LedgerLogPayload, touched, volumeTouched map[domain.AccountKey]struct{}, before map[domain.VolumeKey]bool) error {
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
				before[key] = value != nil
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
	touched := make(map[domain.AccountKey]struct{})
	volumeDeltas := make(map[domain.AccountKey]int64)
	volumeTouched := make(map[domain.AccountKey]struct{})
	metadataWritten := make(map[domain.AccountKey]map[string]struct{})
	chartChanges := make(AccountTypeChanges)
	before := make(map[domain.VolumeKey]bool)
	deletedHere := make(map[string]struct{})
	lastByLedger := make(map[string]uint64)
	storedPurge := make(map[uint64][]string)
	for _, item := range items {
		sequence := item.GetLogSequence()
		if sequence == 0 || sequence < success.GetMinLogSequence() || sequence > success.GetMaxLogSequence() {
			continue
		}
		log, err := f.logs.get(ctx, sequence)
		if err != nil || log == nil {
			return fmt.Errorf("reading audit-linked log %d: %w", sequence, err)
		}
		if err := f.processLog(log, proposalAccountWrites{
			touched: touched, metadata: metadataWritten, deletedLedgers: deletedHere, chartChanges: chartChanges,
		}); err != nil {
			return err
		}
		if apply := log.GetPayload().GetApply(); apply != nil {
			lastByLedger[apply.GetLedgerName()] = sequence
			storedPurge[sequence] = apply.GetLog().GetPurgedAccounts()
			if err := f.applyPostings(apply.GetLedgerName(), apply.GetLog().GetData(), touched, volumeTouched, before); err != nil {
				return err
			}
		}
	}
	for ledger := range chartChanges {
		if _, deleted := deletedHere[ledger]; deleted || !chartChanges.NeedsReclassification(ledger) {
			continue
		}
		if err := f.touchReclassifiedAccounts(ledger, chartChanges, touched); err != nil {
			return err
		}
	}
	for key := range before {
		persistence := commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL
		if matched := accounttype.FindMatchingType(key.Account, f.compiled[key.LedgerName]); matched != nil {
			persistence = matched.GetPersistence()
		}
		value, err := f.volumes.get(key)
		if err != nil {
			return err
		}
		if value != nil && ((value.input.Cmp(value.output) == 0 && persistence != commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL) || (persistence == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT && !before[key])) {
			if err := f.volumes.delete(key); err != nil {
				return err
			}
		}
		afterValue, err := f.volumes.get(key)
		if err != nil {
			return err
		}
		after := afterValue != nil
		if before[key] != after {
			if after {
				volumeDeltas[key.AccountKey]++
			} else {
				volumeDeltas[key.AccountKey]--
			}
		}
	}
	expectedPurge := make(map[string][]string)
	for key := range touched {
		if _, deleted := deletedHere[key.LedgerName]; deleted {
			continue
		}
		_, exists := f.types[key.LedgerName]
		if !exists {
			return fmt.Errorf("account write without live ledger %q", key.LedgerName)
		}
		persistence := commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL
		if matched := accounttype.FindMatchingType(key.Account, f.compiled[key.LedgerName]); matched != nil {
			persistence = matched.GetPersistence()
		}
		if persistence == commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT {
			hasMetadata := len(metadataWritten[key]) > 0
			if err := f.touchWithVolumeDeltaMode(key, entry.GetTimestamp(), success.GetMinLogSequence(), persistence, volumeDeltas[key], false, hasMetadata); err != nil {
				return err
			}

			continue
		}
		_, volumeWrite := volumeTouched[key]
		if err := f.touchWithVolumeDelta(key, entry.GetTimestamp(), success.GetMinLogSequence(), persistence, volumeDeltas[key], volumeWrite); err != nil {
			return err
		}
		if persistence == commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL {
			if _, closed := f.closed[key]; closed {
				if _, present := f.rows[key]; !present {
					expectedPurge[key.LedgerName] = append(expectedPurge[key.LedgerName], key.Account)
				}
			}
		}
	}
	for ledger, accounts := range expectedPurge {
		slices.Sort(accounts)
		expectedPurge[ledger] = accounts
	}
	for sequence, actual := range storedPurge {
		var expected []string
		for ledger, last := range lastByLedger {
			if last == sequence {
				expected = expectedPurge[ledger]

				break
			}
		}
		if !slices.Equal(actual, expected) {
			return &PurgeSignalMismatch{Sequence: sequence, Stored: slices.Clone(actual), Expected: slices.Clone(expected)}
		}
	}

	return nil
}

type proposalAccountWrites struct {
	touched        map[domain.AccountKey]struct{}
	metadata       map[domain.AccountKey]map[string]struct{}
	deletedLedgers map[string]struct{}
	chartChanges   AccountTypeChanges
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
	writes.chartChanges.Observe(ledger, f.compiled[ledger], data)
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

// AccountTypeChanges derives the reclassification scope of one proposal from
// replayed chart logs. It is shared by the checker's volume and incarnation
// folds, which each reconstruct their own chart and state.
type AccountTypeChanges map[string]*ledgerAccountTypeChanges

type ledgerAccountTypeChanges struct {
	before  []accounttype.CompiledType
	added   map[string]struct{}
	removed map[string]struct{}
}

// Observe remembers the predecessor chart at the first chart change.
func (c AccountTypeChanges) Observe(ledger string, chart []accounttype.CompiledType, log *commonpb.LedgerLogPayload) {
	added := log.GetAddedAccountType().GetAccountType()
	removed := log.GetRemovedAccountType()
	if added == nil && removed == nil {
		return
	}
	change := c[ledger]
	if change == nil {
		change = &ledgerAccountTypeChanges{
			before:  chart,
			added:   make(map[string]struct{}),
			removed: make(map[string]struct{}),
		}
		c[ledger] = change
	}
	if added != nil && added.GetPersistence() == commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL {
		change.added[added.GetName()] = struct{}{}
	}
	if removed != nil {
		change.removed[removed.GetName()] = struct{}{}
	}
}

// NeedsReclassification reports whether a final-chart check is necessary.
func (c AccountTypeChanges) NeedsReclassification(ledger string) bool {
	change := c[ledger]
	if change == nil {
		return false
	}
	if len(change.added) > 0 {
		return true
	}
	if len(change.removed) == 0 {
		return false
	}

	var hasFallback, removedPredecessor bool
	for _, typ := range change.before {
		if typ.Original.GetPersistence() == commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL {
			hasFallback = true

			continue
		}
		if _, removed := change.removed[typ.Original.GetName()]; removed {
			removedPredecessor = true
		}
	}

	return hasFallback && removedPredecessor
}

// Reclassifies recognizes an added EPHEMERAL winner or an existing EPHEMERAL
// fallback exposed by removal of the preceding, non-ephemeral winner.
func (c AccountTypeChanges) Reclassifies(ledger, address string, chart []accounttype.CompiledType) bool {
	change := c[ledger]
	winner := accounttype.FindMatchingType(address, chart)
	if winner == nil || winner.GetPersistence() != commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL {
		return false
	}
	if _, added := change.added[winner.GetName()]; added {
		return true
	}

	preceding := accounttype.FindMatchingType(address, change.before)
	if preceding == nil || preceding.GetPersistence() == commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL {
		return false
	}
	if _, removed := change.removed[preceding.GetName()]; !removed {
		return false
	}

	return slices.ContainsFunc(change.before, func(old accounttype.CompiledType) bool {
		if old.Original.GetName() != winner.GetName() ||
			old.Original.GetPersistence() != commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL {
			return false
		}
		_, matches := accounttype.MatchAddress(address, old.Segments)

		return matches
	})
}

// Account type changes can reclassify an otherwise untouched lifetime.
// Scan the verifier's audit-derived rows, including unflushed rows from
// earlier proposals, without reading the incarnation projection under test.
func (f *folder) touchReclassifiedAccounts(ledger string, changes AccountTypeChanges, touched map[domain.AccountKey]struct{}) error {
	qualifies := func(key domain.AccountKey, row *commonpb.AccountIncarnation) bool {
		return row.GetPersistence() != commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL &&
			changes.Reclassifies(ledger, key.Account, f.compiled[ledger])
	}
	prefix := append([]byte{dal.ZoneAttributes, dal.SubAttrAccountIncarnation}, (domain.AccountKey{LedgerName: ledger}).Bytes()...)
	handle, err := f.expected.NewReadHandle()
	if err != nil {
		return err
	}
	defer func() { _ = handle.Close() }()
	iter, err := handle.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: dal.PrefixUpperBound(prefix)})
	if err != nil {
		return err
	}
	defer func() { _ = iter.Close() }()
	for iter.First(); iter.Valid(); iter.Next() {
		key := domain.AccountKey{LedgerName: ledger, Account: string(iter.Key()[len(prefix):])}
		if _, deleted := f.closed[key]; deleted {
			continue
		}
		row := f.rows[key]
		if row == nil {
			row = &commonpb.AccountIncarnation{}
			if err := row.UnmarshalVT(iter.Value()); err != nil {
				return fmt.Errorf("decoding projected account incarnation: %w", err)
			}
		}
		if qualifies(key, row) {
			touched[key] = struct{}{}
		}
	}
	if err := iter.Error(); err != nil {
		return err
	}
	for key, row := range f.rows {
		if key.LedgerName == ledger && qualifies(key, row) {
			touched[key] = struct{}{}
		}
	}

	return nil
}

func (f *folder) touchWithVolumeDelta(key domain.AccountKey, date *commonpb.Timestamp, birthSequence uint64, persistence commonpb.AccountTypePersistence, delta int64, volumeWrite bool) error {
	return f.touchWithVolumeDeltaMode(key, date, birthSequence, persistence, delta, volumeWrite, true)
}

func (f *folder) touchWithVolumeDeltaMode(key domain.AccountKey, date *commonpb.Timestamp, birthSequence uint64, persistence commonpb.AccountTypePersistence, delta int64, volumeWrite, createIfMissing bool) error {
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
	live, err := f.volumes.liveCount(key)
	if err != nil {
		return err
	}
	row.LiveVolumeCount = live
	if persistence == commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL && live == 0 {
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
