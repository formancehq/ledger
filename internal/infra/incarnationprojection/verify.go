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
	"os"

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
	if persistedConfig.GetStorageSchemaVersion() != dal.AccountIncarnationSchemaVersion {
		return fmt.Errorf("account incarnation verification requires storage schema %d, found %d", dal.AccountIncarnationSchemaVersion, persistedConfig.GetStorageSchemaVersion())
	}
	dir, err := os.MkdirTemp("", "checker-incarnations-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(dir) }()
	config := dal.DefaultConfig()
	config.DisableWAL = true
	expected, err := dal.NewStore(dir, logger, noop.NewMeterProvider().Meter("checker.incarnations"), config)
	if err != nil {
		return err
	}
	defer func() { _ = expected.Close() }()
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
	fold := &folder{reader: source, logs: logs, items: items, current: expected, attrs: attributes.New(), types: make(map[string]map[string]*commonpb.AccountType), compiled: make(map[string][]accounttype.CompiledType), rows: make(map[domain.AccountKey]*commonpb.AccountIncarnation), deletes: make(map[string]struct{}), seen: newAccountSeen()}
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
	attrs    *attributes.Attributes
	types    map[string]map[string]*commonpb.AccountType
	compiled map[string][]accounttype.CompiledType
	rows     map[domain.AccountKey]*commonpb.AccountIncarnation
	closed   map[domain.AccountKey]struct{}
	deletes  map[string]struct{}
	seen     *accountSeen
	newKeys  [][]byte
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
	seenNew := make(map[domain.VolumeKey]struct{})
	seenPurged := make(map[domain.VolumeKey]struct{})
	deletedHere := make(map[string]struct{})
	for _, item := range items {
		sequence := item.GetLogSequence()
		if sequence == 0 || sequence < success.GetMinLogSequence() || sequence > success.GetMaxLogSequence() {
			continue
		}
		log, err := f.logs.get(ctx, sequence)
		if err != nil || log == nil {
			return fmt.Errorf("reading audit-linked log %d: %w", sequence, err)
		}
		if err := f.processLog(log, touched, deletedHere); err != nil {
			return err
		}
		if apply := log.GetPayload().GetApply(); apply != nil {
			ledger := apply.GetLedgerName()
			for _, volume := range apply.GetLog().GetNewKeptVolumes() {
				key := domain.NewVolumeKey(ledger, volume.GetAccount(), volume.GetAsset(), volume.GetColor())
				touched[key.AccountKey] = struct{}{}
				volumeTouched[key.AccountKey] = struct{}{}
				if _, ok := seenNew[key]; !ok {
					seenNew[key] = struct{}{}
					volumeDeltas[key.AccountKey]++
				}
			}
			for _, volume := range apply.GetLog().GetPurgedVolumes() {
				key := domain.NewVolumeKey(ledger, volume.GetAccount(), volume.GetAsset(), volume.GetColor())
				touched[key.AccountKey] = struct{}{}
				volumeTouched[key.AccountKey] = struct{}{}
				if _, ok := seenPurged[key]; !ok {
					seenPurged[key] = struct{}{}
					volumeDeltas[key.AccountKey]--
				}
			}
			for _, volume := range apply.GetLog().GetEphemeralVolumes() {
				key := domain.AccountKey{LedgerName: ledger, Account: volume.GetAccount()}
				touched[key] = struct{}{}
				volumeTouched[key] = struct{}{}
			}
		}
	}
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
			if err := f.touchExistingWithVolumeDelta(key, entry.GetTimestamp(), volumeDeltas[key]); err != nil {
				return err
			}

			continue
		}
		_, volumeWrite := volumeTouched[key]
		if err := f.touchWithVolumeDelta(key, entry.GetTimestamp(), persistence, volumeDeltas[key], volumeWrite); err != nil {
			return err
		}
	}

	return nil
}

func (f *folder) processLog(log *commonpb.Log, touched map[domain.AccountKey]struct{}, deletedHere map[string]struct{}) error {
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
		deletedHere[name] = struct{}{}
		f.deletes[name] = struct{}{}
		for key := range f.rows {
			if key.LedgerName == name {
				delete(f.rows, key)
			}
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
	add := func(account string) { touched[domain.AccountKey{LedgerName: ledger, Account: account}] = struct{}{} }
	if created := data.GetCreatedTransaction(); created != nil {
		for _, posting := range created.GetTransaction().GetPostings() {
			add(posting.GetSource())
			add(posting.GetDestination())
		}
		for account, metadata := range created.GetAccountMetadata() {
			if len(metadata.GetValues()) > 0 {
				add(account)
			}
		}
	}
	if updated := data.GetAccountMetadataUpdated(); updated != nil {
		for account, metadata := range updated.GetAccountMetadata() {
			if len(metadata.GetValues()) > 0 {
				add(account)
			}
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
			add(account.GetAddr())
		}
	}
	if deleted := data.GetDeletedMetadata(); deleted != nil {
		if account := deleted.GetTarget().GetAccount(); account != nil {
			add(account.GetAddr())
		}
	}

	return nil
}

// Reclassified transient accounts retain and update an existing incarnation.
// Accounts that were always transient do not open one.
func (f *folder) touchExistingWithVolumeDelta(key domain.AccountKey, date *commonpb.Timestamp, delta int64) error {
	return f.touchWithVolumeDeltaMode(key, date, commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT, delta, true, false)
}

func (f *folder) touchWithVolumeDelta(key domain.AccountKey, date *commonpb.Timestamp, persistence commonpb.AccountTypePersistence, delta int64, volumeWrite bool) error {
	return f.touchWithVolumeDeltaMode(key, date, persistence, delta, volumeWrite, true)
}

func (f *folder) touchWithVolumeDeltaMode(key domain.AccountKey, date *commonpb.Timestamp, persistence commonpb.AccountTypePersistence, delta int64, volumeWrite, createIfMissing bool) error {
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
			row = &commonpb.AccountIncarnation{Persistence: persistence}
			f.newKeys = append(f.newKeys, canonicalKey)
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
	if persistence == commonpb.AccountTypePersistence_ACCOUNT_TYPE_EPHEMERAL && row.GetVolumeCount() == 0 && volumeWrite {
		delete(f.rows, key)
		if f.closed == nil {
			f.closed = make(map[domain.AccountKey]struct{})
		}
		f.closed[key] = struct{}{}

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
