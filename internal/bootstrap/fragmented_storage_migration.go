package bootstrap

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"time"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/logrecord"
	"github.com/formancehq/ledger/v3/internal/storage/policyrecord"
	"github.com/formancehq/ledger/v3/internal/storage/transactionrecord"
)

const (
	fragmentedStorageMigrationSource                         = 3
	transactionFragmentPhase         policyrecord.Projection = 3
)

func runFragmentedStorageMigration(ctx context.Context, store *dal.Store, logger logging.Logger) error {
	m, err := openFragmentedStorageMigration(ctx, store)
	if err != nil {
		return err
	}
	if m.done {
		return nil
	}

	logger.Infof("Converting primary storage to schema %d; Ledger will not serve until conversion completes", CurrentStorageSchemaVersion)
	lastReport := time.Now()
	for !m.done {
		before := m.projection
		if _, err := m.step(ctx, 4096); err != nil {
			return fmt.Errorf("converting primary storage (progress is resumable): %w", err)
		}
		if m.projection != before || time.Since(lastReport) >= 30*time.Second {
			logger.WithFields(map[string]any{
				"lastScannedLog": m.after, "phase": m.projection,
			}).Infof("Primary storage conversion progress synchronized")
			lastReport = time.Now()
		}
	}
	logger.Infof("Primary storage layout published")

	return nil
}

type fragmentedStorageMigration struct {
	store      *dal.Store
	after      uint64
	projection policyrecord.Projection // zero selects the signing-log phase
	ownerKey   []byte
	done       bool
}

func fragmentedStorageMigrationKey() []byte {
	return []byte{dal.ZoneGlobal, dal.SubGlobFragmentedStorageMigration}
}

// openFragmentedStorageMigration enters the schema-upgrade barrier or resumes a
// previous attempt. It requires exclusive access and a validated node
// identity. The caller must not expose the store until the migration is
// complete.
func openFragmentedStorageMigration(ctx context.Context, store *dal.Store) (*fragmentedStorageMigration, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	config, err := LoadPersistedConfig(store)
	if err != nil {
		return nil, err
	}
	progress, err := dal.GetValue(store, fragmentedStorageMigrationKey())
	if err != nil {
		return nil, fmt.Errorf("reading fragmented storage migration progress: %w", err)
	}
	switch config.GetStorageSchemaVersion() {
	case logrecord.SigningFragmentsStorageSchema:
		if progress == nil {
			layout, err := dal.ReadStorageLayout(store)
			if err != nil {
				return nil, err
			}
			if layout != dal.FragmentedStorageLayout {
				return nil, errors.New("fragmented storage schema is missing its layout publication")
			}

			return &fragmentedStorageMigration{store: store, done: true}, nil
		}
		published, err := dal.GetValue(store, []byte{dal.ZoneGlobal, dal.SubGlobStorageLayout})
		if err != nil {
			return nil, err
		}
		if published != nil {
			return nil, errors.New("storage layout is published with migration progress still present")
		}

		return resumeFragmentedStorageMigration(store, progress)
	case fragmentedStorageMigrationSource:
		if progress != nil {
			return nil, errors.New("fragmented storage migration progress is present under the old storage schema")
		}
		layout, err := dal.ReadStorageLayout(store)
		if err != nil {
			return nil, err
		}
		if layout != dal.LegacyStorageLayout {
			return nil, errors.New("fragmented storage layout is already published under the old storage schema")
		}
	default:
		return nil, fmt.Errorf("cannot migrate fragmented storage from schema %d", config.GetStorageSchemaVersion())
	}

	if err := rejectPremigrationFragments(ctx, store); err != nil {
		return nil, err
	}
	next := config.CloneVT()
	next.StorageSchemaVersion = logrecord.SigningFragmentsStorageSchema
	if err := commitFragmentedStorageMigrationBatch(store, func(batch *dal.WriteSession) error {
		if err := SavePersistedConfig(batch, next); err != nil {
			return err
		}

		return saveSigningLogMigrationProgress(batch, 0)
	}); err != nil {
		return nil, fmt.Errorf("entering fragmented storage migration: %w", err)
	}

	return &fragmentedStorageMigration{store: store}, nil
}

func resumeFragmentedStorageMigration(store *dal.Store, progress []byte) (*fragmentedStorageMigration, error) {
	if len(progress) == 0 {
		return nil, errors.New("empty fragmented storage migration progress")
	}
	m := &fragmentedStorageMigration{store: store, projection: policyrecord.Projection(progress[0])}
	switch m.projection {
	case 0:
		if len(progress) != 9 {
			return nil, errors.New("invalid signing log migration progress")
		}
		m.after = binary.BigEndian.Uint64(progress[1:])
	case policyrecord.Canonical, policyrecord.Global:
		if len(progress) > 1 {
			if _, err := policyrecord.OwnerName(m.projection, progress[1:]); err != nil {
				return nil, fmt.Errorf("invalid ledger policy migration progress: %w", err)
			}
			m.ownerKey = progress[1:]
		}
	case transactionFragmentPhase:
		if len(progress) > 1 {
			key := progress[1:]
			if len(key) < 2 || !bytes.Equal(key[:2], []byte{dal.ZoneAttributes, dal.SubAttrTransaction}) ||
				transactionrecord.ValidateCanonicalKey(key[2:]) != nil {
				return nil, errors.New("invalid transaction migration progress")
			}
			m.ownerKey = key
		}
	default:
		return nil, errors.New("unknown fragmented storage migration phase")
	}

	return m, nil
}

func rejectPremigrationFragments(ctx context.Context, store *dal.Store) (retErr error) {
	reader, err := store.NewDirectReadHandle()
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, reader.Close()) }()

	if err := logrecord.ScanSigningFragmentSequences(ctx, dal.OrderedPebble(reader), func(sequence uint64) error {
		return fmt.Errorf("signing fragments for log %d already exist under the old storage schema", sequence)
	}); err != nil {
		return err
	}

	if err := policyrecord.ScanFieldOwners(ctx, dal.OrderedPebble(reader), func(projection policyrecord.Projection, ledger string) error {
		return fmt.Errorf("ledger policy fragments for projection %d, ledger %q already exist under the old storage schema", projection, ledger)
	}); err != nil {
		return err
	}
	prefix := transactionrecord.FieldZone()
	rows, err := dal.NewBoundedIter(reader, prefix, dal.PrefixUpperBound(prefix))
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, rows.Close()) }()
	if rows.First() {
		return errors.New("transaction metadata fragments already exist under the old storage schema")
	}

	return rows.Error()
}

// step scans a finite window. It atomically writes converted owners and
// their fragments with the new resume position.
// Canceling before a publication leaves the preceding position usable.
// A scan retains no history, but converting an old row must still read and
// decode that entire legacy value. The write batch is sized by that one row.
func (m *fragmentedStorageMigration) step(ctx context.Context, window int) (bool, error) {
	if m.done {
		return true, nil
	}
	if window <= 0 {
		return false, errors.New("fragmented storage migration window must be positive")
	}
	switch m.projection {
	case transactionFragmentPhase:
		return m.stepTransaction(ctx, window)
	case policyrecord.Canonical, policyrecord.Global:
		return m.stepPolicy(ctx)
	}
	scanned, next, exhausted, err := m.readWindow(ctx, window)
	if err != nil {
		return false, err
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := commitFragmentedStorageMigrationBatch(m.store, func(batch *dal.WriteSession) error {
		if next != nil {
			marker, err := logrecord.StageSigningCascade(scanned, next, func(key, value []byte) error {
				if err := ctx.Err(); err != nil {
					return err
				}

				return batch.SetBytes(key, value)
			})
			if err != nil {
				return err
			}
			if err := batch.SetBytes(signingMigrationLogKey(scanned), marker); err != nil {
				return err
			}
		}
		if exhausted {
			return savePolicyMigrationProgress(batch, policyrecord.Canonical, nil)
		}

		return saveSigningLogMigrationProgress(batch, scanned)
	}); err != nil {
		return false, fmt.Errorf("publishing signing log migration at sequence %d: %w", scanned, err)
	}
	m.after = scanned
	if exhausted {
		m.projection = policyrecord.Canonical
	}

	return false, nil
}

func (m *fragmentedStorageMigration) stepPolicy(ctx context.Context) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	key, name, info, err := m.readNextPolicy()
	if err != nil {
		return false, err
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := commitFragmentedStorageMigrationBatch(m.store, func(batch *dal.WriteSession) error {
		if key != nil {
			manifest, err := policyrecord.EncodeManifest(info)
			if err != nil {
				return err
			}
			// Preflight excludes prior fragments. Reaching an owner after
			// the synchronized cursor means this field keyspace is unused.
			if err := policyrecord.StageNewFields(batch, m.projection, name, info); err != nil {
				return err
			}
			if err := batch.SetBytes(key, manifest); err != nil {
				return err
			}
			if err := ctx.Err(); err != nil {
				return err
			}

			return savePolicyMigrationProgress(batch, m.projection, key)
		}
		if m.projection == policyrecord.Canonical {
			return savePolicyMigrationProgress(batch, policyrecord.Global, nil)
		}

		return savePolicyMigrationProgress(batch, transactionFragmentPhase, nil)
	}); err != nil {
		return false, fmt.Errorf("publishing ledger policy migration for projection %d, ledger %q: %w", m.projection, name, err)
	}
	m.ownerKey = key
	if key == nil {
		if m.projection == policyrecord.Canonical {
			m.projection = policyrecord.Global
		} else {
			m.projection = transactionFragmentPhase
		}
	}

	return false, nil
}

func (m *fragmentedStorageMigration) readNextPolicy() (_ []byte, _ string, _ *commonpb.LedgerInfo, retErr error) {
	zone, sub := dal.ZoneAttributes, dal.SubAttrLedger
	if m.projection == policyrecord.Global {
		zone, sub = dal.ZoneGlobal, dal.SubGlobLedgerInfo
	}
	lower := []byte{zone, sub}
	if m.ownerKey != nil {
		lower = m.ownerKey
	}
	reader, err := m.store.NewDirectReadHandle()
	if err != nil {
		return nil, "", nil, err
	}
	defer func() { retErr = errors.Join(retErr, reader.Close()) }()
	rows, err := dal.NewBoundedIter(reader, lower, dal.ZonePrefixUpperBound(zone, sub))
	if err != nil {
		return nil, "", nil, err
	}
	defer func() { retErr = errors.Join(retErr, rows.Close()) }()
	valid := rows.First()
	if m.ownerKey != nil {
		if !valid || !bytes.Equal(rows.Key(), m.ownerKey) {
			return nil, "", nil, errors.Join(errors.New("ledger policy migration resume row is missing"), rows.Error())
		}
		valid = rows.Next()
	}
	if !valid {
		return nil, "", nil, rows.Error()
	}
	key := bytes.Clone(rows.Key())
	name, err := policyrecord.OwnerName(m.projection, key)
	if err != nil {
		return nil, "", nil, err
	}
	raw, err := rows.ValueAndErr()
	if err != nil {
		return nil, "", nil, err
	}
	if _, split, err := policyrecord.Decode(raw); split || err != nil {
		return nil, "", nil, fmt.Errorf("split ledger policy %q in projection %d is ahead of migration progress", name, m.projection)
	}
	info := new(commonpb.LedgerInfo)
	if err := info.UnmarshalVT(raw); err != nil {
		return nil, "", nil, fmt.Errorf("decoding legacy ledger policy %q in projection %d: %w", name, m.projection, err)
	}

	return key, name, info, nil
}

func (m *fragmentedStorageMigration) readWindow(ctx context.Context, window int) (_ uint64, _ *commonpb.Log, _ bool, retErr error) {
	if m.after == math.MaxUint64 {
		return m.after, nil, true, nil
	}
	reader, err := m.store.NewDirectReadHandle()
	if err != nil {
		return 0, nil, false, err
	}
	defer func() { retErr = errors.Join(retErr, reader.Close()) }()
	lower := []byte{dal.ZoneHistory, dal.SubHistoryLog}
	if m.after != 0 {
		lower = signingMigrationLogKey(m.after + 1)
	}
	rows, err := dal.NewBoundedIter(reader, lower, dal.ZonePrefixUpperBound(dal.ZoneHistory, dal.SubHistoryLog))
	if err != nil {
		return 0, nil, false, err
	}
	defer func() { retErr = errors.Join(retErr, rows.Close()) }()

	scanned := m.after
	valid := rows.First()
	for range window {
		if err := ctx.Err(); err != nil {
			return 0, nil, false, err
		}
		if !valid {
			return scanned, nil, true, rows.Error()
		}
		key := rows.Key()
		if len(key) != 10 {
			return 0, nil, false, fmt.Errorf("invalid history log key length %d during signing log migration", len(key))
		}
		sequence := binary.BigEndian.Uint64(key[2:])
		if sequence <= scanned {
			return 0, nil, false, fmt.Errorf("invalid history log sequence %d after %d", sequence, scanned)
		}
		scanned = sequence
		raw, err := rows.ValueAndErr()
		if err != nil {
			return 0, nil, false, err
		}
		// Nothing beyond the durable cursor has been converted. Refuse a
		// pre-existing manifest even if it has no fragment rows. Otherwise
		// switching schemas could bless corrupt bytes from the old layout.
		if _, split, err := logrecord.DecodeSigningCascade(raw); split || err != nil {
			return 0, nil, false, fmt.Errorf("split signing log %d is ahead of migration progress", sequence)
		}
		if len(raw) > logrecord.MaxSigningFieldBlock {
			log := new(commonpb.Log)
			if err := log.UnmarshalVT(raw); err != nil {
				return 0, nil, false, fmt.Errorf("decoding legacy log %d: %w", sequence, err)
			}
			if len(log.GetPayload().GetRevokeSigningKey().GetCascadedKeyIds()) != 0 {
				return scanned, log, false, nil
			}
		}
		valid = rows.Next()
	}

	return scanned, nil, !valid, rows.Error()
}

func signingMigrationLogKey(sequence uint64) []byte {
	return binary.BigEndian.AppendUint64([]byte{dal.ZoneHistory, dal.SubHistoryLog}, sequence)
}

func saveSigningLogMigrationProgress(batch *dal.WriteSession, sequence uint64) error {
	var data [9]byte
	binary.BigEndian.PutUint64(data[1:], sequence)

	return batch.SetBytes(fragmentedStorageMigrationKey(), data[:])
}

func savePolicyMigrationProgress(batch *dal.WriteSession, projection policyrecord.Projection, key []byte) error {
	return batch.SetBytes(fragmentedStorageMigrationKey(), append([]byte{byte(projection)}, key...))
}

func commitFragmentedStorageMigrationBatch(store *dal.Store, stage func(*dal.WriteSession) error) (retErr error) {
	batch := store.OpenWriteSession()
	defer func() { retErr = errors.Join(retErr, batch.Cancel()) }()
	if err := stage(batch); err != nil {
		return err
	}
	if err := batch.Commit(); err != nil {
		return err
	}

	return store.SyncWAL()
}
