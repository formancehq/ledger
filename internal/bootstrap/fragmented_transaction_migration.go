package bootstrap

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/transactionrecord"
)

const transactionMigrationBatchBytes = 8 << 20

func (m *fragmentedStorageMigration) stepTransaction(ctx context.Context, window int) (bool, error) {
	var key []byte
	var done bool
	if err := commitFragmentedStorageMigrationBatch(m.store, func(batch *dal.WriteSession) error {
		var err error
		key, done, err = m.scanTransactions(ctx, batch, window)
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if done {
			return batch.PublishFragmentedStorage()
		}

		return savePolicyMigrationProgress(batch, transactionFragmentPhase, key)
	}); err != nil {
		return false, fmt.Errorf("publishing transaction migration after key %x: %w", m.ownerKey, err)
	}
	m.ownerKey, m.done = key, done

	return m.done, nil
}

// Retain just one decoded legacy row in addition to the write batch. Stage
// no more than the requested window or the byte budget plus one legacy row.
func (m *fragmentedStorageMigration) scanTransactions(ctx context.Context, batch *dal.WriteSession, window int) (_ []byte, _ bool, retErr error) {
	prefix := []byte{dal.ZoneAttributes, dal.SubAttrTransaction}
	lower := prefix
	if m.ownerKey != nil {
		lower = m.ownerKey
	}
	reader, err := m.store.NewDirectReadHandle()
	if err != nil {
		return nil, false, err
	}
	defer func() { retErr = errors.Join(retErr, reader.Close()) }()
	rows, err := dal.NewBoundedIter(reader, lower, dal.PrefixUpperBound(prefix))
	if err != nil {
		return nil, false, err
	}
	defer func() { retErr = errors.Join(retErr, rows.Close()) }()
	valid := rows.First()
	if m.ownerKey != nil {
		if !valid || !bytes.Equal(rows.Key(), m.ownerKey) {
			return nil, false, errors.Join(errors.New("transaction migration resume row is missing"), rows.Error())
		}
		valid = rows.Next()
	}
	var last []byte
	for range window {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		if !valid {
			return last, true, rows.Error()
		}
		if err := migrateTransactionRow(batch, rows.Key(), rows.ValueAndErr); err != nil {
			return nil, false, err
		}
		last = append(last[:0], rows.Key()...)
		if batch.BufferedBytes() >= transactionMigrationBatchBytes {
			return last, false, nil
		}
		valid = rows.Next()
	}

	return last, !valid, rows.Error()
}

func migrateTransactionRow(batch *dal.WriteSession, key []byte, read func() ([]byte, error)) error {
	if err := transactionrecord.ValidateCanonicalKey(key[2:]); err != nil {
		return fmt.Errorf("validating legacy transaction key %x: %w", key, err)
	}
	raw, err := read()
	if err != nil {
		return err
	}
	record, err := transactionrecord.Decode(raw)
	if err != nil {
		return fmt.Errorf("decoding legacy transaction %x: %w", key, err)
	}
	if record.Split {
		return fmt.Errorf("split transaction %x is ahead of migration progress", key)
	}
	header, err := transactionrecord.Encode(record.State)
	if err != nil {
		return err
	}
	// Preflight proved this namespace was empty before conversion.
	if err := transactionrecord.StageFields(batch, key[2:], nil, record.State.GetMetadata(), false); err != nil {
		return err
	}

	return batch.SetBytes(key, header)
}
