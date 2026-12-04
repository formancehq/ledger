package auditreplay

import (
	"encoding/binary"
	"errors"
	"iter"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

const transactionMetadataScratchZone = 0xf3

type transactionMetadataIndex struct{ scratch dal.PebbleGetter }

func transactionMetadataLedgerPrefix(ledger string) []byte {
	prefix := binary.AppendUvarint([]byte{transactionMetadataScratchZone}, uint64(len(ledger)))

	return append(prefix, ledger...)
}

func transactionMetadataFieldKey(tx domain.TransactionKey, createdByLog uint64, field string) []byte {
	prefix := binary.BigEndian.AppendUint64(transactionMetadataLedgerPrefix(tx.LedgerName), tx.ID)
	prefix = binary.BigEndian.AppendUint64(prefix, createdByLog)

	return append(prefix, field...)
}

func (s transactionMetadataIndex) HasTransactionMetadata(tx domain.TransactionKey, createdByLog uint64, field string) (bool, error) {
	marker, err := dal.GetValue(s.scratch, transactionMetadataFieldKey(tx, createdByLog, field))
	if err != nil || marker == nil {
		return false, err
	}
	if len(marker) != 1 || marker[0] != 1 {
		return false, errors.New("invalid audit replay transaction metadata marker")
	}

	return true, nil
}

func (s transactionMetadataIndex) StageTransactionFields(batch *dal.WriteSession, purges iter.Seq[string], changes iter.Seq2[state.AuditReplayTransactionField, bool]) error {
	for ledger := range purges {
		prefix := transactionMetadataLedgerPrefix(ledger)
		if err := batch.DeleteRangeNoSync(prefix, dal.PrefixUpperBound(prefix)); err != nil {
			return err
		}
	}
	for update, present := range changes {
		key := transactionMetadataFieldKey(update.Transaction, update.CreatedByLog, update.Name)
		if present {
			if err := batch.SetBytes(key, []byte{1}); err != nil {
				return err
			}
		} else if err := batch.DeleteKey(key); err != nil {
			return err
		}
	}

	return nil
}
