package auditreplay

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"iter"

	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

const accountTypeScratchZone = 0xf1

type accountTypeIndex struct{ scratch dal.OrderedReader }

func accountTypePrefix(ledger string) []byte {
	key := binary.AppendUvarint([]byte{accountTypeScratchZone}, uint64(len(ledger)))

	return append(key, ledger...)
}

func (a accountTypeIndex) LedgerAccountTypeExists(ledger, name string) (bool, error) {
	raw, err := dal.GetValue(a.scratch, append(accountTypePrefix(ledger), name...))

	return raw != nil, err
}

// ReadAccountType returns one committed rule from a completed audit replay.
func ReadAccountType(reader dal.PebbleGetter, ledger, name string) (*commonpb.AccountType, error) {
	return dal.ReadProto[*commonpb.AccountType](reader, append(accountTypePrefix(ledger), name...))
}

func (a accountTypeIndex) VisitLedgerAccountTypes(ledger string, visit func(string, commonpb.AccountTypeReader) bool) error {
	return visitAccountTypeRows(a.scratch, ledger, func(name string, definition *commonpb.AccountType) (bool, error) {
		return visit(name, definition.AsReader()), nil
	})
}

func (a accountTypeIndex) StageAccountTypes(batch *dal.WriteSession, updates iter.Seq[state.AuditAccountTypeUpdate]) error {
	for update := range updates {
		key := append(accountTypePrefix(update.Ledger), update.Name...)
		if update.Definition == nil {
			if err := batch.DeleteKey(key); err != nil {
				return err
			}
		} else if err := batch.SetProto(key, update.Definition); err != nil {
			return err
		}
	}

	return nil
}

// VisitAccountTypes scans committed account types for a replayed ledger.
// The caller may use the final replay reader after the log cursor is closed.
func VisitAccountTypes(ctx context.Context, reader dal.OrderedReader, ledger string, visit func(string, *commonpb.AccountType)) error {
	return visitAccountTypeRows(reader, ledger, func(name string, definition *commonpb.AccountType) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		visit(name, definition)

		return true, nil
	})
}

func visitAccountTypeRows(reader dal.OrderedReader, ledger string, visit func(string, *commonpb.AccountType) (bool, error)) (retErr error) {
	prefix := accountTypePrefix(ledger)
	rows, err := reader.OpenScan(prefix, dal.PrefixUpperBound(prefix))
	if err != nil {
		return err
	}
	defer func() { retErr = errors.Join(retErr, rows.Close()) }()
	for valid := rows.First(); valid; valid = rows.Next() {
		name := string(rows.Key()[len(prefix):])
		raw, err := rows.ValueAndErr()
		if err != nil {
			return err
		}
		definition := new(commonpb.AccountType)
		if err := definition.UnmarshalVT(raw); err != nil {
			return fmt.Errorf("decoding replay account type %q: %w", name, err)
		}
		keepGoing, err := visit(name, definition)
		if err != nil || !keepGoing {
			return err
		}
	}

	return rows.Error()
}
