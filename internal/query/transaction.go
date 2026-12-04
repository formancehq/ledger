package query

import (
	"context"
	"errors"
	"fmt"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/transactionrecord"
)

// ReadTransactionState reads the current state of a transaction from the attributes zone.
func ReadTransactionState(ctx context.Context, reader dal.PebbleReader, ledgerName string, txID uint64) (*commonpb.TransactionState, error) {
	_, span := queryTracer.Start(ctx, "query.read_tx_state",
		trace.WithAttributes(
			attribute.String("ledger", ledgerName),
			attribute.Int64("transaction_id", int64(txID)), // #nosec G115 -- The signed conversion is for the trace attribute only; the transaction ID remains unsigned.
		))
	defer span.End()

	txKey := domain.TransactionKey{LedgerName: ledgerName, ID: txID}

	state, err := ReadCanonicalTransaction(ctx, reader, txKey.Bytes())
	if err != nil {
		return nil, fmt.Errorf("computing transaction state for tx %d: %w", txID, err)
	}

	return state, nil
}

// ReadCanonicalTransaction reconstructs logical metadata for query and
// preload consumers that need more than the transaction header.
func ReadCanonicalTransaction(ctx context.Context, reader dal.PebbleReader, canonical []byte) (*commonpb.TransactionState, error) {
	layout, err := dal.ReadStorageLayout(reader)
	if err != nil {
		return nil, err
	}
	record, err := transactionrecord.ReadHeader(reader, canonical)
	if err != nil {
		return nil, err
	}

	if record.State != nil && record.Split != (layout == dal.FragmentedStorageLayout) {
		return nil, errors.New("transaction does not use the published storage layout")
	}

	return record.Materialize(ctx, reader, canonical)
}

// ReadCanonicalTransactionFromStore shares one snapshot across the owner and
// its fields at the admission/preload boundary.
func ReadCanonicalTransactionFromStore(ctx context.Context, store *dal.Store, canonical []byte) (_ *commonpb.TransactionState, retErr error) {
	handle, err := store.NewReadHandle()
	if err != nil {
		return nil, err
	}
	defer func() { retErr = errors.Join(retErr, handle.Close()) }()

	return ReadCanonicalTransaction(ctx, handle, canonical)
}
