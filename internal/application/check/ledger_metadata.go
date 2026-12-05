package check

import (
	"bytes"
	"context"
	"fmt"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

const replayPrefixLedgerMetadata = 'm'

// ledgerMetadataVerifier folds successful chain-bound orders into a scratch
// projection. Neither the primary projection nor the mutable logs seed it.
type ledgerMetadataVerifier struct {
	replay        *replayStore
	liveTruncated bool
}

func (v *ledgerMetadataVerifier) applyOrder(order *raftcmdpb.Order) error {
	ls := order.GetLedgerScoped()
	ledger := ls.GetLedger()
	var metadata map[string]*commonpb.MetadataValue
	keyFor := func(key string) []byte {
		return replayKey(replayPrefixLedgerMetadata, (domain.LedgerMetadataKey{LedgerName: ledger, Key: key}).Bytes())
	}

	switch p := ls.GetPayload().(type) {
	case *raftcmdpb.LedgerScopedOrder_CreateLedger:
		metadata = p.CreateLedger.GetMetadata()
	case *raftcmdpb.LedgerScopedOrder_SaveLedgerMetadata:
		metadata = p.SaveLedgerMetadata.GetMetadata()
	case *raftcmdpb.LedgerScopedOrder_DeleteLedgerMetadata:
		if err := v.replay.db.Delete(keyFor(p.DeleteLedgerMetadata.GetKey())); err != nil {
			return fmt.Errorf("deleting audit-derived ledger metadata: %w", err)
		}
	case *raftcmdpb.LedgerScopedOrder_DeleteLedger:
		return v.replay.deleteLedgerRows(replayPrefixLedgerMetadata, ledger)
	}

	for key, value := range metadata {
		raw, err := value.MarshalVT()
		if err != nil {
			return fmt.Errorf("encoding audit-derived ledger metadata: %w", err)
		}
		if err := v.replay.db.Set(keyFor(key), raw); err != nil {
			return fmt.Errorf("writing audit-derived ledger metadata: %w", err)
		}
	}

	return nil
}

func decodeLedgerMetadata(_ []byte, raw []byte) (*commonpb.MetadataValue, bool, error) {
	var value commonpb.MetadataValue
	if err := value.UnmarshalVT(raw); err != nil {
		return nil, false, fmt.Errorf("decoding audit-derived ledger metadata: %w", err)
	}

	return &value, true, nil
}

func (v *ledgerMetadataVerifier) compare(ctx context.Context, reader dal.PebbleReader, attrs *attributes.Attributes, callback func(*servicepb.CheckStoreEvent)) error {
	// A broken chain has already been reported; its prefix cannot substantiate
	// a comparison against the final projection.
	if v.liveTruncated {
		return nil
	}

	return mergeProjection(ctx, reader, attrs.LedgerMetadata, v.replay, replayPrefixLedgerMetadata, "ledger metadata", decodeLedgerMetadata,
		func(raw []byte, stored, expected *commonpb.MetadataValue) error {
			var key domain.LedgerMetadataKey
			if err := key.Unmarshal(raw); err != nil {
				return fmt.Errorf("decoding ledger metadata key: %w", err)
			}
			var message string
			switch {
			case !bytes.Equal(raw, key.Bytes()):
				message = fmt.Sprintf("ledger metadata has noncanonical physical key %x", raw)
			case stored == nil:
				message = fmt.Sprintf("audited ledger metadata %q on ledger %q is missing", key.Key, key.LedgerName)
			case !expected.EqualVT(stored):
				message = fmt.Sprintf("ledger metadata %q on ledger %q differs from successful audited orders", key.Key, key.LedgerName)
			default:
				return nil
			}

			callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_METADATA_MISMATCH,
				message, 0, key.LedgerName, "", key.Key))

			return nil
		})
}
