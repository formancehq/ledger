package check

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

type ledgerKVVerifier struct {
	values        map[string][]byte
	liveTruncated bool
}

func newLedgerKVVerifier() *ledgerKVVerifier {
	return &ledgerKVVerifier{values: make(map[string][]byte)}
}

func (v *ledgerKVVerifier) applyOrder(order *raftcmdpb.Order) {
	ls := order.GetLedgerScoped()
	if ls == nil {
		return
	}
	switch p := ls.GetPayload().(type) {
	case *raftcmdpb.LedgerScopedOrder_PutKv:
		v.values[string(dal.LedgerKVKey(ls.GetLedger(), p.PutKv.GetKey()))] = append([]byte(nil), p.PutKv.GetValue()...)
	case *raftcmdpb.LedgerScopedOrder_DeleteKv:
		delete(v.values, string(dal.LedgerKVKey(ls.GetLedger(), p.DeleteKv.GetKey())))
	case *raftcmdpb.LedgerScopedOrder_DeleteLedger:
		prefix := string(dal.NewKeyBuilder().PutDefaultBucketZonePrefix(dal.BucketZonePerLedger, dal.SubPLKV).PutLedgerNameFixed(ls.GetLedger()).Build())
		for key := range v.values {
			if len(key) >= len(prefix) && key[:len(prefix)] == prefix {
				delete(v.values, key)
			}
		}
	}
}

func (v *ledgerKVVerifier) compare(reader dal.PebbleReader, callback func(*servicepb.CheckStoreEvent)) error {
	if v.liveTruncated {
		return nil
	}
	prefix := dal.DefaultBucketKey(dal.BucketZonePerLedger, dal.SubPLKV)
	ledgerEnd := len(prefix) + dal.LedgerNameFixedSize
	iter, err := dal.NewBoundedIter(reader, prefix, dal.PrefixUpperBound(prefix))
	if err != nil {
		return err
	}
	defer func() { _ = iter.Close() }()
	remaining := maps.Clone(v.values)
	for iter.First(); iter.Valid(); iter.Next() {
		key := append([]byte(nil), iter.Key()...)
		if len(key) < ledgerEnd+1 {
			return errors.New("malformed ledger KV key")
		}
		value, ok := remaining[string(key)]
		ledger := string(bytes.TrimRight(key[len(prefix):ledgerEnd], "\x00"))
		if !ok || !bytes.Equal(value, iter.Value()) {
			callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_KV_MISMATCH,
				fmt.Sprintf("ledger KV %q on ledger %q differs from audited orders", key[ledgerEnd:], ledger), 0, ledger, "", ""))
		}
		delete(remaining, string(key))
	}
	if err := iter.Error(); err != nil {
		return err
	}
	for _, key := range slices.Sorted(maps.Keys(remaining)) {
		keyBytes := []byte(key)
		ledger := string(bytes.TrimRight(keyBytes[len(prefix):ledgerEnd], "\x00"))
		callback(errorEvent(servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_KV_MISMATCH,
			fmt.Sprintf("audited ledger KV %q on ledger %q is missing", keyBytes[ledgerEnd:], ledger), 0, ledger, "", ""))
	}

	return nil
}
