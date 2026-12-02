package v2

import (
	stdjson "encoding/json"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/bytedance/sonic"
	"github.com/holiman/uint256"

	commonpb "github.com/formancehq/ledger/pkg/proto/v3/ledgerpb"

	"github.com/formancehq/ledger/v3/internal/adapter/v2/celrewrite"
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// Pools for V2 data structs. sonic.Unmarshal reuses existing slice capacity,
// so pre-allocated Postings slices avoid growslice on the hot path.
var (
	v2NewTxPool = sync.Pool{New: func() any {
		return &V2NewTransactionData{
			Transaction: V2Transaction{
				Postings: make([]V2Posting, 0, 8),
			},
		}
	}}
	v2RevertPool = sync.Pool{New: func() any {
		return &V2RevertedTransactionData{
			RevertTransaction: V2Transaction{
				Postings: make([]V2Posting, 0, 8),
			},
		}
	}}
)

// TranslateOptions carries a mirror's compiled translation configuration.
// Both fields are nil-safe: a nil Rewriter applies no rules and a nil Assets
// maps nothing but still validates every posting asset.
type TranslateOptions struct {
	Rewriter *celrewrite.Rewriter
	Assets   *AssetMapper
}

// TranslateBatch translates a batch of v2 logs into v3 Raft orders.
// It generates FillGap orders for any gaps in log IDs or transaction IDs.
// expectedNextLogID and expectedNextTxID are used to detect gaps.
func TranslateBatch(ledger string, v2Logs []V2Log, expectedNextLogID, expectedNextTxID uint64, opts TranslateOptions) ([]*raftcmdpb.Order, uint64, uint64, error) {
	orders := make([]*raftcmdpb.Order, 0, len(v2Logs))
	validatedAssets := make(map[string]struct{})

	for _, v2Log := range v2Logs {
		// Detect log ID gaps and fill them
		for expectedNextLogID < v2Log.ID {
			orders = append(orders, makeMirrorOrder(ledger, &raftcmdpb.MirrorLogEntry{
				V2LogId: expectedNextLogID,
				Data: &raftcmdpb.MirrorLogEntry_FillGap{
					FillGap: &raftcmdpb.MirrorFillGap{},
				},
			}))
			nextLogID, exhausted := domain.CheckedNextSequence(expectedNextLogID, domain.SequenceCounterMirrorV2LogID)
			if exhausted != nil {
				return nil, 0, 0, fmt.Errorf("filling v2 log gap before %d: %w", v2Log.ID, exhausted)
			}
			expectedNextLogID = nextLogID
		}

		entry, newNextTxID, err := translateV2Log(v2Log, expectedNextTxID)
		if err != nil {
			return nil, 0, 0, fmt.Errorf("translating v2 log %d (type=%s): %w", v2Log.ID, v2Log.Type, err)
		}

		expectedNextTxID = newNextTxID

		if entry != nil {
			date, err := translateV2LogDate(v2Log.Date)
			if err != nil {
				return nil, 0, 0, fmt.Errorf("translating v2 log %d (type=%s): %w", v2Log.ID, v2Log.Type, err)
			}
			entry.Date = date

			// Apply the mirror's CEL rewrite rules to the translated entry. This
			// runs on the leader and its output is baked into the proposed order,
			// so followers apply identical bytes. A rule may drop the entry, in
			// which case Apply returns a fill-gap that still advances the tx ID.
			entry, err = opts.Rewriter.Apply(entry)
			if err != nil {
				return nil, 0, 0, fmt.Errorf("rewriting v2 log %d (type=%s): %w", v2Log.ID, v2Log.Type, err)
			}

			// Asset mapping runs after the rules so a drop rule can discard
			// a transaction whose assets have no v3 representation, and so
			// match predicates see the v2 asset names.
			if err := opts.Assets.apply(entryPostings(entry), validatedAssets); err != nil {
				return nil, 0, 0, fmt.Errorf("mapping assets of v2 log %d (type=%s): %w", v2Log.ID, v2Log.Type, err)
			}

			orders = append(orders, makeMirrorOrder(ledger, entry))
		}

		nextLogID, exhausted := domain.CheckedNextSequence(v2Log.ID, domain.SequenceCounterMirrorV2LogID)
		if exhausted != nil {
			return nil, 0, 0, fmt.Errorf("advancing after v2 log %d: %w", v2Log.ID, exhausted)
		}
		expectedNextLogID = nextLogID
	}

	return orders, expectedNextLogID, expectedNextTxID, nil
}

func translateV2LogDate(value string) (*commonpb.Timestamp, error) {
	if value == "" {
		return nil, nil
	}

	// HTTP sources expose RFC3339 directly. The PostgreSQL adapter scans the
	// typed timestamp and normalizes it to the same form, independent of the
	// server's DateStyle setting.
	date, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return nil, fmt.Errorf("parsing v2 log date %q: %w", value, err)
	}

	microseconds := date.UnixMicro()
	if microseconds < 0 {
		return nil, fmt.Errorf("parsing v2 log date %q: date is before the Unix epoch", value)
	}

	return &commonpb.Timestamp{Data: uint64(microseconds)}, nil
}

func translateV2BusinessTimestamp(value string) (*commonpb.Timestamp, error) {
	if value == "" {
		return nil, nil
	}

	ts, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return nil, nil
	}
	microseconds := ts.UnixMicro()
	if microseconds < 0 {
		return nil, errors.New("business timestamp is before the Unix epoch")
	}

	return &commonpb.Timestamp{Data: uint64(microseconds)}, nil
}

func makeMirrorOrder(ledger string, entry *raftcmdpb.MirrorLogEntry) *raftcmdpb.Order {
	return &raftcmdpb.Order{
		Type: &raftcmdpb.Order_LedgerScoped{
			LedgerScoped: &raftcmdpb.LedgerScopedOrder{
				Ledger: ledger,
				Payload: &raftcmdpb.LedgerScopedOrder_MirrorIngest{
					MirrorIngest: &raftcmdpb.MirrorIngestOrder{
						Entry: entry,
					},
				},
			},
		},
	}
}

func translateV2Log(v2Log V2Log, expectedNextTxID uint64) (*raftcmdpb.MirrorLogEntry, uint64, error) {
	switch v2Log.Type {
	case "NEW_TRANSACTION":
		return translateNewTransaction(v2Log, expectedNextTxID)
	case "SET_METADATA":
		entry, err := translateSetMetadata(v2Log)

		return entry, expectedNextTxID, err
	case "REVERTED_TRANSACTION":
		return translateRevertedTransaction(v2Log, expectedNextTxID)
	case "DELETE_METADATA":
		entry, err := translateDeleteMetadata(v2Log)

		return entry, expectedNextTxID, err
	default:
		// Unknown log types (e.g., INSERTED_SCHEMA) → fill gap
		return &raftcmdpb.MirrorLogEntry{
			V2LogId: v2Log.ID,
			Data: &raftcmdpb.MirrorLogEntry_FillGap{
				FillGap: &raftcmdpb.MirrorFillGap{},
			},
		}, expectedNextTxID, nil
	}
}

func translateNewTransaction(v2Log V2Log, _ uint64) (*raftcmdpb.MirrorLogEntry, uint64, error) {
	data, ok := v2NewTxPool.Get().(*V2NewTransactionData)
	if !ok {
		panic("unexpected type from v2NewTxPool")
	}

	if err := sonic.Unmarshal(v2Log.Data, data); err != nil {
		resetV2NewTxData(data)
		v2NewTxPool.Put(data)

		return nil, 0, fmt.Errorf("unmarshaling NEW_TRANSACTION data: %w", err)
	}

	txID := data.Transaction.ID
	nextTxID, exhausted := domain.CheckedNextSequence(txID, domain.SequenceCounterTransactionID)
	if exhausted != nil {
		resetV2NewTxData(data)
		v2NewTxPool.Put(data)

		return nil, 0, exhausted
	}

	postings, err := translatePostings(data.Transaction.Postings)
	if err != nil {
		resetV2NewTxData(data)
		v2NewTxPool.Put(data)

		return nil, 0, err
	}

	metadata := translateMetadataMap(data.Transaction.Metadata)

	timestamp, err := translateV2BusinessTimestamp(data.Transaction.Timestamp)
	if err != nil {
		resetV2NewTxData(data)
		v2NewTxPool.Put(data)

		return nil, 0, err
	}

	accountMetadata := translateAccountMetadata(data.AccountMetadata)

	entry := &raftcmdpb.MirrorLogEntry{
		V2LogId: v2Log.ID,
		Data: &raftcmdpb.MirrorLogEntry_CreatedTransaction{
			CreatedTransaction: &raftcmdpb.MirrorCreatedTransaction{
				TransactionId:   txID,
				Postings:        postings,
				Metadata:        metadata,
				Timestamp:       timestamp,
				Reference:       data.Transaction.Reference,
				AccountMetadata: accountMetadata,
			},
		},
	}

	resetV2NewTxData(data)
	v2NewTxPool.Put(data)

	return entry, nextTxID, nil
}

// resetV2NewTxData zeroes the struct while preserving the Postings backing array.
func resetV2NewTxData(d *V2NewTransactionData) {
	postings := d.Transaction.Postings[:0]
	*d = V2NewTransactionData{}
	d.Transaction.Postings = postings
}

func translateSetMetadata(v2Log V2Log) (*raftcmdpb.MirrorLogEntry, error) {
	var data V2SetMetadataData
	if err := sonic.Unmarshal(v2Log.Data, &data); err != nil {
		return nil, fmt.Errorf("unmarshaling SET_METADATA data: %w", err)
	}

	target, err := translateTarget(data.TargetType, data.TargetID)
	if err != nil {
		return nil, err
	}

	return &raftcmdpb.MirrorLogEntry{
		V2LogId: v2Log.ID,
		Data: &raftcmdpb.MirrorLogEntry_SavedMetadata{
			SavedMetadata: &raftcmdpb.MirrorSavedMetadata{
				Target:   target,
				Metadata: translateMetadataMap(data.Metadata),
			},
		},
	}, nil
}

func translateRevertedTransaction(v2Log V2Log, expectedNextTxID uint64) (*raftcmdpb.MirrorLogEntry, uint64, error) {
	data := v2RevertPool.Get().(*V2RevertedTransactionData)

	if err := sonic.Unmarshal(v2Log.Data, data); err != nil {
		resetV2RevertData(data)
		v2RevertPool.Put(data)

		return nil, 0, fmt.Errorf("unmarshaling REVERTED_TRANSACTION data: %w", err)
	}
	if data.RevertedTransaction.ID == nil {
		resetV2RevertData(data)
		v2RevertPool.Put(data)

		return nil, 0, errors.New("REVERTED_TRANSACTION data is missing revertedTransaction.id")
	}

	revertTxID := data.RevertTransaction.ID
	newNextTxID := expectedNextTxID
	if revertTxID >= newNextTxID {
		next, exhausted := domain.CheckedNextSequence(revertTxID, domain.SequenceCounterTransactionID)
		if exhausted != nil {
			resetV2RevertData(data)
			v2RevertPool.Put(data)

			return nil, 0, exhausted
		}
		newNextTxID = next
	}

	postings, err := translatePostings(data.RevertTransaction.Postings)
	if err != nil {
		resetV2RevertData(data)
		v2RevertPool.Put(data)

		return nil, 0, err
	}

	timestamp, err := translateV2BusinessTimestamp(data.RevertTransaction.Timestamp)
	if err != nil {
		resetV2RevertData(data)
		v2RevertPool.Put(data)

		return nil, 0, err
	}

	entry := &raftcmdpb.MirrorLogEntry{
		V2LogId: v2Log.ID,
		Data: &raftcmdpb.MirrorLogEntry_RevertedTransaction{
			RevertedTransaction: &raftcmdpb.MirrorRevertedTransaction{
				RevertedTransactionId: *data.RevertedTransaction.ID,
				NewTransactionId:      revertTxID,
				ReversePostings:       postings,
				Metadata:              translateMetadataMap(data.RevertTransaction.Metadata),
				Timestamp:             timestamp,
			},
		},
	}

	resetV2RevertData(data)
	v2RevertPool.Put(data)

	return entry, newNextTxID, nil
}

// resetV2RevertData zeroes the struct while preserving the Postings backing array.
func resetV2RevertData(d *V2RevertedTransactionData) {
	postings := d.RevertTransaction.Postings[:0]
	*d = V2RevertedTransactionData{}
	d.RevertTransaction.Postings = postings
}

func translateDeleteMetadata(v2Log V2Log) (*raftcmdpb.MirrorLogEntry, error) {
	var data V2DeleteMetadataData
	if err := sonic.Unmarshal(v2Log.Data, &data); err != nil {
		return nil, fmt.Errorf("unmarshaling DELETE_METADATA data: %w", err)
	}

	target, err := translateTarget(data.TargetType, data.TargetID)
	if err != nil {
		return nil, err
	}

	return &raftcmdpb.MirrorLogEntry{
		V2LogId: v2Log.ID,
		Data: &raftcmdpb.MirrorLogEntry_DeletedMetadata{
			DeletedMetadata: &raftcmdpb.MirrorDeletedMetadata{
				Target: target,
				Key:    data.Key,
			},
		},
	}, nil
}

// entryPostings returns the postings a mirror entry will apply, or nil for
// variants that move no funds.
func entryPostings(entry *raftcmdpb.MirrorLogEntry) []*commonpb.Posting {
	switch data := entry.GetData().(type) {
	case *raftcmdpb.MirrorLogEntry_CreatedTransaction:
		return data.CreatedTransaction.GetPostings()
	case *raftcmdpb.MirrorLogEntry_RevertedTransaction:
		return data.RevertedTransaction.GetReversePostings()
	default:
		return nil
	}
}

// translatePostings converts v2 postings to v3 proto postings.
// Uses batch-allocated backing arrays to reduce per-posting heap allocations
// from 3N+1 to 3 (one []Posting, one []Uint256, one []*Posting).
func translatePostings(v2Postings []V2Posting) ([]*commonpb.Posting, error) {
	n := len(v2Postings)
	postingBuf := make([]commonpb.Posting, n)
	uint256Buf := make([]commonpb.Uint256, n)
	ptrs := make([]*commonpb.Posting, n)

	for i, p := range v2Postings {
		err := parseUint256Into(p.Amount.String(), &uint256Buf[i])
		if err != nil {
			return nil, fmt.Errorf("parsing posting amount %q: %w", p.Amount.String(), err)
		}

		postingBuf[i] = commonpb.Posting{
			Source:      p.Source,
			Destination: p.Destination,
			Amount:      &uint256Buf[i],
			Asset:       p.Asset,
		}
		ptrs[i] = &postingBuf[i]
	}

	return ptrs, nil
}

// parseUint256Into parses a decimal string directly into a pre-allocated Uint256.
func parseUint256Into(s string, dst *commonpb.Uint256) error {
	if len(s) > 0 && s[0] == '-' {
		return fmt.Errorf("negative amount: %s", s)
	}

	var u uint256.Int

	err := u.SetFromDecimal(s)
	if err != nil {
		return fmt.Errorf("invalid uint256: %s", s)
	}

	dst.V0 = u[0]
	dst.V1 = u[1]
	dst.V2 = u[2]
	dst.V3 = u[3]

	return nil
}

// translateTarget converts v2 target type and ID to a v3 Target.
func translateTarget(targetType string, rawID stdjson.RawMessage) (*commonpb.Target, error) {
	switch targetType {
	case "TRANSACTION":
		var txID uint64

		err := sonic.Unmarshal(rawID, &txID)
		if err != nil {
			// Try string format
			var s string

			err2 := sonic.Unmarshal(rawID, &s)
			if err2 != nil {
				return nil, fmt.Errorf("parsing transaction target ID: %w", err)
			}

			parsed, err3 := strconv.ParseUint(s, 10, 64)
			if err3 != nil {
				return nil, fmt.Errorf("parsing transaction target ID string: %w", err3)
			}

			txID = parsed
		}

		return &commonpb.Target{
			Target: &commonpb.Target_TransactionId{TransactionId: txID},
		}, nil
	case "ACCOUNT":
		var addr string

		err := sonic.Unmarshal(rawID, &addr)
		if err != nil {
			return nil, fmt.Errorf("parsing account target ID: %w", err)
		}

		return &commonpb.Target{
			Target: &commonpb.Target_Account{
				Account: &commonpb.TargetAccount{Addr: addr},
			},
		}, nil
	default:
		return nil, fmt.Errorf("unknown target type: %s", targetType)
	}
}

// translateAccountMetadata builds the account-address-keyed metadata map.
// Address rewriting (and any collision merging it induces) is handled later by
// the CEL rewrite engine, so this is a plain, distinct-keyed projection.
func translateAccountMetadata(accountMetadata map[string]map[string]string) map[string]*commonpb.MetadataMap {
	if len(accountMetadata) == 0 {
		return nil
	}

	result := make(map[string]*commonpb.MetadataMap, len(accountMetadata))
	for account, meta := range accountMetadata {
		result[account] = &commonpb.MetadataMap{Values: translateMetadataMap(meta)}
	}

	return result
}

// translateMetadataMap converts v2 string metadata to proto metadata values.
func translateMetadataMap(meta map[string]string) map[string]*commonpb.MetadataValue {
	if len(meta) == 0 {
		return nil
	}

	result := make(map[string]*commonpb.MetadataValue, len(meta))
	for key, value := range meta {
		result[key] = &commonpb.MetadataValue{
			Type: &commonpb.MetadataValue_StringValue{StringValue: value},
		}
	}

	return result
}
