package replay_test

import (
	"errors"
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/pkg/proto/v3/ledgerpb"

	"github.com/formancehq/ledger/v3/internal/domain/accounttype"
	"github.com/formancehq/ledger/v3/internal/domain/replay"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// writerStub satisfies replay.Writer with no-ops; the index hooks are
// overridable so the dispatch tests can observe calls and inject failures.
type writerStub struct {
	createIndex       func(ledger string, id *commonpb.IndexID, createdAt *commonpb.Timestamp) error
	dropIndex         func(ledger string, id *commonpb.IndexID) error
	setMetadata       func(key []byte, value *commonpb.MetadataValue) error
	createTransaction func(postings []*commonpb.Posting) error

	removedFieldTypes int
}

func (w *writerStub) AddVolumeDelta([]byte, *big.Int, *big.Int) error { return nil }
func (w *writerStub) GetVolume([]byte) (*raftcmdpb.VolumePair, error) { return nil, nil }
func (w *writerStub) DeleteVolume([]byte) error                       { return nil }
func (w *writerStub) MoveVolume([]byte, []byte) error                 { return nil }
func (w *writerStub) SetMetadata([]byte, *ledgerpb.MetadataValue) error {
	return nil
}
func (w *writerStub) DeleteMetadata([]byte) error       { return nil }
func (w *writerStub) MoveMetadata([]byte, []byte) error { return nil }
func (w *writerStub) CreateTransaction(_ []byte, _ uint64, _ *commonpb.Timestamp, _ map[string]*commonpb.MetadataValue, postings []*commonpb.Posting, _ uint64) error {
	if w.createTransaction != nil {
		return w.createTransaction(postings)
	}

	return nil
}
func (w *writerStub) SetTransactionReference(string, string, uint64) error { return nil }
func (w *writerStub) SetRevertedBy([]byte, uint64, *ledgerpb.Timestamp) error {
	return nil
}
func (w *writerStub) SaveTxMetadata([]byte, map[string]*commonpb.MetadataValue, *commonpb.Timestamp) error {
	return nil
}
func (w *writerStub) DeleteTxMetadata([]byte, string, *commonpb.Timestamp) error { return nil }
func (w *writerStub) SetTxUpdatedAt([]byte, *commonpb.Timestamp) error           { return nil }
func (w *writerStub) SetMetadataFieldType(string, commonpb.TargetType, string, commonpb.MetadataType) error {
	return nil
}

func (w *writerStub) RemoveMetadataFieldType(string, ledgerpb.TargetType, string) error {
	w.removedFieldTypes++

	return nil
}

func (w *writerStub) CreateIndex(ledger string, id *ledgerpb.IndexID, createdAt *ledgerpb.Timestamp) error {
	if w.createIndex != nil {
		return w.createIndex(ledger, id, createdAt)
	}

	return nil
}

func (w *writerStub) DropIndex(ledger string, id *ledgerpb.IndexID) error {
	if w.dropIndex != nil {
		return w.dropIndex(ledger, id)
	}

	return nil
}

func (w *writerStub) AddAccountType(string, *ledgerpb.AccountType) error { return nil }
func (w *writerStub) RemoveAccountType(string, string) error             { return nil }
func (w *writerStub) SetDefaultEnforcementMode(string, ledgerpb.ChartEnforcementMode) error {
	return nil
}

func metaIndexID(key string) *ledgerpb.IndexID {
	return &ledgerpb.IndexID{
		Kind: &ledgerpb.IndexID_Metadata{
			Metadata: &ledgerpb.MetadataIndexID{
				Target: ledgerpb.TargetType_TARGET_TYPE_ACCOUNT,
				Key:    key,
			},
		},
	}
}

func replayOne(t *testing.T, w replay.Writer, date *ledgerpb.Timestamp, payload *ledgerpb.LedgerLogPayload) error {
	t.Helper()

	return replay.ReplayLedgerLog("ledger", 1, payload, date, nil, w,
		map[string]map[string]*commonpb.AccountType{},
		map[string][]accounttype.CompiledType{}, nil)
}

func TestReplayLedgerLog_AccountMetadataUpdated(t *testing.T) {
	t.Parallel()
	var gotKey []byte
	var gotValue *commonpb.MetadataValue
	w := &writerStub{setMetadata: func(key []byte, value *commonpb.MetadataValue) error {
		gotKey, gotValue = key, value

		return nil
	}}
	require.NoError(t, replayOne(t, w, &commonpb.Timestamp{Data: 1}, &commonpb.LedgerLogPayload{
		Payload: &commonpb.LedgerLogPayload_AccountMetadataUpdated{AccountMetadataUpdated: &commonpb.AccountMetadataUpdated{
			AccountMetadata: map[string]*commonpb.MetadataMap{"users:alice": {Values: map[string]*commonpb.MetadataValue{"tier": commonpb.NewStringValue("gold")}}},
		}},
	}))
	require.Equal(t, domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: "ledger", Account: "users:alice"}, Key: "tier"}.Bytes(), gotKey)
	require.Equal(t, "gold", gotValue.GetStringValue())
}

func TestReplayLedgerLog_PreservesHistoricalRevertPostingOrder(t *testing.T) {
	t.Parallel()
	legacy := &commonpb.LedgerLogPayload{Payload: &commonpb.LedgerLogPayload_RevertedTransaction{
		RevertedTransaction: &commonpb.RevertedTransaction{
			RevertedTransactionId: 1,
			RevertTransaction: &commonpb.Transaction{Id: 2, Postings: []*commonpb.Posting{
				{Source: "A", Destination: "world", Amount: commonpb.NewUint256FromUint64(10), Asset: "USD"},
				{Source: "B", Destination: "A", Amount: commonpb.NewUint256FromUint64(10), Asset: "USD"},
			}},
		},
	}}
	encoded, err := legacy.MarshalVT()
	require.NoError(t, err)
	decoded := new(commonpb.LedgerLogPayload)
	require.NoError(t, decoded.UnmarshalVT(encoded))
	var replayed []*commonpb.Posting
	w := &writerStub{createTransaction: func(postings []*commonpb.Posting) error {
		replayed = postings

		return nil
	}}
	require.NoError(t, replayOne(t, w, &commonpb.Timestamp{Data: 3}, decoded))
	require.Equal(t, "A", replayed[0].GetSource())
	require.Equal(t, "B", replayed[1].GetSource())
}

func TestReplayLedgerLog_CreateIndexDispatch(t *testing.T) {
	t.Parallel()

	id := metaIndexID("k0")
	date := &ledgerpb.Timestamp{Data: 42}

	var gotLedger string
	var gotID *ledgerpb.IndexID
	var gotDate *ledgerpb.Timestamp

	w := &writerStub{createIndex: func(ledger string, id *ledgerpb.IndexID, createdAt *ledgerpb.Timestamp) error {
		gotLedger, gotID, gotDate = ledger, id, createdAt

		return nil
	}}

	require.NoError(t, replayOne(t, w, date, &ledgerpb.LedgerLogPayload{
		Payload: &ledgerpb.LedgerLogPayload_CreateIndex{
			CreateIndex: &ledgerpb.CreatedIndexLog{Id: id},
		},
	}))
	require.Equal(t, "ledger", gotLedger)
	require.Same(t, id, gotID)
	require.Same(t, date, gotDate)

	// A malformed log with no id is skipped, not dispatched.
	called := false
	w = &writerStub{createIndex: func(string, *ledgerpb.IndexID, *ledgerpb.Timestamp) error {
		called = true

		return nil
	}}
	require.NoError(t, replayOne(t, w, date, &ledgerpb.LedgerLogPayload{
		Payload: &ledgerpb.LedgerLogPayload_CreateIndex{CreateIndex: &ledgerpb.CreatedIndexLog{}},
	}))
	require.False(t, called)

	// A writer failure surfaces.
	boom := errors.New("boom")
	w = &writerStub{createIndex: func(string, *ledgerpb.IndexID, *ledgerpb.Timestamp) error { return boom }}
	require.ErrorIs(t, replayOne(t, w, date, &ledgerpb.LedgerLogPayload{
		Payload: &ledgerpb.LedgerLogPayload_CreateIndex{
			CreateIndex: &ledgerpb.CreatedIndexLog{Id: id},
		},
	}), boom)
}

func TestReplayLedgerLog_DropIndexDispatch(t *testing.T) {
	t.Parallel()

	id := metaIndexID("k0")

	var gotID *ledgerpb.IndexID
	w := &writerStub{dropIndex: func(_ string, id *ledgerpb.IndexID) error {
		gotID = id

		return nil
	}}

	require.NoError(t, replayOne(t, w, nil, &ledgerpb.LedgerLogPayload{
		Payload: &ledgerpb.LedgerLogPayload_DropIndex{
			DropIndex: &ledgerpb.DroppedIndexLog{Id: id},
		},
	}))
	require.Same(t, id, gotID)

	called := false
	w = &writerStub{dropIndex: func(string, *ledgerpb.IndexID) error {
		called = true

		return nil
	}}
	require.NoError(t, replayOne(t, w, nil, &ledgerpb.LedgerLogPayload{
		Payload: &ledgerpb.LedgerLogPayload_DropIndex{DropIndex: &ledgerpb.DroppedIndexLog{}},
	}))
	require.False(t, called)

	boom := errors.New("boom")
	w = &writerStub{dropIndex: func(string, *ledgerpb.IndexID) error { return boom }}
	require.ErrorIs(t, replayOne(t, w, nil, &ledgerpb.LedgerLogPayload{
		Payload: &ledgerpb.LedgerLogPayload_DropIndex{
			DropIndex: &ledgerpb.DroppedIndexLog{Id: id},
		},
	}), boom)
}

func TestReplayLedgerLog_RemovedFieldTypeCascade(t *testing.T) {
	t.Parallel()

	id := metaIndexID("k0")

	// The cascade drops exactly the index the log names.
	var gotID *ledgerpb.IndexID
	w := &writerStub{dropIndex: func(_ string, id *ledgerpb.IndexID) error {
		gotID = id

		return nil
	}}

	require.NoError(t, replayOne(t, w, nil, &ledgerpb.LedgerLogPayload{
		Payload: &ledgerpb.LedgerLogPayload_RemovedMetadataFieldType{
			RemovedMetadataFieldType: &ledgerpb.RemovedMetadataFieldTypeLog{
				TargetType:   ledgerpb.TargetType_TARGET_TYPE_ACCOUNT,
				Key:          "k0",
				DroppedIndex: id,
			},
		},
	}))
	require.Equal(t, 1, w.removedFieldTypes)
	require.Same(t, id, gotID)

	// A removal that dropped nothing leaves the registry untouched.
	called := false
	w = &writerStub{dropIndex: func(string, *ledgerpb.IndexID) error {
		called = true

		return nil
	}}
	require.NoError(t, replayOne(t, w, nil, &ledgerpb.LedgerLogPayload{
		Payload: &ledgerpb.LedgerLogPayload_RemovedMetadataFieldType{
			RemovedMetadataFieldType: &ledgerpb.RemovedMetadataFieldTypeLog{
				TargetType: ledgerpb.TargetType_TARGET_TYPE_ACCOUNT,
				Key:        "k0",
			},
		},
	}))
	require.Equal(t, 1, w.removedFieldTypes)
	require.False(t, called)

	// A cascade failure surfaces.
	boom := errors.New("boom")
	w = &writerStub{dropIndex: func(string, *ledgerpb.IndexID) error { return boom }}
	require.ErrorIs(t, replayOne(t, w, nil, &ledgerpb.LedgerLogPayload{
		Payload: &ledgerpb.LedgerLogPayload_RemovedMetadataFieldType{
			RemovedMetadataFieldType: &ledgerpb.RemovedMetadataFieldTypeLog{
				TargetType:   ledgerpb.TargetType_TARGET_TYPE_ACCOUNT,
				Key:          "k0",
				DroppedIndex: id,
			},
		},
	}), boom)
}
