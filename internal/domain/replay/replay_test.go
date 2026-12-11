package replay_test

import (
	"errors"
	"math/big"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/accounttype"
	"github.com/formancehq/ledger/v3/internal/domain/replay"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// writerStub satisfies replay.Writer with no-ops; the index hooks are
// overridable so the dispatch tests can observe calls and inject failures.
type writerStub struct {
	addVolumeDelta    func(input, output *big.Int) error
	createIndex       func(ledger string, id *commonpb.IndexID, createdAt *commonpb.Timestamp) error
	dropIndex         func(ledger string, id *commonpb.IndexID) error
	setMetadata       func(key []byte, value *commonpb.MetadataValue) error
	createTransaction func(postings []*commonpb.Posting) error

	removedFieldTypes int
}

func (w *writerStub) AddVolumeDelta(_ []byte, input, output *big.Int) error {
	if w.addVolumeDelta != nil {
		return w.addVolumeDelta(input, output)
	}

	return nil
}
func (w *writerStub) GetVolume([]byte) (*raftcmdpb.VolumePair, error) { return nil, nil }
func (w *writerStub) DeleteVolume([]byte) error                       { return nil }
func (w *writerStub) MoveVolume([]byte, []byte) error                 { return nil }
func (w *writerStub) SetMetadata(key []byte, value *commonpb.MetadataValue) error {
	if w.setMetadata != nil {
		return w.setMetadata(key, value)
	}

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
func (w *writerStub) SetRevertedBy([]byte, uint64, *commonpb.Timestamp) error {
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

func (w *writerStub) RemoveMetadataFieldType(string, commonpb.TargetType, string) error {
	w.removedFieldTypes++

	return nil
}

func (w *writerStub) CreateIndex(ledger string, id *commonpb.IndexID, createdAt *commonpb.Timestamp) error {
	if w.createIndex != nil {
		return w.createIndex(ledger, id, createdAt)
	}

	return nil
}

func (w *writerStub) DropIndex(ledger string, id *commonpb.IndexID) error {
	if w.dropIndex != nil {
		return w.dropIndex(ledger, id)
	}

	return nil
}

func (w *writerStub) AddAccountType(string, *commonpb.AccountType) error { return nil }
func (w *writerStub) RemoveAccountType(string, string) error             { return nil }
func (w *writerStub) SetDefaultEnforcementMode(string, commonpb.ChartEnforcementMode) error {
	return nil
}

func metaIndexID(key string) *commonpb.IndexID {
	return &commonpb.IndexID{
		Kind: &commonpb.IndexID_Metadata{
			Metadata: &commonpb.MetadataIndexID{
				Target: commonpb.TargetType_TARGET_TYPE_ACCOUNT,
				Key:    key,
			},
		},
	}
}

func replayOne(t *testing.T, w replay.Writer, date *commonpb.Timestamp, payload *commonpb.LedgerLogPayload) error {
	t.Helper()

	return replay.ReplayLedgerLog("ledger", 1, payload, date, nil, w,
		map[string]map[string]*commonpb.AccountType{},
		map[string][]accounttype.CompiledType{}, nil)
}

func TestReplayLedgerLog_HistoricalPostingWithoutAmountIsZero(t *testing.T) {
	t.Parallel()
	deltas := 0
	w := &writerStub{addVolumeDelta: func(input, output *big.Int) error {
		require.Zero(t, input.Sign())
		require.Zero(t, output.Sign())
		deltas++

		return nil
	}}
	posting := &commonpb.Posting{Source: "world", Destination: "users:alice", Asset: "USD"}
	// Historical logs bypass new-input validation and retain nil-as-zero decoding.
	require.NoError(t, replayOne(t, w, &commonpb.Timestamp{Data: 1}, &commonpb.LedgerLogPayload{
		Payload: &commonpb.LedgerLogPayload_CreatedTransaction{CreatedTransaction: &commonpb.CreatedTransaction{
			Transaction: &commonpb.Transaction{Id: 1, Postings: []*commonpb.Posting{posting}},
		}},
	}))
	require.Equal(t, 2, deltas)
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
	date := &commonpb.Timestamp{Data: 42}

	var gotLedger string
	var gotID *commonpb.IndexID
	var gotDate *commonpb.Timestamp

	w := &writerStub{createIndex: func(ledger string, id *commonpb.IndexID, createdAt *commonpb.Timestamp) error {
		gotLedger, gotID, gotDate = ledger, id, createdAt

		return nil
	}}

	require.NoError(t, replayOne(t, w, date, &commonpb.LedgerLogPayload{
		Payload: &commonpb.LedgerLogPayload_CreateIndex{
			CreateIndex: &commonpb.CreatedIndexLog{Id: id},
		},
	}))
	require.Equal(t, "ledger", gotLedger)
	require.Same(t, id, gotID)
	require.Same(t, date, gotDate)

	// A malformed log with no id is skipped, not dispatched.
	called := false
	w = &writerStub{createIndex: func(string, *commonpb.IndexID, *commonpb.Timestamp) error {
		called = true

		return nil
	}}
	require.NoError(t, replayOne(t, w, date, &commonpb.LedgerLogPayload{
		Payload: &commonpb.LedgerLogPayload_CreateIndex{CreateIndex: &commonpb.CreatedIndexLog{}},
	}))
	require.False(t, called)

	// A writer failure surfaces.
	boom := errors.New("boom")
	w = &writerStub{createIndex: func(string, *commonpb.IndexID, *commonpb.Timestamp) error { return boom }}
	require.ErrorIs(t, replayOne(t, w, date, &commonpb.LedgerLogPayload{
		Payload: &commonpb.LedgerLogPayload_CreateIndex{
			CreateIndex: &commonpb.CreatedIndexLog{Id: id},
		},
	}), boom)
}

func TestReplayLedgerLog_DropIndexDispatch(t *testing.T) {
	t.Parallel()

	id := metaIndexID("k0")

	var gotID *commonpb.IndexID
	w := &writerStub{dropIndex: func(_ string, id *commonpb.IndexID) error {
		gotID = id

		return nil
	}}

	require.NoError(t, replayOne(t, w, nil, &commonpb.LedgerLogPayload{
		Payload: &commonpb.LedgerLogPayload_DropIndex{
			DropIndex: &commonpb.DroppedIndexLog{Id: id},
		},
	}))
	require.Same(t, id, gotID)

	called := false
	w = &writerStub{dropIndex: func(string, *commonpb.IndexID) error {
		called = true

		return nil
	}}
	require.NoError(t, replayOne(t, w, nil, &commonpb.LedgerLogPayload{
		Payload: &commonpb.LedgerLogPayload_DropIndex{DropIndex: &commonpb.DroppedIndexLog{}},
	}))
	require.False(t, called)

	boom := errors.New("boom")
	w = &writerStub{dropIndex: func(string, *commonpb.IndexID) error { return boom }}
	require.ErrorIs(t, replayOne(t, w, nil, &commonpb.LedgerLogPayload{
		Payload: &commonpb.LedgerLogPayload_DropIndex{
			DropIndex: &commonpb.DroppedIndexLog{Id: id},
		},
	}), boom)
}

func TestReplayLedgerLog_RemovedFieldTypeCascade(t *testing.T) {
	t.Parallel()

	id := metaIndexID("k0")

	// The cascade drops exactly the index the log names.
	var gotID *commonpb.IndexID
	w := &writerStub{dropIndex: func(_ string, id *commonpb.IndexID) error {
		gotID = id

		return nil
	}}

	require.NoError(t, replayOne(t, w, nil, &commonpb.LedgerLogPayload{
		Payload: &commonpb.LedgerLogPayload_RemovedMetadataFieldType{
			RemovedMetadataFieldType: &commonpb.RemovedMetadataFieldTypeLog{
				TargetType:   commonpb.TargetType_TARGET_TYPE_ACCOUNT,
				Key:          "k0",
				DroppedIndex: id,
			},
		},
	}))
	require.Equal(t, 1, w.removedFieldTypes)
	require.Same(t, id, gotID)

	// A removal that dropped nothing leaves the registry untouched.
	called := false
	w = &writerStub{dropIndex: func(string, *commonpb.IndexID) error {
		called = true

		return nil
	}}
	require.NoError(t, replayOne(t, w, nil, &commonpb.LedgerLogPayload{
		Payload: &commonpb.LedgerLogPayload_RemovedMetadataFieldType{
			RemovedMetadataFieldType: &commonpb.RemovedMetadataFieldTypeLog{
				TargetType: commonpb.TargetType_TARGET_TYPE_ACCOUNT,
				Key:        "k0",
			},
		},
	}))
	require.Equal(t, 1, w.removedFieldTypes)
	require.False(t, called)

	// A cascade failure surfaces.
	boom := errors.New("boom")
	w = &writerStub{dropIndex: func(string, *commonpb.IndexID) error { return boom }}
	require.ErrorIs(t, replayOne(t, w, nil, &commonpb.LedgerLogPayload{
		Payload: &commonpb.LedgerLogPayload_RemovedMetadataFieldType{
			RemovedMetadataFieldType: &commonpb.RemovedMetadataFieldTypeLog{
				TargetType:   commonpb.TargetType_TARGET_TYPE_ACCOUNT,
				Key:          "k0",
				DroppedIndex: id,
			},
		},
	}), boom)
}
