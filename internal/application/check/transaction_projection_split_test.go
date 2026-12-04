package check

import (
	"testing"

	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/transactionrecord"
)

func TestCheckerSplitTransactionMetadata(t *testing.T) {
	t.Parallel()
	following := domain.TransactionKey{LedgerName: "ledger", ID: 3}
	for _, tc := range []struct {
		name, finding string
		mutate        func(*dal.WriteSession, []byte) error
	}{
		{name: "clean"},
		{name: "altered", finding: "stored fields differ", mutate: func(b *dal.WriteSession, key []byte) error {
			return b.SetProto(transactionrecord.FieldKey(key, "a"), commonpb.NewStringValue("wrong"))
		}},
		{name: "missing", finding: "expected 2 fields, found 1", mutate: func(b *dal.WriteSession, key []byte) error {
			return b.DeleteKey(transactionrecord.FieldKey(key, "a"))
		}},
		{name: "surplus", finding: "more than 2 fields", mutate: func(b *dal.WriteSession, key []byte) error {
			return b.SetProto(transactionrecord.FieldKey(key, "c"), commonpb.NewStringValue("extra"))
		}},
		{name: "same count different key", finding: "stored fields differ", mutate: func(b *dal.WriteSession, key []byte) error {
			if err := b.DeleteKey(transactionrecord.FieldKey(key, "a")); err != nil {
				return err
			}

			return b.SetProto(transactionrecord.FieldKey(key, "c"), commonpb.NewStringValue("original"))
		}},
		{name: "orphan", finding: "has no split owner", mutate: func(b *dal.WriteSession, _ []byte) error {
			orphan := domain.TransactionKey{LedgerName: "ledger", ID: 2}

			return b.SetProto(transactionrecord.FieldKey(orphan.Bytes(), "a"), commonpb.NewStringValue("extra"))
		}},
		{name: "following owner altered", finding: "transaction state mismatch for tx 3", mutate: func(b *dal.WriteSession, _ []byte) error {
			return b.SetProto(transactionrecord.FieldKey(following.Bytes(), "b"), commonpb.NewStringValue("wrong"))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store, replay := createTestStore(t), newTestReplayStore(t)
			key := (domain.TransactionKey{LedgerName: "ledger", ID: 1}).Bytes()
			fields := commonpb.MetadataFromGoMap(map[string]string{"a": "original", "b": "unchanged"})
			batch := store.OpenWriteSession()
			t.Cleanup(func() { require.NoError(t, batch.Cancel()) })
			require.NoError(t, batch.PublishFragmentedStorage())
			for i, owner := range [][]byte{key, following.Bytes()} {
				logSequence := uint64(i + 1)
				require.NoError(t, replay.CreateTransaction(owner, logSequence, nil, fields, nil, 0))
				raw, err := transactionrecord.Encode(&commonpb.TransactionState{CreatedByLog: logSequence, Metadata: fields})
				require.NoError(t, err)
				require.NoError(t, batch.SetBytes(transactionrecord.OwnerKey(owner), raw))
				require.NoError(t, transactionrecord.StageFields(batch, owner, nil, fields, false))
			}
			if tc.mutate != nil {
				require.NoError(t, tc.mutate(batch, key))
			}
			require.NoError(t, batch.Commit())
			reader, err := store.NewReadHandle()
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, reader.Close()) })
			c := NewChecker(store, attributes.New(), logging.Testing())
			var findings []*servicepb.CheckStoreError
			n := c.compareTransactions(t.Context(), reader, replay, func(event *servicepb.CheckStoreEvent) {
				findings = append(findings, event.GetError())
			})
			if tc.finding == "" {
				require.Zero(t, n)
				require.Empty(t, findings)

				return
			}
			require.Equal(t, 1, n)
			require.Len(t, findings, 1)
			require.Equal(t, servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_TRANSACTION_UPDATE_MISMATCH, findings[0].GetErrorType())
			require.Contains(t, findings[0].GetMessage(), tc.finding)
		})
	}
}
