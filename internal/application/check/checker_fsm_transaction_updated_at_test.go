package check

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

var updatedAtPosting = &commonpb.Posting{Source: "world", Destination: "alice", Asset: "USD", Amount: commonpb.NewUint256FromUint64(10)}

// applyUpdatedAtProposal applies one proposal through the real FSM, declaring
// the ledger, the alice/world USD volumes and every transaction it names.
func applyUpdatedAtProposal(t *testing.T, machine *state.Machine, store *dal.Store, attrs *attributes.Attributes, index uint64, marked bool, txIDs []uint64, orders ...*raftcmdpb.Order) state.ApplyResult {
	t.Helper()

	require.NoError(t, store.Flush())
	handle, err := store.NewDirectReadHandle()
	require.NoError(t, err)

	var plans []*raftcmdpb.AttributeCoverage
	incarnationEntries := make(map[string]uint32)
	declare := func(code byte, key []byte, raw []byte) {
		id, tag := attributes.MakeKey(key)
		plan := &raftcmdpb.AttributeCoverage{Id: &raftcmdpb.AttributeID{Id: id[:], Tag: tag}, AttrCode: uint32(code)}
		if code == dal.SubAttrAccountIncarnation {
			incarnationEntries[string(key)] = uint32(len(plans) + 1)
		}
		if code == dal.SubAttrVolume || code == dal.SubAttrMetadata {
			var account domain.AccountKey
			if code == dal.SubAttrVolume {
				var volume domain.VolumeKey
				require.NoError(t, volume.Unmarshal(key))
				account = volume.AccountKey
			} else {
				var metadata domain.MetadataKey
				require.NoError(t, metadata.Unmarshal(key))
				account = metadata.AccountKey
			}
			incarnation, getErr := attrs.AccountIncarnation.Get(handle, account.Bytes())
			require.NoError(t, getErr)
			if incarnation != nil {
				plan.BirthSequence = new(incarnation.GetBirthSequence())
				plan.IncarnationEntry = incarnationEntries[string(account.Bytes())]
				require.NotZero(t, plan.GetIncarnationEntry())
			}
		}
		if raw != nil {
			plan.Value = &raftcmdpb.AttributeValue{RawValue: raw}
		}
		plans = append(plans, plan)
	}
	marshal := func(value interface{ MarshalVT() ([]byte, error) }, present bool) []byte {
		if !present {
			return nil
		}
		raw, err := value.MarshalVT()
		require.NoError(t, err)

		return raw
	}

	ledgerKey := domain.LedgerKey{Name: "ledger"}.Bytes()
	info, err := attrs.Ledger.Get(handle, ledgerKey)
	require.NoError(t, err)
	declare(dal.SubAttrLedger, ledgerKey, marshal(info, info != nil))
	boundary, err := attrs.Boundary.Get(handle, ledgerKey)
	require.NoError(t, err)
	declare(dal.SubAttrBoundary, ledgerKey, marshal(boundary, boundary != nil))
	for _, account := range []string{"world", "alice"} {
		incarnationKey := (domain.AccountKey{LedgerName: "ledger", Account: account}).Bytes()
		incarnation, err := attrs.AccountIncarnation.Get(handle, incarnationKey)
		require.NoError(t, err)
		declare(dal.SubAttrAccountIncarnation, incarnationKey, marshal(incarnation, incarnation != nil))
		key := domain.NewVolumeKey("ledger", account, "USD", "").Bytes()
		volume, err := attrs.Volume.Get(handle, key)
		require.NoError(t, err)
		declare(dal.SubAttrVolume, key, marshal(volume, volume != nil))
	}
	for _, id := range txIDs {
		key := domain.TransactionKey{LedgerName: "ledger", ID: id}.Bytes()
		tx, err := attrs.Transaction.Get(handle, key)
		require.NoError(t, err)
		declare(dal.SubAttrTransaction, key, marshal(tx, tx != nil))
	}
	require.NoError(t, handle.Close())

	bits := make([]byte, (len(plans)+7)/8)
	for i := range plans {
		bits[i/8] |= 1 << (i % 8)
	}
	for _, order := range orders {
		if order.GetTechnical() == nil {
			order.Technical = &raftcmdpb.OrderTechnical{}
		}
		order.Technical.CoverageBits = bits
	}

	proposal := &raftcmdpb.Proposal{
		Id:      index,
		Payload: &raftcmdpb.Proposal_Batch{Batch: &raftcmdpb.ExecutionBatch{Orders: orders}},
		Date:    &commonpb.Timestamp{Data: 1700000000 + index},
		CallerSnapshot: &commonpb.CallerSnapshot{
			Principal: &commonpb.CallerSnapshot_AuthDisabled{AuthDisabled: &commonpb.AuthDisabledCaller{}},
		},
		ExecutionPlan: &raftcmdpb.ExecutionPlan{Attributes: plans},
	}
	if marked {
		proposal.RequiredCapabilities = []uint32{uint32(capabilities.TransactionUpdatedAt)}
	}

	data, err := proto.Marshal(proposal)
	require.NoError(t, err)
	result, err := machine.ApplyEntries(context.Background(), store, &raftpb.Entry{
		Index: new(index),
		Term:  proto.Uint64(1),
		Type:  new(raftpb.EntryNormal),
		Data:  data,
	})
	require.NoError(t, err)
	require.Len(t, result.Results, 1)
	require.NoError(t, result.Results[0].Error)

	return result.Results[0]
}

func updatedAtLogDate(t *testing.T, result state.ApplyResult) *commonpb.Timestamp {
	t.Helper()
	require.Len(t, result.Logs, 1)

	return result.Logs[0].GetCreatedLog().GetPayload().GetApply().GetLog().GetDate()
}

func readUpdatedAtTransaction(t *testing.T, store *dal.Store, attrs *attributes.Attributes, id uint64) *commonpb.TransactionState {
	t.Helper()
	require.NoError(t, store.Flush())
	handle, err := store.NewDirectReadHandle()
	require.NoError(t, err)
	defer func() { require.NoError(t, handle.Close()) }()
	tx, err := attrs.Transaction.Get(handle, domain.TransactionKey{LedgerName: "ledger", ID: id}.Bytes())
	require.NoError(t, err)
	require.NotNil(t, tx)

	return tx
}

func runUpdatedAtChecker(t *testing.T, store *dal.Store, attrs *attributes.Attributes) []*servicepb.CheckStoreError {
	t.Helper()
	var findings []*servicepb.CheckStoreError
	require.NoError(t, NewChecker(store, attrs, logging.Testing()).Check(context.Background(), func(event *servicepb.CheckStoreEvent) {
		if e, ok := event.GetType().(*servicepb.CheckStoreEvent_Error); ok {
			findings = append(findings, e.Error)
		}
	}))

	return findings
}

// Effective mutations stamp the transaction with their log date regardless of
// capability markers. No-op metadata changes preserve the previous timestamp.
// The checker re-derives the same TransactionState from the audit chain.
func TestCheckerFSMTransactionUpdatedAt(t *testing.T) {
	t.Parallel()

	for _, marked := range []bool{true, false} {
		t.Run(map[bool]string{true: "marked", false: "unmarked"}[marked], func(t *testing.T) {
			t.Parallel()
			machine, store, attrs := newTombstoneFSMMachine(t)

			applyUpdatedAtProposal(t, machine, store, attrs, 1, false, nil,
				&raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
					Ledger:  "ledger",
					Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{CreateLedger: &raftcmdpb.CreateLedgerOrder{}},
				}}})
			created := applyUpdatedAtProposal(t, machine, store, attrs, 2, false, nil,
				tombstoneFSMTransactionOrder("world", "alice", 10))
			txID := created.Logs[0].GetCreatedLog().GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction().GetId()
			require.Nil(t, readUpdatedAtTransaction(t, store, attrs, txID).GetUpdatedAt())

			target := &commonpb.Target{Target: &commonpb.Target_TransactionId{TransactionId: txID}}
			save := func() *raftcmdpb.Order {
				return tombstoneFSMApplyOrder(&raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_AddMetadata{
					AddMetadata: &raftcmdpb.SaveMetadataOrder{Target: target, Metadata: map[string]*commonpb.MetadataValue{"k": commonpb.NewStringValue("v")}},
				}})
			}
			steps := []struct {
				name      string
				order     *raftcmdpb.Order
				unchanged bool
			}{
				{name: "save metadata", order: save()},
				{name: "save the same value", order: save(), unchanged: true},
				{name: "delete metadata", order: tombstoneFSMApplyOrder(&raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_DeleteMetadata{
					DeleteMetadata: &raftcmdpb.DeleteMetadataOrder{Target: target, Key: "k"},
				}})},
				{name: "revert", order: func() *raftcmdpb.Order {
					order := tombstoneFSMApplyOrder(&raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_RevertTransaction{
						RevertTransaction: &raftcmdpb.RevertTransactionOrder{TransactionId: txID},
					}})
					order.Technical = &raftcmdpb.OrderTechnical{RevertTargetDigest: domain.RevertTargetDigest([]*commonpb.Posting{updatedAtPosting}, true)}

					return order
				}()},
			}
			var previous *commonpb.Timestamp
			for i, step := range steps {
				result := applyUpdatedAtProposal(t, machine, store, attrs, uint64(3+i), marked, []uint64{txID}, step.order)
				updatedAt := readUpdatedAtTransaction(t, store, attrs, txID).GetUpdatedAt()
				switch {
				case step.unchanged:
					require.Equal(t, previous.GetData(), updatedAt.GetData(), step.name)
				default:
					require.Equal(t, updatedAtLogDate(t, result).GetData(), updatedAt.GetData(), step.name)
				}
				previous = updatedAt
			}

			require.Empty(t, runUpdatedAtChecker(t, store, attrs))
		})
	}
}

func TestCheckerFSMDetectsTamperedTransactionUpdatedAt(t *testing.T) {
	t.Parallel()
	machine, store, attrs := newTombstoneFSMMachine(t)

	applyUpdatedAtProposal(t, machine, store, attrs, 1, false, nil,
		&raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger:  "ledger",
			Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{CreateLedger: &raftcmdpb.CreateLedgerOrder{}},
		}}})
	created := applyUpdatedAtProposal(t, machine, store, attrs, 2, false, nil, tombstoneFSMTransactionOrder("world", "alice", 10))
	txID := created.Logs[0].GetCreatedLog().GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction().GetId()
	applyUpdatedAtProposal(t, machine, store, attrs, 3, true, []uint64{txID}, tombstoneFSMApplyOrder(&raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_AddMetadata{
		AddMetadata: &raftcmdpb.SaveMetadataOrder{
			Target:   &commonpb.Target{Target: &commonpb.Target_TransactionId{TransactionId: txID}},
			Metadata: map[string]*commonpb.MetadataValue{"k": commonpb.NewStringValue("v")},
		},
	}}))
	require.Empty(t, runUpdatedAtChecker(t, store, attrs))

	tx := readUpdatedAtTransaction(t, store, attrs, txID)
	tx.UpdatedAt = &commonpb.Timestamp{Data: tx.GetUpdatedAt().GetData() + 1}
	batch := store.OpenWriteSession()
	_, err := attrs.Transaction.Set(batch, domain.TransactionKey{LedgerName: "ledger", ID: txID}.Bytes(), tx)
	require.NoError(t, err)
	require.NoError(t, batch.Commit())

	require.NotEmpty(t, runUpdatedAtChecker(t, store, attrs))
}

// Past an audit hash-chain break no updated_at expectation exists, so the
// break is reported once and the stamps it leaves unverified are not.
func TestCheckerFSMTransactionUpdatedAtAfterAuditBreak(t *testing.T) {
	t.Parallel()
	machine, store, attrs := newTombstoneFSMMachine(t)

	applyUpdatedAtProposal(t, machine, store, attrs, 1, false, nil,
		&raftcmdpb.Order{Type: &raftcmdpb.Order_LedgerScoped{LedgerScoped: &raftcmdpb.LedgerScopedOrder{
			Ledger:  "ledger",
			Payload: &raftcmdpb.LedgerScopedOrder_CreateLedger{CreateLedger: &raftcmdpb.CreateLedgerOrder{}},
		}}})
	created := applyUpdatedAtProposal(t, machine, store, attrs, 2, false, nil, tombstoneFSMTransactionOrder("world", "alice", 10))
	txID := created.Logs[0].GetCreatedLog().GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction().GetId()
	applyUpdatedAtProposal(t, machine, store, attrs, 3, true, []uint64{txID}, tombstoneFSMApplyOrder(&raftcmdpb.LedgerApplyOrder{Data: &raftcmdpb.LedgerApplyOrder_AddMetadata{
		AddMetadata: &raftcmdpb.SaveMetadataOrder{
			Target:   &commonpb.Target{Target: &commonpb.Target_TransactionId{TransactionId: txID}},
			Metadata: map[string]*commonpb.MetadataValue{"k": commonpb.NewStringValue("v")},
		},
	}}))
	require.NotNil(t, readUpdatedAtTransaction(t, store, attrs, txID).GetUpdatedAt())

	require.NoError(t, store.Flush())
	handle, err := store.NewDirectReadHandle()
	require.NoError(t, err)
	cursor, err := query.ReadAuditEntries(context.Background(), handle, nil)
	require.NoError(t, err)
	var last *auditpb.AuditEntry
	for {
		entry, err := cursor.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		last = entry
	}
	require.NoError(t, cursor.Close())
	require.NoError(t, handle.Close())
	require.NotNil(t, last)
	last.Hash = []byte("forged-chain-hash")
	rewriteAuditEntry(t, store, last, nil)

	errs := runUpdatedAtChecker(t, store, attrs)
	require.Equal(t, 1, countErrorsOfType(errs, servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_HASH_MISMATCH), "%v", errs)
	require.Zero(t, countErrorsOfType(errs, servicepb.CheckStoreErrorType_CHECK_STORE_ERROR_TYPE_TRANSACTION_UPDATE_MISMATCH), "%v", errs)
}
