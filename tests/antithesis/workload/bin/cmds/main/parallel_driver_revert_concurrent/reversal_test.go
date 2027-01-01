package main

import (
	"math"
	"math/big"
	"testing"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/pkg/actions"

	"github.com/formancehq/ledger/v3/tests/antithesis/workload/internal/drivertest"
)

func TestConcurrentRevertDriver(t *testing.T) {
	if !assert.Enabled {
		t.Skip("requires enable_antithesis_sdk for SDK emission")
	}
	drivertest.CheckDriver(t, main,
		"should be able to create a transaction for concurrent revert",
		"successful concurrent revert contains exactly the expected reversal",
		"at most one concurrent revert should succeed",
	)
}

func TestReversalFromLedger(t *testing.T) {
	// StartServer configures the driver's process environment.
	ctx, client := drivertest.StartServer(t)
	const ledger = "reversal"
	_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("seed", actions.CreateLedgerAction(ledger, nil)))
	require.NoError(t, err)
	postings := []*commonpb.Posting{
		commonpb.NewPosting("world", "users:0", "USD/2", big.NewInt(20)),
		commonpb.NewPosting("users:0", "users:1", "USD/2", big.NewInt(10)),
	}
	created, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("create", actions.CreateForceTransactionAction(ledger, postings, nil)))
	require.NoError(t, err)
	id, ok := actions.GetCreatedTransactionID(created)
	require.True(t, ok)
	resp, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("revert", actions.RevertTransactionAction(ledger, id, true, false, nil)))
	require.NoError(t, err)
	require.NoError(t, validateReversal(resp, ledger, id, postings))
}

func reversalFixture() (*servicepb.ApplyResponse, []*commonpb.Posting, *commonpb.Transaction) {
	// Keep zero, self-transfer, repeated accounts, multiple assets and the
	// full uint64 amount domain valid. The original transaction ID can be zero.
	original := []*commonpb.Posting{
		commonpb.NewPosting("users:1", "users:1", "USD/2", big.NewInt(0)),
		commonpb.NewPosting("world", "users:1", "COIN", new(big.Int).SetUint64(math.MaxUint64)),
	}
	tx := &commonpb.Transaction{Id: 5, RevertsTransaction: 0, Postings: []*commonpb.Posting{
		commonpb.NewPosting("users:1", "world", "COIN", new(big.Int).SetUint64(math.MaxUint64)),
		commonpb.NewPosting("users:1", "users:1", "USD/2", big.NewInt(0)),
	}}
	original[1].Color = "blue"
	tx.Postings[0].Color = "blue"
	resp := &servicepb.ApplyResponse{Logs: []*commonpb.Log{{
		Payload: &commonpb.LogPayload{Type: &commonpb.LogPayload_Apply{Apply: &commonpb.ApplyLedgerLog{
			LedgerName: "default", Log: &commonpb.LedgerLog{Data: &commonpb.LedgerLogPayload{
				Payload: &commonpb.LedgerLogPayload_RevertedTransaction{RevertedTransaction: &commonpb.RevertedTransaction{
					RevertedTransactionId: 0, RevertTransaction: tx,
				}},
			}},
		}}},
	}}}

	return resp, original, tx
}

func TestValidateReversal(t *testing.T) {
	t.Parallel()
	resp, original, _ := reversalFixture()
	require.NoError(t, validateReversal(resp, "default", 0, original))

	for _, tc := range []struct {
		name   string
		mutate func(*servicepb.ApplyResponse, *commonpb.Transaction)
		want   string
	}{
		{"missing log", func(r *servicepb.ApplyResponse, _ *commonpb.Transaction) { r.Logs = nil }, "expected one revert log"},
		{"duplicate effect", func(r *servicepb.ApplyResponse, _ *commonpb.Transaction) { r.Logs = append(r.Logs, r.GetLogs()[0]) }, "expected one revert log"},
		{"missing payload", func(r *servicepb.ApplyResponse, _ *commonpb.Transaction) { r.Logs[0] = nil }, "missing apply log"},
		{"wrong ledger", func(r *servicepb.ApplyResponse, _ *commonpb.Transaction) {
			r.Logs[0].GetPayload().GetApply().LedgerName = "other"
		}, "missing apply log"},
		{"wrong target", func(r *servicepb.ApplyResponse, _ *commonpb.Transaction) {
			r.Logs[0].GetPayload().GetApply().GetLog().GetData().GetRevertedTransaction().RevertedTransactionId = 9
		}, "missing reversal"},
		{"missing transaction", func(r *servicepb.ApplyResponse, _ *commonpb.Transaction) {
			r.Logs[0].GetPayload().GetApply().GetLog().GetData().GetRevertedTransaction().RevertTransaction = nil
		}, "missing reversal"},
		{"reused identity", func(_ *servicepb.ApplyResponse, tx *commonpb.Transaction) { tx.Id = 0 }, "invalid reversal identity"},
		{"wrong reverse link", func(_ *servicepb.ApplyResponse, tx *commonpb.Transaction) { tx.RevertsTransaction = 8 }, "invalid reversal identity"},
		{"missing posting", func(_ *servicepb.ApplyResponse, tx *commonpb.Transaction) { tx.Postings = tx.GetPostings()[:1] }, "expected 2 reversed postings"},
		{"missing amount", func(_ *servicepb.ApplyResponse, tx *commonpb.Transaction) { tx.Postings[1].Amount = nil }, "posting 1 is incomplete"},
		{"original order", func(_ *servicepb.ApplyResponse, tx *commonpb.Transaction) {
			tx.Postings[0], tx.Postings[1] = tx.GetPostings()[1], tx.GetPostings()[0]
		}, "posting 0 does not exactly reverse"},
		{"wrong direction", func(_ *servicepb.ApplyResponse, tx *commonpb.Transaction) { tx.Postings[0].Source = "world" }, "posting 0 does not exactly reverse"},
		{"wrong amount", func(_ *servicepb.ApplyResponse, tx *commonpb.Transaction) {
			tx.Postings[0].Amount = commonpb.NewUint256FromUint64(1)
		}, "posting 0 does not exactly reverse"},
		{"wrong asset", func(_ *servicepb.ApplyResponse, tx *commonpb.Transaction) { tx.Postings[0].Asset = "USD/2" }, "posting 0 does not exactly reverse"},
		{"lost color", func(_ *servicepb.ApplyResponse, tx *commonpb.Transaction) { tx.Postings[0].Color = "" }, "posting 0 does not exactly reverse"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			resp, original, tx := reversalFixture()
			tc.mutate(resp, tx)
			require.ErrorContains(t, validateReversal(resp, "default", 0, original), tc.want)
		})
	}
	t.Run("nil response", func(t *testing.T) {
		t.Parallel()
		require.ErrorContains(t, validateReversal(nil, "default", 0, original), "expected one revert log")
	})
}
