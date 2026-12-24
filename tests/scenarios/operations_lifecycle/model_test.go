//go:build scenario

package operationslifecycle

import (
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	v2 "github.com/formancehq/ledger/v3/internal/adapter/v2"
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/pkg/actions"
	"github.com/formancehq/ledger/v3/tests/oracle"
	"github.com/formancehq/ledger/v3/tests/oracle/oracletest"
	"github.com/formancehq/ledger/v3/tests/scenarios/scenariotest"
)

// The same request stream crosses the real Apply RPC and the independent oracle.
// This guards against encoding plausible, but incorrect, lifecycle semantics.
func TestLifecycleModelMatchesService(t *testing.T) {
	sc := scenariotest.SetupSingleNode(t)
	state := oracle.NewGlobalState()
	apply := func(reqs ...*servicepb.Request) {
		t.Helper()
		predicted := state.Apply(oracle.Bulk{Requests: reqs})
		response, err := sc.Client.Apply(sc.Ctx(), servicepb.UnsignedApplyRequest("", reqs...))
		if predicted.OK {
			require.NoError(t, err)
			require.Len(t, response.GetLogs(), len(reqs))
			state = predicted.State
		} else {
			require.Error(t, err)
			var reason string
			for _, detail := range status.Convert(err).Details() {
				if info, ok := detail.(*errdetails.ErrorInfo); ok {
					reason = info.GetReason()
				}
			}
			require.Equal(t, predicted.Reason, reason)
		}
	}
	apply(actions.CreateLedgerAction("L", nil), actions.AddAccountTypeAction("L", "cash", "cash:{id}"))
	apply(oracletest.TxReqRefL("L", "original", "world", "cash:1", "USD/2", 17))
	apply(oracletest.RevertReqL("L", 1, false))
	apply(actions.DeleteLedgerAction("L"))
	require.NotContains(t, state.Ledgers(), "L")
	_, err := sc.Client.GetLedger(sc.Ctx(), &servicepb.GetLedgerRequest{Ledger: "L"})
	require.Equal(t, codes.NotFound, status.Code(err))
	apply(actions.CreateLedgerAction("L", nil))
	apply(oracletest.TxReqL("L", "world", "cash:1", "USD/2", 1))
	// Repeated delete still operates on the retained LedgerInfo tombstone.
	apply(actions.DeleteLedgerAction("L"))

	apply(&servicepb.Request{Type: &servicepb.Request_CreateLedger{CreateLedger: &servicepb.CreateLedgerRequest{Name: "mirror", Mode: commonpb.LedgerMode_LEDGER_MODE_MIRROR, MirrorSource: &commonpb.MirrorSourceConfig{LedgerName: "unconfigured"}}}}, actions.AddAccountTypeAction("mirror", "cash", "cash:{id}"))
	mirrorAccountsBefore, err := actions.ListAccountsFiltered(sc.Ctx(), sc.Client, "mirror", 100, "", nil)
	require.NoError(t, err)
	mirrorTransactionsBefore, err := actions.ListTransactionsFiltered(sc.Ctx(), sc.Client, "mirror", 100, 0, nil)
	require.NoError(t, err)
	apply(oracletest.TxReqL("mirror", "world", "cash:1", "USD/2", 1))
	mirrorAccountsAfter, err := actions.ListAccountsFiltered(sc.Ctx(), sc.Client, "mirror", 100, "", nil)
	require.NoError(t, err)
	mirrorTransactionsAfter, err := actions.ListTransactionsFiltered(sc.Ctx(), sc.Client, "mirror", 100, 0, nil)
	require.NoError(t, err)
	require.Equal(t, mirrorAccountsBefore, mirrorAccountsAfter)
	require.Equal(t, mirrorTransactionsBefore, mirrorTransactionsAfter)
	promote := &servicepb.Request{Type: &servicepb.Request_PromoteLedger{PromoteLedger: &servicepb.PromoteLedgerRequest{Ledger: "mirror"}}}
	for range 2 {
		_, err = sc.Client.Apply(sc.Ctx(), servicepb.UnsignedApplyRequest("", promote))
		require.Equal(t, codes.FailedPrecondition, status.Code(err))
		var precondition *errdetails.ErrorInfo
		for _, detail := range status.Convert(err).Details() {
			if info, ok := detail.(*errdetails.ErrorInfo); ok && info.GetReason() == domain.ErrReasonMirrorNotCaughtUp {
				precondition = info
			}
		}
		require.NotNil(t, precondition, "an unobserved source cannot be promoted")
		require.Equal(t, "0", precondition.GetMetadata()["cursor"])
		require.Equal(t, "0", precondition.GetMetadata()["sourceLogCount"])
	}
	apply(oracletest.TxReqL("mirror", "world", "cash:1", "USD/2", 1))
	info, err := sc.Client.GetLedger(sc.Ctx(), &servicepb.GetLedgerRequest{Ledger: "mirror"})
	require.NoError(t, err)
	require.Equal(t, commonpb.LedgerMode_LEDGER_MODE_MIRROR, info.GetMode())
	require.NotNil(t, info.GetMirrorSource())

	t.Cleanup(func() {
		_, cleanupErr := sc.Client.Apply(sc.Ctx(), servicepb.UnsignedApplyRequest("", actions.SetMaintenanceModeAction(false)))
		require.NoError(t, cleanupErr)
	})
	apply(actions.SetMaintenanceModeAction(true))
	require.True(t, state.MaintenanceMode())
	_, err = sc.Client.GetLedger(sc.Ctx(), &servicepb.GetLedgerRequest{Ledger: "mirror"})
	require.NoError(t, err)
	_, err = sc.Client.Apply(sc.Ctx(), servicepb.UnsignedApplyRequest("", actions.SaveLedgerMetadataAction("mirror", map[string]string{"k": "blocked"})))
	require.Error(t, err)
	found := false
	for _, detail := range status.Convert(err).Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok && info.GetReason() == domain.ErrReasonMaintenanceMode {
			found = true
		}
	}
	require.True(t, found, "maintenance rejection must carry the specific business reason")
	info, err = sc.Client.GetLedger(sc.Ctx(), &servicepb.GetLedgerRequest{Ledger: "mirror"})
	require.NoError(t, err)
	require.NotContains(t, info.GetMetadata(), "k", "maintenance-rejected metadata must not commit")
	apply(actions.SetMaintenanceModeAction(false))
	apply(actions.SaveLedgerMetadataAction("mirror", map[string]string{"k": "recovered"}))
	info, err = sc.Client.GetLedger(sc.Ctx(), &servicepb.GetLedgerRequest{Ledger: "mirror"})
	require.NoError(t, err)
	require.Equal(t, "recovered", info.GetMetadata()["k"].GetStringValue())
}

func TestCaughtUpMirrorCanBePromotedAndWritten(t *testing.T) {
	now := time.Now().Format(time.RFC3339Nano)
	data, err := json.Marshal(v2.V2NewTransactionData{Transaction: v2.V2Transaction{
		ID: 0, Timestamp: now,
		Postings: []v2.V2Posting{{Source: "world", Destination: "users:001", Amount: json.Number("50"), Asset: "USD/2"}},
	}})
	require.NoError(t, err)
	sourceLog := v2.V2Log{ID: 1, Type: "NEW_TRANSACTION", Date: now, Data: data}
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var afterID uint64
		if raw := r.URL.Query().Get("query"); raw != "" {
			var filter struct {
				GT struct {
					ID uint64 `json:"id"`
				} `json:"$gt"`
			}
			if err := json.Unmarshal([]byte(raw), &filter); err != nil {
				http.Error(w, "invalid query", http.StatusBadRequest)
				return
			}
			afterID = filter.GT.ID
		}
		page := v2.V2LogPage{Cursor: v2.V2LogCursor{PageSize: 100}}
		if afterID < sourceLog.ID {
			page.Cursor.Data = []v2.V2Log{sourceLog}
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(page); err != nil {
			t.Errorf("encode source log page: %v", err)
		}
	}))
	defer source.Close()

	sc := scenariotest.SetupSingleNode(t)
	_, err = sc.Client.Apply(sc.Ctx(), servicepb.UnsignedApplyRequest("", &servicepb.Request{
		Type: &servicepb.Request_CreateLedger{CreateLedger: &servicepb.CreateLedgerRequest{
			Name: "caught-up-mirror", Mode: commonpb.LedgerMode_LEDGER_MODE_MIRROR,
			MirrorSource: &commonpb.MirrorSourceConfig{LedgerName: "source", Type: &commonpb.MirrorSourceConfig_Http{
				Http: &commonpb.HttpMirrorSourceConfig{BaseUrl: source.URL + "/source"},
			}},
		}},
	}))
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		info, err := sc.Client.GetLedger(sc.Ctx(), &servicepb.GetLedgerRequest{Ledger: "caught-up-mirror"})
		if err != nil {
			return false
		}
		progress := info.GetMirrorSyncProgress()
		return progress.GetCursor() == 1 && progress.GetSourceLogCount() == 1 && progress.GetError() == nil
	}, 15*time.Second, 100*time.Millisecond, "mirror did not catch up to its source")

	_, err = sc.Client.Apply(sc.Ctx(), servicepb.UnsignedApplyRequest("", &servicepb.Request{
		Type: &servicepb.Request_PromoteLedger{PromoteLedger: &servicepb.PromoteLedgerRequest{Ledger: "caught-up-mirror"}},
	}))
	require.NoError(t, err)
	info, err := sc.Client.GetLedger(sc.Ctx(), &servicepb.GetLedgerRequest{Ledger: "caught-up-mirror"})
	require.NoError(t, err)
	require.Equal(t, commonpb.LedgerMode_LEDGER_MODE_NORMAL, info.GetMode())
	require.Nil(t, info.GetMirrorSource())
	_, err = sc.Client.Apply(sc.Ctx(), servicepb.UnsignedApplyRequest("", actions.CreateTransactionAction(
		"caught-up-mirror", []*commonpb.Posting{actions.NewPosting("world", "users:002", big.NewInt(20), "USD/2")}, nil, nil,
	)))
	require.NoError(t, err)
	txs, err := actions.ListTransactionsFiltered(sc.Ctx(), sc.Client, "caught-up-mirror", 10, 0, nil)
	require.NoError(t, err)
	require.Len(t, txs, 2, "the ingested and post-promotion transactions must both be retained")
}

func TestCreateThenPromoteMirrorBatchIsRejected(t *testing.T) {
	sc := scenariotest.SetupSingleNode(t)
	create := &servicepb.Request{Type: &servicepb.Request_CreateLedger{CreateLedger: &servicepb.CreateLedgerRequest{
		Name: "new-mirror", Mode: commonpb.LedgerMode_LEDGER_MODE_MIRROR,
		MirrorSource: &commonpb.MirrorSourceConfig{LedgerName: "unconfigured"},
	}}}
	promote := &servicepb.Request{Type: &servicepb.Request_PromoteLedger{PromoteLedger: &servicepb.PromoteLedgerRequest{Ledger: "new-mirror"}}}
	_, err := sc.Client.Apply(sc.Ctx(), servicepb.UnsignedApplyRequest("", create, promote))
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.ErrorContains(t, err, "mirror not caught up")
	_, err = sc.Client.GetLedger(sc.Ctx(), &servicepb.GetLedgerRequest{Ledger: "new-mirror"})
	require.Equal(t, codes.NotFound, status.Code(err), "the rejected batch must commit no create order")
}
