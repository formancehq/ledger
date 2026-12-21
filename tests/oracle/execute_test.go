//go:build antithesis

package oracle

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

func executeReq(ledger string, ex *servicepb.ExecuteNumscriptPayload) *servicepb.Request {
	return &servicepb.Request{Type: &servicepb.Request_Apply{Apply: &servicepb.LedgerApplyRequest{
		Ledger: ledger,
		Action: &servicepb.LedgerAction{Data: &servicepb.LedgerAction_ExecuteNumscript{ExecuteNumscript: ex}},
	}}}
}

func executeScript(plain string) *servicepb.ExecuteNumscriptPayload {
	return &servicepb.ExecuteNumscriptPayload{Script: &commonpb.Script{Plain: plain}}
}

func TestExecute_PostingsCommitATransaction(t *testing.T) {
	t.Parallel()

	res := NewGlobalState().Apply(bulkOf(executeReq("L", executeScript(`send [USD 1] (
	source = @world
	destination = @b:1
)`))))
	require.True(t, res.OK, res.Reason)
	require.Equal(t, uint64(1), res.Orders[0].TxID)
	require.False(t, res.Orders[0].MetadataOnly)
	require.Equal(t, "created_transaction", res.State.Ledger("L").LogRows()[0].Kind)
}

func TestExecute_MetadataOnlyCommitsWithoutATransaction(t *testing.T) {
	t.Parallel()

	ex := executeScript(`set_account_meta(@b:1, "k", "script")
set_account_meta(@b:1, "j", "script")`)
	ex.AccountMetadata = map[string]*commonpb.MetadataMap{
		"b:1": {Values: map[string]*commonpb.MetadataValue{"k": commonpb.NewStringValue("caller")}},
		"a:1": {Values: map[string]*commonpb.MetadataValue{"x": commonpb.NewStringValue("caller")}},
	}

	res := NewGlobalState().Apply(bulkOf(executeReq("L", ex)))
	require.True(t, res.OK, res.Reason)
	require.True(t, res.Orders[0].MetadataOnly)
	require.Zero(t, res.Orders[0].TxID)

	ls := res.State.Ledger("L")
	require.Zero(t, ls.Txs().Len())
	row := ls.LogRows()[0]
	require.Equal(t, "account_metadata_updated", row.Kind)
	require.Equal(t, "acct:a:1|x=s:caller;acct:b:1|j=s:script,k=s:caller", row.Payload)
	require.Equal(t, writtenIncarnation(1), ls.Incarnation("b:1"))
}

func TestExecute_MetadataOnlyRejections(t *testing.T) {
	t.Parallel()

	accountMeta := `set_account_meta(@b:1, "k", "v")`
	for name, tc := range map[string]struct {
		ex     *servicepb.ExecuteNumscriptPayload
		reason string
	}{
		"transaction metadata alongside": {
			ex:     executeScript(accountMeta + "\nset_tx_meta(\"t\", \"v\")"),
			reason: domain.ErrMetadataOnlyTransactionMetadata.Reason(),
		},
		"caller transaction metadata alongside": {
			ex: &servicepb.ExecuteNumscriptPayload{
				Script:   &commonpb.Script{Plain: accountMeta},
				Metadata: map[string]*commonpb.MetadataValue{"t": commonpb.NewStringValue("v")},
			},
			reason: domain.ErrMetadataOnlyTransactionMetadata.Reason(),
		},
		"transaction metadata only": {
			ex:     executeScript(`set_tx_meta("t", "v")`),
			reason: domain.ErrEmptyTransaction.Reason(),
		},
		"reference": {
			ex:     &servicepb.ExecuteNumscriptPayload{Script: &commonpb.Script{Plain: accountMeta}, Reference: "r"},
			reason: domain.ErrMetadataOnlyReference.Reason(),
		},
		"no script": {
			ex:     &servicepb.ExecuteNumscriptPayload{Script: &commonpb.Script{}},
			reason: domain.ErrScriptRequired.Reason(),
		},
		"script and reference": {
			ex: &servicepb.ExecuteNumscriptPayload{
				Script:          &commonpb.Script{},
				ScriptReference: &servicepb.ScriptReference{Name: "n", Version: "latest"},
			},
			reason: domain.ErrScriptAndReferenceConflict.Reason(),
		},
	} {
		res := NewGlobalState().Apply(bulkOf(executeReq("L", tc.ex)))
		require.False(t, res.OK, name)
		require.Equal(t, tc.reason, res.Reason, name)
	}
}

// A create running the same posting-less script stays EMPTY_TRANSACTION.
func TestExecute_CreateStaysEmpty(t *testing.T) {
	t.Parallel()

	res := NewGlobalState().Apply(bulkOf(scriptReq("L", `set_account_meta(@b:1, "k", "v")`, nil, false)))
	require.False(t, res.OK)
	require.Equal(t, domain.ErrEmptyTransaction.Reason(), res.Reason)
}

func TestExecute_MetadataOnlyCountsAsTemplateUsage(t *testing.T) {
	t.Parallel()

	g := mustApply(t, NewGlobalState(), saveReq("L", "meta", "1.0.0", `set_account_meta(@b:1, "k", "v")`))
	g = mustApply(t, g, executeReq("L", &servicepb.ExecuteNumscriptPayload{
		ScriptReference: &servicepb.ScriptReference{Name: "meta", Version: "latest"},
		Timestamp:       &commonpb.Timestamp{Data: 42},
	}))

	ls := g.Ledger("L")
	require.Equal(t, uint64(1), ls.TemplateUsage("meta"))
	require.Equal(t, uint64(1), ls.MetadataOnlyExecutions())
	latest, exact := ls.TemplateLastUsed("meta", 1)
	require.True(t, exact)
	require.Equal(t, uint64(42), latest.GetData())
}
