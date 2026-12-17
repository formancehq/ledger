package admission

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

const stateReadDestination = `vars { account $dest = meta(@cfg, "dest") }
`

// scalingAfterMetadataScript reads @cfg's "dest" metadata while binding its
// variable, then reaches a scaling source, which planning rejects whatever the
// value.
const scalingAfterMetadataScript = stateReadDestination + `send [USD/2 100] (
	source = @bank with scaling through @pool
	destination = $dest
)`

// compileAfterMetadataScript reads the same metadata, resolves, then overflows
// the compiler's register bank.
func compileAfterMetadataScript() string {
	return registerOverflowScript(stateReadDestination, "[USD/2 100]", "$dest")
}

// compileAfterBalanceScript sends @cfg's balance, resolves, then overflows the
// compiler's register bank.
func compileAfterBalanceScript() string {
	return registerOverflowScript("vars { monetary $amt = balance(@cfg, USD/2) }\n", "$amt", "@alice")
}

func registerOverflowScript(vars, amount, remaining string) string {
	var script strings.Builder
	script.WriteString(vars + "send " + amount + " (\n\tsource = @world\n\tdestination = {\n")
	for i := range 299 {
		fmt.Fprintf(&script, "\t\t1/300 to @d%d\n", i)
	}
	script.WriteString("\t\tremaining to " + remaining + "\n\t}\n)")

	return script.String()
}

func stateReadInline(script string) *servicepb.Request {
	return skipReplayCreate("", false, &servicepb.CreateTransactionPayload{Script: &commonpb.Script{Plain: script}})
}

func stateReadSetDestination() *servicepb.ApplyRequest {
	return stateReadSetMetadata("alice")
}

func stateReadSetMetadata(value string) *servicepb.ApplyRequest {
	transaction := skipReplayPosting("world", "alice")
	transaction.AccountMetadata = map[string]*commonpb.MetadataMap{
		"cfg": {Values: map[string]*commonpb.MetadataValue{"dest": metadataStringValue(value)}},
	}

	return numscriptReplayBatch("", skipReplayCreate("", false, transaction))
}

func TestAdmitInlineTypeErrorRejectedBeforeStateRead(t *testing.T) {
	t.Parallel()

	const valid = "send [USD/2 1] (source = @world destination = $dest)"
	for _, tc := range []struct {
		name string
		body string
		code string
	}{
		{name: "bad arity", body: valid + "\nset_tx_meta(\"only-key\")", code: "NUMSCRIPT_COMPILE_BAD_ARITY"},
		{name: "unbound variable", body: "send $undeclared (source = @world destination = $dest)", code: "NUMSCRIPT_COMPILE_UNBOUND_VARIABLE"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := newMetadataReplayHarness(t)
			ctx := attributedTestContext(t.Context())
			unfunded := skipReplayCreate("", false, skipReplayPosting("unfunded", "alice"))
			request := numscriptReplayBatch("malformed", unfunded, stateReadInline(stateReadDestination+tc.body))
			proposals, audit := len(h.proposals), h.machine.State.NextAuditSequenceID
			_, err := h.admission.Admit(ctx, request)
			var failure *domain.ErrNumscriptCompile
			require.ErrorAs(t, err, &failure)
			require.Equal(t, tc.code, domain.FailureFactsOf(failure).Code)
			require.Len(t, h.proposals, proposals)
			require.Equal(t, audit, h.machine.State.NextAuditSequenceID)

			_, err = h.admission.Admit(ctx, stateReadSetDestination())
			require.NoError(t, err)
			_, err = h.admission.Admit(ctx, numscriptReplayBatch("malformed", stateReadInline(stateReadDestination+valid)))
			require.NoError(t, err)
		})
	}
}

func TestAdmitNumscriptMetadataFailureFacts(t *testing.T) {
	t.Parallel()

	const monetary = `vars { monetary $amount = meta(@cfg, "dest") }
send $amount (source = @world destination = @merchant)`
	const unused = `send [USD/2 1] (source = @world destination = @merchant)`
	for _, tc := range []struct {
		name      string
		script    string
		invalid   string
		corrected string
		code      string
	}{
		{name: "missing", script: monetary, corrected: "USD/2 1", code: "NUMSCRIPT_METADATA_NOT_FOUND"},
		{name: "invalid monetary value", script: monetary, invalid: "alice", corrected: "USD/2 1", code: "NUMSCRIPT_BAD_META_VALUE"},
		{name: "invalid destination", script: stateReadDestination + "send [USD/2 1] (source = @world destination = $dest)", invalid: "bad account", corrected: "alice", code: "NUMSCRIPT_BAD_META_VALUE"},
		{name: "invalid unused account", script: stateReadDestination + unused, invalid: "bad account", corrected: "alice", code: "NUMSCRIPT_BAD_META_VALUE"},
		{name: "invalid unused asset", script: "vars { asset $asset = meta(@cfg, \"dest\") }\n" + unused, invalid: "bad asset", corrected: "USD/2", code: "NUMSCRIPT_BAD_META_VALUE"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h := newMetadataReplayHarness(t)
			ctx := attributedTestContext(t.Context())
			if tc.invalid != "" {
				_, err := h.admission.Admit(ctx, stateReadSetMetadata(tc.invalid))
				require.NoError(t, err)
			}

			proposals, audit := len(h.proposals), h.machine.State.NextAuditSequenceID
			request := numscriptReplayBatch("metadata-failure", stateReadInline(tc.script))
			_, err := h.admission.Admit(ctx, request)
			var failure domain.SerializableError
			require.ErrorAs(t, err, &failure)
			require.Equal(t, domain.NewFailureFacts(domain.ErrReasonNumscriptExecutionError, tc.code, map[string]string{
				"account": "cfg", "key": "dest",
			}), domain.FailureFactsOf(failure))
			require.Len(t, h.proposals, proposals+1)
			require.Equal(t, audit+1, h.machine.State.NextAuditSequenceID)

			_, err = h.admission.Admit(ctx, request)
			var replay *domain.ReplayedFailure
			require.ErrorAs(t, err, &replay)
			require.Equal(t, domain.FailureFactsOf(failure), domain.FailureFactsOf(replay))
			require.Equal(t, audit+1, h.machine.State.NextAuditSequenceID)

			_, err = h.admission.Admit(ctx, numscriptReplayBatch("", stateReadInline(tc.script)))
			var unkeyed domain.SerializableError
			require.ErrorAs(t, err, &unkeyed)
			require.Equal(t, domain.FailureFactsOf(failure), domain.FailureFactsOf(unkeyed))
			require.Equal(t, audit+2, h.machine.State.NextAuditSequenceID)

			_, err = h.admission.Admit(ctx, stateReadSetMetadata(tc.corrected))
			require.NoError(t, err)
			audit = h.machine.State.NextAuditSequenceID

			_, err = h.admission.Admit(ctx, request)
			require.ErrorAs(t, err, &replay)
			require.Equal(t, audit, h.machine.State.NextAuditSequenceID)

			result, err := h.admission.Admit(ctx, numscriptReplayBatch("metadata-corrected", stateReadInline(tc.script)))
			require.NoError(t, err)
			require.Len(t, result.Logs, 1)
			require.Equal(t, audit+1, h.machine.State.NextAuditSequenceID)
		})
	}
}

func TestAdmitNumscriptSavePreservesDebt(t *testing.T) {
	t.Parallel()

	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())
	debt := stateReadInline(`send [USD/2 80] (source = @alice allowing unbounded overdraft destination = @other)`)
	_, err := h.admission.Admit(ctx, numscriptReplayBatch("", debt))
	require.NoError(t, err)

	script := stateReadInline(`save [USD/2 0] from @alice
send [USD/2 30] (source = @alice allowing overdraft up to [USD/2 100] destination = @bob)`)
	request := numscriptReplayBatch("overdraft", script)
	audit, sequence := h.machine.State.NextAuditSequenceID, h.machine.State.NextSequenceID
	result, err := h.admission.Admit(ctx, request)
	var failure *domain.ErrInsufficientFunds
	require.ErrorAs(t, err, &failure)
	require.Nil(t, result)
	require.Equal(t, audit+1, h.machine.State.NextAuditSequenceID)
	require.Equal(t, sequence, h.machine.State.NextSequenceID)

	credit := stateReadInline(`send [USD/2 10] (source = @world destination = @alice)`)
	_, err = h.admission.Admit(ctx, numscriptReplayBatch("", credit))
	require.NoError(t, err)
	audit, sequence = h.machine.State.NextAuditSequenceID, h.machine.State.NextSequenceID

	_, err = h.admission.Admit(ctx, request)
	var replay *domain.ReplayedFailure
	require.ErrorAs(t, err, &replay)
	require.Equal(t, domain.FailureFactsOf(failure), domain.FailureFactsOf(replay))
	require.Equal(t, audit, h.machine.State.NextAuditSequenceID)
	require.Equal(t, sequence, h.machine.State.NextSequenceID)

	result, err = h.admission.Admit(ctx, numscriptReplayBatch("within-headroom", script))
	require.NoError(t, err)
	require.Len(t, result.Logs, 1)
	postings := result.Logs[0].GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction().GetPostings()
	require.Len(t, postings, 1)
	require.Equal(t, "alice", postings[0].GetSource())
	require.Equal(t, "bob", postings[0].GetDestination())
	require.Equal(t, uint64(30), postings[0].GetAmount().ToBigInt().Uint64())
}

func TestAdmitNumscriptColorWithoutFeaturePragma(t *testing.T) {
	t.Parallel()

	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())
	script := stateReadInline(`send [USD/2 1] (source = @world \ "PROMO" destination = @merchant)`)
	result, err := h.admission.Admit(ctx, numscriptReplayBatch("", script))
	require.NoError(t, err)
	require.Len(t, result.Logs, 1)
	postings := result.Logs[0].GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction().GetPostings()
	require.Len(t, postings, 1)
	require.Equal(t, "PROMO", postings[0].GetColor())
}

// A keyed batch with invalid inline scaling is rejected before planning reads.
func TestAdmitInlineScalingRejectedBeforeStateRead(t *testing.T) {
	t.Parallel()
	for name, first := range map[string]*servicepb.Request{
		"missing script": numscriptReplayReference("missing", "1.0.0"),
		"unfunded":       skipReplayCreate("", false, skipReplayPosting("unfunded", "alice")),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newMetadataReplayHarness(t)
			ctx := attributedTestContext(context.Background())
			request := numscriptReplayBatch("key", first, stateReadInline(scalingAfterMetadataScript))

			audit, proposals := h.machine.State.NextAuditSequenceID, len(h.proposals)
			_, err := h.admission.Admit(ctx, request)
			require.ErrorIs(t, err, domain.ErrNumscriptScalingUnsupported)
			require.Len(t, h.proposals, proposals)
			require.Equal(t, audit, h.machine.State.NextAuditSequenceID)

			_, err = h.admission.Admit(ctx, stateReadSetDestination())
			require.NoError(t, err)

			audit, proposals = h.machine.State.NextAuditSequenceID, len(h.proposals)
			_, err = h.admission.Admit(ctx, request)
			require.ErrorIs(t, err, domain.ErrNumscriptScalingUnsupported)
			require.Len(t, h.proposals, proposals)
			require.Equal(t, audit, h.machine.State.NextAuditSequenceID)

			valid := skipReplayCreate("", false, skipReplayPosting("world", "alice"))
			_, err = h.admission.Admit(ctx, numscriptReplayBatch("key", valid))
			require.NoError(t, err)
		})
	}
}

// A compiler capacity limit rejects a keyed inline script before the VM reads
// metadata, even if an earlier order would fail at apply.
func TestAdmitInlineCapacityRejectedBeforeStateRead(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(context.Background())
	request := numscriptReplayBatch("key", skipReplayCreate("", false, skipReplayPosting("unfunded", "alice")), stateReadInline(compileAfterMetadataScript()))

	audit, proposals := h.machine.State.NextAuditSequenceID, len(h.proposals)
	_, err := h.admission.Admit(ctx, request)
	var failure domain.Describable
	require.ErrorAs(t, err, &failure)
	require.Equal(t, domain.ErrReasonNumscriptCompileError, failure.Reason())
	require.ErrorContains(t, err, "register bank overflow")
	require.Len(t, h.proposals, proposals)
	require.Equal(t, audit, h.machine.State.NextAuditSequenceID)

	_, err = h.admission.Admit(ctx, stateReadSetDestination())
	require.NoError(t, err)

	audit, proposals = h.machine.State.NextAuditSequenceID, len(h.proposals)
	_, err = h.admission.Admit(ctx, request)
	require.ErrorAs(t, err, &failure)
	require.Equal(t, domain.ErrReasonNumscriptCompileError, failure.Reason())
	require.ErrorContains(t, err, "register bank overflow")
	require.Len(t, h.proposals, proposals)
	require.Equal(t, audit, h.machine.State.NextAuditSequenceID)

	valid := skipReplayCreate("", false, skipReplayPosting("world", "alice"))
	_, err = h.admission.Admit(ctx, numscriptReplayBatch("key", valid))
	require.NoError(t, err)
}

// TestAdmitKeyedFailureBeforeStateReadIsAdmissions pins the boundary: a keyed
// inline script that fails without reading a balance or metadata value depends
// on no state, so admission answers it without proposing. Under force a
// balance is not read.
func TestAdmitKeyedFailureBeforeStateReadIsAdmissions(t *testing.T) {
	t.Parallel()
	forced := skipReplayUnplannableAfterRead()
	forced.Force = true

	for name, transaction := range map[string]*servicepb.CreateTransactionPayload{
		"no read":      skipReplayUnplannable(),
		"forced read":  forced,
		"scaling only": {Script: &commonpb.Script{Plain: "send [USD/2 100] (\n\tsource = @bank with scaling through @pool\n\tdestination = @alice\n)"}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newMetadataReplayHarness(t)

			_, err := h.admission.Admit(attributedTestContext(context.Background()), numscriptReplayBatch("key", skipReplayCreate("", false, transaction)))
			var failure domain.SerializableError
			require.ErrorAs(t, err, &failure)
			require.Empty(t, h.proposals)
		})
	}
}

// TestAdmitKeyedForcedCompileFailureIsAdmissions covers a failure raised after
// resolution: a forced balance is a read dependency but no state read, so the
// compile failure that follows it is admission's.
func TestAdmitKeyedForcedCompileFailureIsAdmissions(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	transaction := &servicepb.CreateTransactionPayload{Script: &commonpb.Script{Plain: compileAfterBalanceScript()}, Force: true}

	_, err := h.admission.Admit(attributedTestContext(context.Background()), numscriptReplayBatch("key", skipReplayCreate("", false, transaction)))
	var failure *domain.BusinessError
	require.ErrorAs(t, err, &failure)
	require.ErrorContains(t, err, "register bank overflow")
	require.Empty(t, h.proposals)
}
