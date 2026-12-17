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
	transaction := skipReplayPosting("world", "alice")
	transaction.AccountMetadata = map[string]*commonpb.MetadataMap{
		"cfg": {Values: map[string]*commonpb.MetadataValue{"dest": metadataStringValue("alice")}},
	}

	return numscriptReplayBatch("", skipReplayCreate("", false, transaction))
}

// TestAdmitFrozenRefusalSurvivesLaterScriptVerdictChange covers a keyed batch
// whose first order is refused by the FSM while its second order's planning
// stops on a missing metadata value. Once the value exists, planning reaches a
// failure admission would answer itself. The retry must replay the frozen
// refusal.
func TestAdmitFrozenRefusalSurvivesLaterScriptVerdictChange(t *testing.T) {
	t.Parallel()
	for name, script := range map[string]string{
		"scaling": scalingAfterMetadataScript,
		"compile": compileAfterMetadataScript(),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newMetadataReplayHarness(t)
			ctx := attributedTestContext(context.Background())
			request := numscriptReplayBatch("key", numscriptReplayReference("missing", "1.0.0"), stateReadInline(script))

			_, err := h.admission.Admit(ctx, request)
			var notFound *domain.ErrNumscriptNotFound
			require.ErrorAs(t, err, &notFound)

			_, err = h.admission.Admit(ctx, stateReadSetDestination())
			require.NoError(t, err)

			audit, sequence := h.machine.State.NextAuditSequenceID, h.machine.State.NextSequenceID
			_, err = h.admission.Admit(ctx, request)
			var replay *domain.ReplayedFailure
			require.ErrorAs(t, err, &replay)
			require.Equal(t, domain.ErrReasonNumscriptNotFound, replay.Reason())
			require.Equal(t, audit, h.machine.State.NextAuditSequenceID)
			require.Equal(t, sequence, h.machine.State.NextSequenceID)
		})
	}
}

// TestAdmitKeyedFailureAfterStateReadIsDecidedAtApply pins the fresh-request
// side: the FSM re-plans the script to the failure an unkeyed request gets
// from admission, and a classified failure is audited and frozen.
func TestAdmitKeyedFailureAfterStateReadIsDecidedAtApply(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(context.Background())
	_, err := h.admission.Admit(ctx, stateReadSetDestination())
	require.NoError(t, err)

	proposals := len(h.proposals)
	_, err = h.admission.Admit(ctx, numscriptReplayBatch("", stateReadInline(scalingAfterMetadataScript)))
	var want domain.SerializableError
	require.ErrorAs(t, err, &want)
	require.Equal(t, domain.ErrNumscriptScalingUnsupported.Reason(), want.Reason())
	require.Len(t, h.proposals, proposals, "without a key the refusal is admission's")

	request := numscriptReplayBatch("key", stateReadInline(scalingAfterMetadataScript))
	audit, sequence := h.machine.State.NextAuditSequenceID, h.machine.State.NextSequenceID
	_, err = h.admission.Admit(ctx, request)
	var failure domain.SerializableError
	require.ErrorAs(t, err, &failure)
	require.Equal(t, domain.FailureFactsOf(want), domain.FailureFactsOf(failure))
	require.Len(t, h.proposals, proposals+1, "the refusal must be decided at apply")
	require.Equal(t, audit+1, h.machine.State.NextAuditSequenceID)
	require.Equal(t, sequence, h.machine.State.NextSequenceID)

	_, err = h.admission.Admit(ctx, request)
	var replay *domain.ReplayedFailure
	require.ErrorAs(t, err, &replay)
	require.Equal(t, want.Reason(), replay.Reason())
	require.Equal(t, audit+1, h.machine.State.NextAuditSequenceID)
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
