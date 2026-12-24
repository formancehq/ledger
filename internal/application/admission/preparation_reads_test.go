package admission

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/domain/domaintest"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/pkg/actions"
)

func TestPreparationReadJournalApply(t *testing.T) {
	t.Parallel()

	const ledger = "metadata-replay"
	const balanceScript = `vars {
  account $src = meta(@config, "payout_account")
  monetary $first = balance($src, USD/2)
  monetary $second = balance($src, USD/2)
}
send $first (source = @world destination = @merchant)
send $second (source = @world destination = @merchant)`

	const destinationScript = `vars { account $dest = meta(@config, "payout_account") }
send [USD/2 50] (source = @world destination = $dest)`

	for _, changedInput := range []string{"library pointer", "script metadata", "posting destination"} {
		t.Run(changedInput, func(t *testing.T) {
			t.Parallel()
			script := balanceScript
			if changedInput == "posting destination" {
				script = destinationScript
			}
			h := newMetadataReplayHarness(t)
			ctx := attributedTestContext(t.Context())
			apply := func(action *servicepb.LedgerAction) *servicepb.Request {
				return &servicepb.Request{Type: &servicepb.Request_Apply{
					Apply: &servicepb.LedgerApplyRequest{Ledger: ledger, Action: action},
				}}
			}
			deposit := func(account string, amount uint64) *servicepb.Request {
				return apply(&servicepb.LedgerAction{Data: &servicepb.LedgerAction_CreateTransaction{
					CreateTransaction: &servicepb.CreateTransactionPayload{Postings: []*commonpb.Posting{{
						Source: "world", Destination: account, Asset: "USD/2", Amount: commonpb.NewUint256FromUint64(amount),
					}}},
				}})
			}
			save := &servicepb.Request{Type: &servicepb.Request_SaveNumscript{
				SaveNumscript: &servicepb.SaveNumscriptRequest{Ledger: ledger, Name: "payout", Content: script, Version: "1.0.0"},
			}}
			setMetadata := apply(&servicepb.LedgerAction{Data: &servicepb.LedgerAction_AddMetadata{
				AddMetadata: &commonpb.SaveMetadataCommand{
					Target:   &commonpb.Target{Target: &commonpb.Target_Account{Account: &commonpb.TargetAccount{Addr: "config"}}},
					Metadata: map[string]*commonpb.MetadataValue{"payout_account": commonpb.NewStringValue("treasury")},
				},
			}})
			_, err := h.admission.Admit(ctx, servicepb.UnsignedApplyRequest("", deposit("treasury", 100), deposit("reserve", 200), setMetadata, save))
			require.NoError(t, err)

			execute := apply(&servicepb.LedgerAction{Data: &servicepb.LedgerAction_ExecuteNumscript{
				ExecuteNumscript: &servicepb.ExecuteNumscriptPayload{
					ScriptReference: &servicepb.ScriptReference{Name: "payout", Version: "latest"},
				},
			}})
			original := servicepb.UnsignedApplyRequest("original", execute)
			_, err = h.admission.Admit(ctx, original)
			require.NoError(t, err)
			journaled := h.proposals[len(h.proposals)-1]
			require.Empty(t, journaled.GetRequiredCapabilities())
			require.NotNil(t, journaled.GetBatch().GetOrders()[0].GetTechnical().GetPreparationReadJournal())

			audit := h.machine.State.NextAuditSequenceID
			replayed, err := h.admission.Admit(ctx, original)
			require.NoError(t, err)
			require.True(t, replayed.Replayed)
			require.Equal(t, audit, h.machine.State.NextAuditSequenceID)

			req := servicepb.UnsignedApplyRequest("changed-input", execute)
			sequence := h.machine.State.NextAuditSequenceID
			h.beforeApply = func(_ *raftcmdpb.Proposal) {
				h.beforeApply = nil
				if changedInput != "library pointer" {
					moveJournalTestPayoutAccount(t, h)

					return
				}
				batch := h.admission.store.OpenWriteSession()
				gen := byte(h.machine.Registry.Cache.CurrentGeneration())
				versionKey := domain.NumscriptVersionKey{LedgerName: ledger, Name: "payout"}
				contentKey := domain.NumscriptEntryKey{LedgerName: ledger, Name: "payout", Version: "2.0.0"}
				_, _, putErr := h.machine.Registry.NumscriptContents.PutWithCache(batch, gen, contentKey.Bytes(),
					&commonpb.NumscriptInfo{Name: "payout", Version: "2.0.0", Content: script})
				require.NoError(t, putErr)
				_, _, putErr = h.machine.Registry.NumscriptVersions.PutWithCache(batch, gen, versionKey.Bytes(), &commonpb.NumscriptVersionValue{Version: "2.0.0"})
				require.NoError(t, putErr)
				require.NoError(t, batch.Commit())
			}

			before := len(h.proposals)
			_, err = h.admission.Admit(ctx, req)
			require.ErrorIs(t, err, domain.ErrStaleInputsResolution)
			require.Equal(t, sequence, h.machine.State.NextAuditSequenceID)
			proposal := h.proposals[before]
			require.Empty(t, proposal.GetRequiredCapabilities())
			reads := handlerReads(proposal.GetBatch().GetOrders()[0])
			expectedReads := 4 // selector and VM reads
			if changedInput == "posting destination" {
				expectedReads = 3 // selector and metadata read
			}
			require.Len(t, reads, expectedReads)

			result, err := h.admission.Admit(ctx, req)
			require.NoError(t, err)
			require.Len(t, h.proposals, before+2)
			require.Equal(t, sequence+1, h.machine.State.NextAuditSequenceID)
			require.Len(t, result.Logs, 1)
			postings := result.Logs[0].GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction().GetPostings()
			wantCount, wantAmount, wantDestination := 2, uint64(100), "merchant"
			switch changedInput {
			case "script metadata":
				wantAmount = 200
			case "posting destination":
				wantCount, wantAmount, wantDestination = 1, 50, "reserve"
			}
			require.Len(t, postings, wantCount)
			for _, posting := range postings {
				require.Equal(t, wantDestination, posting.GetDestination())
				require.Equal(t, wantAmount, posting.GetAmount().ToBigInt().Uint64())
			}
			successful := h.proposals[before+1]
			success := handlerReads(successful.GetBatch().GetOrders()[0])
			require.Len(t, success, len(reads))
			if changedInput == "library pointer" {
				require.NotEqual(t, reads[0], success[0])
			} else {
				for i := range 2 {
					oldPosition, ok := raftcmdpb.PreparationReadIndex(reads[i])
					require.True(t, ok)
					newPosition, ok := raftcmdpb.PreparationReadIndex(success[i])
					require.True(t, ok)
					oldEntry := proposal.GetExecutionPlan().GetAttributes()[oldPosition]
					newEntry := successful.GetExecutionPlan().GetAttributes()[newPosition]
					require.Equal(t, oldEntry.GetAttrCode(), newEntry.GetAttrCode())
					require.True(t, oldEntry.GetId().EqualVT(newEntry.GetId()))
					require.Equal(t, reads[i][len(reads[i])-8:], success[i][len(success[i])-8:])
				}
				require.NotEqual(t, reads[2][len(reads[2])-8:], success[2][len(success[2])-8:])
			}

			// A mismatched journal is rejected only if processing reaches the read.
			malformed := successful.CloneVT()
			malformed.PredictedIndex = 0
			order := malformed.GetBatch().GetOrders()[0]
			handlerReads(order)[0] = nil
			replay := h.apply(malformed)
			require.NoError(t, replay.Error)
			require.True(t, replay.Replayed)
			malformed.Idempotency = nil
			require.ErrorContains(t, h.apply(malformed).Error, "preparation journal read 2: invalid entry length")
			missing := successful.CloneVT()
			missing.PredictedIndex = 0
			removePreparationTrace(missing)
			replay = h.apply(missing)
			require.NoError(t, replay.Error)
			require.True(t, replay.Replayed)
			missing.Idempotency = nil
			require.ErrorContains(t, h.apply(missing).Error, "scripted order carries no preparation journal")
			require.Equal(t, sequence+1, h.machine.State.NextAuditSequenceID)

			referenced := execute.CloneVT()
			referenced.GetApply().GetAction().GetExecuteNumscript().Reference = "already-applied"
			_, err = h.admission.Admit(ctx, servicepb.UnsignedApplyRequest("", referenced))
			require.NoError(t, err)
			skipProposal := h.proposals[len(h.proposals)-1].CloneVT()
			skipProposal.PredictedIndex = 0
			skipOrder := skipProposal.GetBatch().GetOrders()[0]
			handlerReads(skipOrder)[0] = nil
			skipOrder.GetLedgerScoped().GetApply().SkippableReasons = []commonpb.ErrorReason{commonpb.ErrorReason_ERROR_REASON_TRANSACTION_REFERENCE_CONFLICT}
			skipped := h.apply(skipProposal)
			require.NoError(t, skipped.Error)
			require.Len(t, skipped.Logs, 1)
			require.NotNil(t, skipped.Logs[0].GetCreatedLog().GetPayload().GetApply().GetLog().GetData().GetOrderSkipped())
			missingOnSkip := skipProposal.CloneVT()
			removePreparationTrace(missingOnSkip)
			skipped = h.apply(missingOnSkip)
			require.NoError(t, skipped.Error)
			require.Len(t, skipped.Logs, 1)
			require.NotNil(t, skipped.Logs[0].GetCreatedLog().GetPayload().GetApply().GetLog().GetData().GetOrderSkipped())

			// A later save must not affect the earlier order's latest selector.
			laterSave := save.CloneVT()
			laterSave.GetSaveNumscript().Version = "3.0.0"
			_, err = h.admission.Admit(ctx, servicepb.UnsignedApplyRequest("", execute, laterSave, execute))
			require.NoError(t, err)
			orders := h.proposals[len(h.proposals)-1].GetBatch().GetOrders()
			require.NotEqual(t, handlerReads(orders[0])[0],
				handlerReads(orders[2])[0])
		})
	}
}

func TestPreparationReadJournalExecutesWithCurrentBalance(t *testing.T) {
	t.Parallel()

	const balanceAmount = `vars { monetary $amount = balance(@alice, USD/2) }
send $amount (source = @world destination = @merchant)`
	const fixedAmount = `send [USD/2 150] (source = @alice destination = @merchant)`

	for _, tc := range []struct {
		name    string
		script  string
		firstOK bool
		want    uint64
	}{
		{name: "amount changes", script: balanceAmount, firstOK: true, want: 200},
		{name: "previously insufficient", script: fixedAmount, want: 150},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			h := newMetadataReplayHarness(t)
			ctx := attributedTestContext(t.Context())
			deposit := metadataReplayRequest("", "deposit")
			_, err := h.admission.Admit(ctx, deposit)
			require.NoError(t, err)

			order := &servicepb.Request{Type: &servicepb.Request_Apply{Apply: &servicepb.LedgerApplyRequest{
				Ledger: "metadata-replay",
				Action: &servicepb.LedgerAction{Data: &servicepb.LedgerAction_CreateTransaction{
					CreateTransaction: &servicepb.CreateTransactionPayload{Script: &commonpb.Script{Plain: tc.script}},
				}},
			}}}
			_, err = h.admission.Admit(ctx, servicepb.UnsignedApplyRequest("", order))
			if tc.firstOK {
				require.NoError(t, err)
			} else {
				require.ErrorAs(t, err, new(*domain.ErrInsufficientFunds))
			}
			require.Len(t, h.proposals, 2)
			planned := h.proposals[1].CloneVT()
			planned.PredictedIndex = 0
			journal := planned.GetBatch().GetOrders()[0].GetTechnical().GetPreparationReadJournal()
			require.Equal(t, raftcmdpb.PreparationReadJournal_READY, journal.GetOutcome())
			require.NotEmpty(t, handlerReads(planned.GetBatch().GetOrders()[0]))

			_, err = h.admission.Admit(ctx, deposit)
			require.NoError(t, err)

			result := h.apply(planned)
			if !tc.firstOK {
				require.ErrorIs(t, result.Error, domain.ErrStaleInputsResolution)
				// The first simulation never produced a posting to @merchant.
				// A fresh admission covers that destination after the deposit.
				_, err := h.admission.Admit(ctx, servicepb.UnsignedApplyRequest("", order))
				require.NoError(t, err)

				return
			}
			require.NoError(t, result.Error)
			require.Len(t, result.Logs, 1)
			postings := result.Logs[0].GetCreatedLog().GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction().GetPostings()
			require.Len(t, postings, 1)
			require.Equal(t, tc.want, postings[0].GetAmount().ToBigInt().Uint64())
		})
	}
}

func TestPreparationReadBudgetCountsReadsInsteadOfRepeatedPostings(t *testing.T) {
	t.Parallel()

	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())
	_, err := h.admission.Admit(ctx, stateReadSetDestination())
	require.NoError(t, err)
	const sends = 8192
	script := stateReadDestination + strings.Repeat("send [USD/2 1] (source = @world destination = $dest)\n", sends)
	result, err := h.admission.Admit(ctx, numscriptReplayBatch("repeated-postings", stateReadInline(script)))
	require.NoError(t, err)
	require.Len(t, result.Logs, 1)
	tx := result.Logs[0].GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction()
	require.Len(t, tx.GetPostings(), sends)
	require.Equal(t, "alice", tx.GetPostings()[sends-1].GetDestination())
	proposal := h.proposals[len(h.proposals)-1]
	journal := proposal.GetBatch().GetOrders()[0].GetTechnical().GetPreparationReadJournal()
	require.Equal(t, raftcmdpb.PreparationReadJournal_READY, journal.GetOutcome())
	require.Len(t, handlerReads(proposal.GetBatch().GetOrders()[0]), 1)
	var volumes int
	for _, attribute := range proposal.GetExecutionPlan().GetAttributes() {
		if attribute.GetAttrCode() == uint32(dal.SubAttrVolume) {
			volumes++
		}
	}
	require.Equal(t, 2, volumes)
}

func TestPreparationReadJournalRetriesUncoveredOneofFallback(t *testing.T) {
	t.Parallel()

	const oneofScript = `send [USD/2 50] (
  source = oneof {
    @alice
    @reserve
  }
  destination = @merchant
)`

	for _, tc := range []struct {
		name        string
		reserveRead string
	}{
		{name: "covered fallback", reserveRead: "vars { monetary $covered = balance(@reserve, USD/2) }\n"},
		{name: "uncovered fallback"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			h := newMetadataReplayHarness(t)
			ctx := attributedTestContext(t.Context())
			fund := numscriptReplayBatch("",
				skipReplayCreate("", false, skipReplayPosting("world", "alice")),
				skipReplayCreate("", false, skipReplayPosting("world", "reserve")),
			)
			_, err := h.admission.Admit(ctx, fund)
			require.NoError(t, err)

			type admissionResult struct {
				result *domain.ApplyResult
				err    error
			}
			h.pendingApplies = make(chan func(), 2)
			queue := func(req *servicepb.ApplyRequest) (<-chan admissionResult, func()) {
				done := make(chan admissionResult, 1)
				go func() {
					result, err := h.admission.Admit(ctx, req)
					done <- admissionResult{result: result, err: err}
				}()

				return done, nextPendingApply(t, h, done)
			}

			// Prepare both proposals before applying the debit. Admission still
			// sees Alice funded, but the committed debit makes the VM use reserve.
			drain := numscriptReplayBatch("", skipReplayCreate("", false, skipReplayPosting("alice", "other")))
			drainDone, applyDrain := queue(drain)
			request := numscriptReplayBatch("fallback", stateReadInline("#![feature(\"experimental-oneof\")]\n"+tc.reserveRead+oneofScript))
			done, applyScript := queue(request)
			applyDrain()
			require.NoError(t, (<-drainDone).err)
			audit, sequence := h.machine.State.NextAuditSequenceID, h.machine.State.NextSequenceID
			applyScript()
			first := <-done
			h.pendingApplies = nil

			proposals := len(h.proposals)
			if tc.reserveRead == "" {
				require.ErrorIs(t, first.err, domain.ErrStaleInputsResolution)
				require.Equal(t, audit, h.machine.State.NextAuditSequenceID)
				require.Equal(t, sequence, h.machine.State.NextSequenceID)
				first.result, first.err = h.admission.Admit(ctx, request)
				require.Len(t, h.proposals, proposals+1)
			}
			require.NoError(t, first.err)
			require.False(t, first.result.Replayed)
			require.Len(t, first.result.Logs, 1)
			postings := first.result.Logs[0].GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction().GetPostings()
			require.Len(t, postings, 1)
			require.Equal(t, "reserve", postings[0].GetSource())
			require.Equal(t, "merchant", postings[0].GetDestination())
			require.Equal(t, uint64(50), postings[0].GetAmount().ToBigInt().Uint64())
			require.Equal(t, audit+1, h.machine.State.NextAuditSequenceID)
			require.Equal(t, sequence+1, h.machine.State.NextSequenceID)

			replay, err := h.admission.Admit(ctx, request)
			require.NoError(t, err)
			require.True(t, replay.Replayed)
			require.Equal(t, audit+1, h.machine.State.NextAuditSequenceID)
			require.Equal(t, sequence+1, h.machine.State.NextSequenceID)
		})
	}
}

func TestAdmitRejectsUnsupportedFeaturesInInlineAndSavedScripts(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		script string
		want   domain.Describable
	}{
		"unused scoped fallback": {
			script: `#![feature("experimental-oneof", "experimental-scoped-function", "experimental-mid-script-function-call")]
send [USD/2 50] (
  source = oneof {
    @alice
    scoped(@reserve, "escrow")
  }
  destination = @merchant
)`,
			want: domain.ErrScopedBalanceUnsupported,
		},
		"scaling": {
			script: `#![feature("experimental-asset-scaling")]
send [USD/2 50] (source = @alice with scaling through @pool destination = @merchant)`,
			want: domain.ErrNumscriptScalingUnsupported,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newMetadataReplayHarness(t)
			ctx := attributedTestContext(t.Context())
			_, err := h.admission.Admit(ctx, metadataReplayRequest("", "deposit"))
			require.NoError(t, err)
			_, err = h.admission.Admit(ctx, numscriptReplayBatch("", numscriptReplaySave("payment", "1.0.0")))
			require.NoError(t, err)

			proposals, audit := len(h.proposals), h.machine.State.NextAuditSequenceID
			inline := stateReadInline(tc.script)
			_, err = h.admission.Admit(ctx, numscriptReplayBatch("inline", inline))
			require.ErrorIs(t, err, tc.want)
			save := numscriptReplaySaveContent("payment", "2.0.0", tc.script)
			_, err = h.admission.Admit(ctx, numscriptReplayBatch("save", save))
			require.ErrorIs(t, err, tc.want)
			require.Len(t, h.proposals, proposals)
			require.Equal(t, audit, h.machine.State.NextAuditSequenceID)

			_, err = h.admission.Admit(ctx, numscriptReplayBatch("", numscriptReplayReference("payment", "latest")))
			require.NoError(t, err, "the rejected save must not advance latest")
			_, err = h.admission.Admit(ctx, numscriptReplayBatch("save", numscriptReplaySave("payment", "2.0.0")))
			require.NoError(t, err, "a corrected save can reuse the key and version")
		})
	}
}

func TestPreparationReadJournalPreservesDeferredReferenceVerdicts(t *testing.T) {
	t.Parallel()

	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())

	request := numscriptReplayBatch("frozen", numscriptReplayReference("ns", "latest"))
	_, err := h.admission.Admit(ctx, request)
	var missing *domain.ErrNumscriptNotFound
	require.ErrorAs(t, err, &missing)
	absent := h.proposals[0]
	require.Empty(t, absent.GetRequiredCapabilities())
	require.Len(t, handlerReads(absent.GetBatch().GetOrders()[0]), 1)

	_, err = h.admission.Admit(ctx, numscriptReplayBatch("", numscriptReplaySaveContent("ns", "1.0.0",
		"vars { account $dest }\nsend [USD/2 100] (source = @world destination = $dest)")))
	require.NoError(t, err)

	audit := h.machine.State.NextAuditSequenceID
	_, err = h.admission.Admit(ctx, request)
	var replay *domain.ReplayedFailure
	require.ErrorAs(t, err, &replay)
	require.Equal(t, domain.ErrReasonNumscriptNotFound, replay.Reason())
	require.Equal(t, audit, h.machine.State.NextAuditSequenceID)

	request.GetUnsigned().IdempotencyKey = "fresh"
	_, err = h.admission.Admit(ctx, request)
	var failure domain.SerializableError
	require.ErrorAs(t, err, &failure)
	require.NotEqual(t, domain.ErrReasonNumscriptNotFound, failure.Reason())
	require.Equal(t, audit+1, h.machine.State.NextAuditSequenceID)
	order := lastProposedOrder(t, h)
	require.Equal(t, raftcmdpb.PreparationReadJournal_VERIFY_PREPARATION_FAILURE, order.GetTechnical().GetPreparationReadJournal().GetOutcome())
	require.Len(t, handlerReads(order), 2)
}

func TestPreparationReadJournalRejectsChangedDeferredSelector(t *testing.T) {
	t.Parallel()

	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())
	_, err := h.admission.Admit(ctx, numscriptReplayBatch("", numscriptReplaySaveContent("ns", "1.0.0",
		"vars { account $dest }\nsend [USD/2 100] (source = @world destination = $dest)")))
	require.NoError(t, err)

	h.pendingApplies = make(chan func(), 2)
	saveDone := make(chan error, 1)
	go func() {
		_, err := h.admission.Admit(ctx, numscriptReplayBatch("", numscriptReplaySave("ns", "2.0.0")))
		saveDone <- err
	}()
	applySave := <-h.pendingApplies

	request := numscriptReplayBatch("deferred", numscriptReplayReference("ns", "latest"))
	referenceDone := make(chan error, 1)
	go func() {
		_, err := h.admission.Admit(ctx, request)
		referenceDone <- err
	}()
	applyReference := <-h.pendingApplies

	order := h.proposals[len(h.proposals)-1].GetBatch().GetOrders()[0]
	require.Equal(t, raftcmdpb.PreparationReadJournal_VERIFY_PREPARATION_FAILURE, order.GetTechnical().GetPreparationReadJournal().GetOutcome())
	require.Len(t, handlerReads(order), 2)
	applySave()
	require.NoError(t, <-saveDone)
	audit := h.machine.State.NextAuditSequenceID
	applyReference()
	require.ErrorIs(t, <-referenceDone, domain.ErrStaleInputsResolution)
	require.Equal(t, audit, h.machine.State.NextAuditSequenceID)

	h.pendingApplies = nil
	result, err := h.admission.Admit(ctx, request)
	require.NoError(t, err)
	require.False(t, result.Replayed)
	require.Len(t, result.Logs, 1)
}

func TestSkipPredictionChangeUsesActualCoverage(t *testing.T) {
	t.Parallel()

	const oneofScript = `send [USD/2 50] (
		source = oneof {
			@alice
			@reserve
		}
		destination = @merchant
	)`

	for _, tc := range []struct {
		name        string
		reserveRead string
	}{
		{name: "covered fallback", reserveRead: "vars { monetary $covered = balance(@reserve, USD/2) }\n"},
		{name: "uncovered fallback"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			h := newMetadataReplayHarness(t)
			ctx := attributedTestContext(t.Context())
			_, err := h.admission.Admit(ctx, numscriptReplayBatch("",
				skipReplayCreate("", false, skipReplayPosting("world", "reserve")),
			))
			require.NoError(t, err)

			type admissionResult struct {
				result *domain.ApplyResult
				err    error
			}
			h.pendingApplies = make(chan func(), 2)
			queue := func(req *servicepb.ApplyRequest) (<-chan admissionResult, func()) {
				done := make(chan admissionResult, 1)
				go func() {
					result, err := h.admission.Admit(ctx, req)
					done <- admissionResult{result: result, err: err}
				}()

				return done, nextPendingApply(t, h, done)
			}

			// While the reference is still absent in storage, admission folds
			// the candidate credit to Alice into the follow-up script's view.
			const reference = "claimed-before-apply"
			claim, applyClaim := queue(numscriptReplayBatch("",
				skipReplayCreate(reference, false, skipReplayPosting("world", "other")),
			))
			request := numscriptReplayBatch("skip-prediction",
				skipReplayCreate(reference, true, skipReplayPosting("world", "alice")),
				stateReadInline("#![feature(\"experimental-oneof\")]\n"+tc.reserveRead+oneofScript),
			)
			done, apply := queue(request)
			orders := h.proposals[len(h.proposals)-1].GetBatch().GetOrders()
			require.Len(t, orders, 2)
			require.Len(t, handlerReads(orders[0]), 6)
			require.NotEmpty(t, handlerReads(orders[1]))

			applyClaim()
			require.NoError(t, (<-claim).err)
			audit, sequence := h.machine.State.NextAuditSequenceID, h.machine.State.NextSequenceID
			apply()
			first := <-done
			h.pendingApplies = nil

			if tc.reserveRead == "" {
				require.ErrorIs(t, first.err, domain.ErrStaleInputsResolution)
				require.Equal(t, audit, h.machine.State.NextAuditSequenceID)
				require.Equal(t, sequence, h.machine.State.NextSequenceID)
				first.result, first.err = h.admission.Admit(ctx, request)
			}
			require.NoError(t, first.err)
			require.False(t, first.result.Replayed)
			require.Len(t, first.result.Logs, 2)
			skip := first.result.Logs[0].GetPayload().GetApply().GetLog().GetData().GetOrderSkipped()
			require.NotNil(t, skip.GetDetails().GetTransactionReferenceConflict())
			postings := first.result.Logs[1].GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction().GetPostings()
			require.Len(t, postings, 1)
			require.Equal(t, "reserve", postings[0].GetSource())
			require.Equal(t, "merchant", postings[0].GetDestination())
			require.Equal(t, uint64(50), postings[0].GetAmount().ToBigInt().Uint64())
			require.Equal(t, audit+1, h.machine.State.NextAuditSequenceID)
			require.Equal(t, sequence+2, h.machine.State.NextSequenceID)

			replay, err := h.admission.Admit(ctx, request)
			require.NoError(t, err)
			require.True(t, replay.Replayed)
			require.Equal(t, audit+1, h.machine.State.NextAuditSequenceID)
			require.Equal(t, sequence+2, h.machine.State.NextSequenceID)
		})
	}
}

func TestExplicitPostingEffectsFeedLaterNumscript(t *testing.T) {
	t.Parallel()

	const ledger = "metadata-replay"
	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())
	postings := []*commonpb.Posting{
		{Source: "world", Destination: "alice", Asset: "USD/2", Amount: commonpb.NewUint256FromUint64(100)},
		{Source: "world", Destination: "alice", Asset: "USD/2", Color: "RED", Amount: commonpb.NewUint256FromUint64(200)},
		{Source: "alice", Destination: "alice", Asset: "USD/2", Amount: commonpb.NewUint256FromUint64(30)},
	}
	create := skipReplayCreate("", false, &servicepb.CreateTransactionPayload{Postings: postings})
	script := stateReadInline(`vars { monetary $available = balance(@alice, USD/2) }
send $available (source = @alice destination = @merchant)`)

	result, err := h.admission.Admit(ctx, numscriptReplayBatch("", create, script))
	require.NoError(t, err)
	require.Len(t, result.Logs, 2)
	proposal := h.proposals[len(h.proposals)-1]
	orders := proposal.GetBatch().GetOrders()
	require.Len(t, orders, 2)
	journal := verifyHandlerReads(proposal, orders[1])
	require.NoError(t, domaintest.ObservePreparationAttribute(journal, dal.SubAttrVolume, domain.NewVolumeKey(ledger, "alice", "USD/2", ""), "100", true))

	created := result.Logs[1].GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction()
	require.Len(t, created.GetPostings(), 1)
	require.Equal(t, "alice", created.GetPostings()[0].GetSource())
	require.Equal(t, "merchant", created.GetPostings()[0].GetDestination())
	require.EqualValues(t, 100, created.GetPostings()[0].GetAmount().GetV0())

	for _, tc := range []struct {
		account       string
		color         string
		input, output uint64
	}{
		{account: "alice", input: 130, output: 130},
		{account: "alice", color: "RED", input: 200},
		{account: "merchant", input: 100},
	} {
		key := domain.NewVolumeKey(ledger, tc.account, "USD/2", tc.color)
		volume, err := h.admission.attrs.Volume.Get(h.admission.store, key.Bytes())
		require.NoError(t, err)
		require.NotNil(t, volume, "volume for %s/%s", tc.account, tc.color)
		require.Equal(t, tc.input, volume.GetInput().GetV0())
		require.Equal(t, tc.output, volume.GetOutput().GetV0())
	}
}

func TestRevertPostingEffectsFeedLaterNumscript(t *testing.T) {
	t.Parallel()

	const ledger = "metadata-replay"
	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())
	posting := func(source, destination, color string, amount uint64) *commonpb.Posting {
		return &commonpb.Posting{
			Source: source, Destination: destination, Asset: "USD/2", Color: color,
			Amount: commonpb.NewUint256FromUint64(amount),
		}
	}
	original := []*commonpb.Posting{
		posting("world", "alice", "RED", 75),
		posting("alice", "bob", "RED", 75),
		posting("world", "alice", "", 100),
		posting("alice", "bob", "", 100),
	}
	created, err := h.admission.Admit(ctx, numscriptReplayBatch("",
		skipReplayCreate("", false, &servicepb.CreateTransactionPayload{Postings: []*commonpb.Posting{posting("world", "bob", "", 30)}}),
		skipReplayCreate("", false, &servicepb.CreateTransactionPayload{Postings: original}),
	))
	require.NoError(t, err)
	require.Len(t, created.Logs, 2)
	target := created.Logs[1].GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction()
	require.NotZero(t, target.GetId())

	revert := &servicepb.Request{Type: &servicepb.Request_Apply{Apply: &servicepb.LedgerApplyRequest{
		Ledger: ledger,
		Action: &servicepb.LedgerAction{Data: &servicepb.LedgerAction_RevertTransaction{
			RevertTransaction: &servicepb.RevertTransactionPayload{TransactionId: target.GetId()},
		}},
	}}}
	script := stateReadInline(`vars { monetary $available = balance(@bob, USD/2) }
send $available (source = @bob destination = @merchant)`)
	result, err := h.admission.Admit(ctx, numscriptReplayBatch("", revert, script))
	require.NoError(t, err)
	require.Len(t, result.Logs, 2)

	proposal := h.proposals[len(h.proposals)-1]
	batch := proposal.GetBatch().GetOrders()
	require.Len(t, batch, 2)
	targetReads := verifyHandlerReads(proposal, batch[0])
	targetKey := domain.TransactionKey{LedgerName: ledger, ID: target.GetId()}
	require.NoError(t, domaintest.ObservePreparationAttribute(targetReads, dal.SubAttrTransaction, targetKey, "", true))

	reverted := result.Logs[0].GetPayload().GetApply().GetLog().GetData().GetRevertedTransaction().GetRevertTransaction()
	want := []*commonpb.Posting{
		posting("bob", "alice", "", 100),
		posting("alice", "world", "", 100),
		posting("bob", "alice", "RED", 75),
		posting("alice", "world", "RED", 75),
	}
	require.Len(t, reverted.GetPostings(), len(want))
	for i, expected := range want {
		require.True(t, expected.EqualVT(reverted.GetPostings()[i]), "revert posting %d", i)
	}

	var postCommit []domain.VolumeKey
	seen := map[domain.VolumeKey]bool{}
	for _, posting := range want {
		effect := domain.ProjectPosting(ledger, posting, nil)
		for _, action := range []raftcmdpb.AttributeCall{raftcmdpb.AttributeGet, raftcmdpb.AttributePut} {
			for _, key := range []domain.VolumeKey{effect.Debit, effect.Credit} {
				require.NoError(t, targetReads.AttributeCall(action, dal.SubAttrVolume, key))
				if !seen[key] {
					seen[key] = true
					postCommit = append(postCommit, key)
				}
			}
		}
	}
	for _, key := range postCommit {
		require.NoError(t, targetReads.AttributeCall(raftcmdpb.AttributeGet, dal.SubAttrVolume, key))
	}
	require.NoError(t, targetReads.Complete())

	scriptReads := verifyHandlerReads(proposal, batch[1])
	bobKey := domain.NewVolumeKey(ledger, "bob", "USD/2", "")
	require.NoError(t, domaintest.ObservePreparationAttribute(scriptReads, dal.SubAttrVolume, bobKey, "30", true))
	later := result.Logs[1].GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction()
	require.Len(t, later.GetPostings(), 1)
	require.True(t, posting("bob", "merchant", "", 30).EqualVT(later.GetPostings()[0]))

	redKey := domain.NewVolumeKey(ledger, "bob", "USD/2", "RED")
	volume, err := h.admission.attrs.Volume.Get(h.admission.store, redKey.Bytes())
	require.NoError(t, err)
	require.NotNil(t, volume)
	require.EqualValues(t, 75, volume.GetInput().GetV0())
	require.EqualValues(t, 75, volume.GetOutput().GetV0())
}

func TestReferenceReadParityStopsBeforeScriptPlanning(t *testing.T) {
	t.Parallel()

	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())
	const reference = "intra-batch"
	first := skipReplayCreate(reference, false, skipReplayPosting("world", "alice"))
	scriptedDuplicate := skipReplayExecute(reference, true, skipReplayUnplannableAfterRead())
	postingPayload := skipReplayPosting("world", "discarded")
	postingPayload.AccountMetadata = map[string]*commonpb.MetadataMap{
		"discarded": {Values: map[string]*commonpb.MetadataValue{"marker": commonpb.NewStringValue("unused")}},
	}
	postingsDuplicate := skipReplayCreate(reference, true, postingPayload)
	spend := stateReadInline(`vars { monetary $available = balance(@alice, USD/2) }
send $available (source = @alice destination = @merchant)`)
	result, err := h.admission.Admit(ctx, numscriptReplayBatch("reference-parity", first, scriptedDuplicate, postingsDuplicate, spend))
	require.NoError(t, err)
	require.Len(t, result.Logs, 4)

	proposal := h.proposals[len(h.proposals)-1]
	orders := proposal.GetBatch().GetOrders()
	require.Len(t, orders, 4)
	for i := 1; i <= 2; i++ {
		technical := orders[i].GetTechnical()
		require.Empty(t, handlerReads(orders[i]))

		var scratch []byte
		bits := technical.GetJournal().AccessBits(&scratch, len(proposal.GetExecutionPlan().GetAttributes()))
		for j, attribute := range proposal.GetExecutionPlan().GetAttributes() {
			covered := j/8 < len(bits) && bits[j/8]&(1<<uint(j%8)) != 0
			switch attribute.GetAttrCode() {
			case uint32(dal.SubAttrReference):
				require.True(t, covered)
			case uint32(dal.SubAttrVolume), uint32(dal.SubAttrMetadata), uint32(dal.SubAttrAccountIncarnation):
				require.False(t, covered)
			}
		}

		skip := result.Logs[i].GetPayload().GetApply().GetLog().GetData().GetOrderSkipped()
		require.Equal(t, commonpb.ErrorReason_ERROR_REASON_TRANSACTION_REFERENCE_CONFLICT, skip.GetReason())
	}

	original := result.Logs[0].GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction()
	spending := result.Logs[3].GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction()
	require.Len(t, original.GetPostings(), 1)
	require.Len(t, spending.GetPostings(), 1)
	require.True(t, original.GetPostings()[0].GetAmount().EqualVT(spending.GetPostings()[0].GetAmount()))
}

func TestDeleteMetadataReadParityUsesCurrentPresence(t *testing.T) {
	t.Parallel()

	const ledger = "metadata-replay"
	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())
	target := &commonpb.Target{Target: &commonpb.Target_Account{Account: &commonpb.TargetAccount{Addr: "alice"}}}
	add := &servicepb.Request{Type: &servicepb.Request_Apply{Apply: &servicepb.LedgerApplyRequest{
		Ledger: ledger,
		Action: &servicepb.LedgerAction{Data: &servicepb.LedgerAction_AddMetadata{
			AddMetadata: &commonpb.SaveMetadataCommand{Target: target, Metadata: map[string]*commonpb.MetadataValue{
				"marker": commonpb.NewStringValue("present"),
			}},
		}},
	}}}
	remove := &servicepb.Request{Type: &servicepb.Request_Apply{Apply: &servicepb.LedgerApplyRequest{
		Ledger:           ledger,
		SkippableReasons: []commonpb.ErrorReason{commonpb.ErrorReason_ERROR_REASON_METADATA_NOT_FOUND},
		Action: &servicepb.LedgerAction{Data: &servicepb.LedgerAction_DeleteMetadata{
			DeleteMetadata: &commonpb.DeleteMetadataCommand{Target: target, Key: "marker"},
		}},
	}}}
	h.pendingApplies = make(chan func(), 2)
	addDone := make(chan error, 1)
	go func() {
		_, err := h.admission.Admit(ctx, numscriptReplayBatch("", add))
		addDone <- err
	}()
	applyAdd := nextPendingApply(t, h, addDone)

	type admitResult struct {
		result *domain.ApplyResult
		err    error
	}
	deleteDone := make(chan admitResult, 1)
	go func() {
		result, err := h.admission.Admit(ctx, numscriptReplayBatch("", remove, remove.CloneVT()))
		deleteDone <- admitResult{result, err}
	}()
	applyDelete := nextPendingApply(t, h, deleteDone)
	key := domain.MetadataKey{AccountKey: domain.AccountKey{LedgerName: ledger, Account: "alice"}, Key: "marker"}
	value, err := h.admission.attrs.Metadata.Get(h.admission.store, key.Bytes())
	require.NoError(t, err)
	require.Nil(t, value)

	applyAdd()
	require.NoError(t, <-addDone)
	applyDelete()
	outcome := <-deleteDone
	require.NoError(t, outcome.err)
	require.Len(t, outcome.result.Logs, 2)
	require.NotNil(t, outcome.result.Logs[0].GetPayload().GetApply().GetLog().GetData().GetDeletedMetadata())
	skip := outcome.result.Logs[1].GetPayload().GetApply().GetLog().GetData().GetOrderSkipped()
	require.Equal(t, commonpb.ErrorReason_ERROR_REASON_METADATA_NOT_FOUND, skip.GetReason())
	value, err = h.admission.attrs.Metadata.Get(h.admission.store, key.Bytes())
	require.NoError(t, err)
	require.Nil(t, value)
}

func TestRevertReadParityWithIntraBatchSkip(t *testing.T) {
	t.Parallel()

	const ledger = "metadata-replay"
	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())
	deposit := func(amount uint64) *servicepb.Request {
		return skipReplayCreate("", false, &servicepb.CreateTransactionPayload{Postings: []*commonpb.Posting{{
			Source: "world", Destination: "bob", Asset: "USD/2", Amount: commonpb.NewUint256FromUint64(amount),
		}}})
	}
	created, err := h.admission.Admit(ctx, numscriptReplayBatch("", deposit(30), deposit(100)))
	require.NoError(t, err)
	require.Len(t, created.Logs, 2)
	target := created.Logs[1].GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction().GetId()
	require.NotZero(t, target)

	revert := &servicepb.Request{Type: &servicepb.Request_Apply{Apply: &servicepb.LedgerApplyRequest{
		Ledger: ledger,
		Action: &servicepb.LedgerAction{Data: &servicepb.LedgerAction_RevertTransaction{
			RevertTransaction: &servicepb.RevertTransactionPayload{TransactionId: target},
		}},
	}}}
	repeat := revert.CloneVT()
	repeat.GetApply().SkippableReasons = []commonpb.ErrorReason{commonpb.ErrorReason_ERROR_REASON_TRANSACTION_ALREADY_REVERTED}
	spend := stateReadInline(`vars { monetary $available = balance(@bob, USD/2) }
send $available (source = @bob destination = @merchant)`)
	result, err := h.admission.Admit(ctx, numscriptReplayBatch("", revert, repeat, spend))
	require.NoError(t, err)
	require.Len(t, result.Logs, 3)

	proposal := h.proposals[len(h.proposals)-1]
	orders := proposal.GetBatch().GetOrders()
	require.Len(t, orders, 3)
	key := domain.TransactionKey{LedgerName: ledger, ID: target}
	requireIndexedRead(t, proposal, dal.SubAttrTransaction, key, domaintest.RevertPreparationReads(key, true)[0], handlerReads(orders[0])[0])
	require.Empty(t, handlerReads(orders[1]), "admission must stop before observing TransactionState")
	var scratch []byte
	bits := orders[1].GetTechnical().GetJournal().AccessBits(&scratch, len(proposal.GetExecutionPlan().GetAttributes()))
	for i, attribute := range proposal.GetExecutionPlan().GetAttributes() {
		switch attribute.GetAttrCode() {
		case uint32(dal.SubAttrTransaction), uint32(dal.SubAttrVolume):
			require.True(t, i/8 >= len(bits) || bits[i/8]&(1<<uint(i%8)) == 0,
				"the successful FSM skip must work without target or volume coverage")
		}
	}

	require.NotNil(t, result.Logs[0].GetPayload().GetApply().GetLog().GetData().GetRevertedTransaction())
	skipped := result.Logs[1].GetPayload().GetApply().GetLog().GetData().GetOrderSkipped()
	require.Equal(t, commonpb.ErrorReason_ERROR_REASON_TRANSACTION_ALREADY_REVERTED, skipped.GetReason())
	bob := domain.NewVolumeKey(ledger, "bob", "USD/2", "")
	reads := verifyHandlerReads(proposal, orders[2])
	require.NoError(t, domaintest.ObservePreparationAttribute(reads, dal.SubAttrVolume, bob, "30", true))
	require.NoError(t, reads.Complete())
	spending := result.Logs[2].GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction()
	require.Len(t, spending.GetPostings(), 1)
	require.EqualValues(t, 30, spending.GetPostings()[0].GetAmount().GetV0())

	balance, err := h.admission.attrs.Volume.Get(h.admission.store, bob.Bytes())
	require.NoError(t, err)
	require.EqualValues(t, 130, balance.GetInput().GetV0())
	require.EqualValues(t, 130, balance.GetOutput().GetV0())
}

func TestNumscriptPostingEffectsFeedLaterColoredRead(t *testing.T) {
	t.Parallel()

	const first = `#![feature("experimental-asset-colors")]
send [USD/2 25] (source = @world destination = @wallet)
send [USD/2 100] (source = @world \ "RED" destination = @wallet)`
	const second = `#![feature("experimental-asset-colors")]
send [USD/2 60] (source = @wallet \ "RED" destination = @merchant)`
	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())
	result, err := h.admission.Admit(ctx, numscriptReplayBatch("", stateReadInline(first), stateReadInline(second)))
	require.NoError(t, err)
	require.Len(t, result.Logs, 2)

	proposal := h.proposals[len(h.proposals)-1]
	batch := proposal.GetBatch().GetOrders()
	require.Len(t, batch, 2)
	journal := verifyHandlerReads(proposal, batch[1])
	redWallet := domain.NewVolumeKey("metadata-replay", "wallet", "USD/2", "RED")
	require.NoError(t, domaintest.ObservePreparationAttribute(journal, dal.SubAttrVolume, redWallet, "100", true))

	tx := result.Logs[1].GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction()
	require.Len(t, tx.GetPostings(), 1)
	require.Equal(t, "RED", tx.GetPostings()[0].GetColor())
	require.EqualValues(t, 60, tx.GetPostings()[0].GetAmount().GetV0())

	for _, tc := range []struct {
		account, color string
		input, output  uint64
	}{
		{account: "wallet", color: "RED", input: 100, output: 60},
		{account: "wallet", input: 25},
		{account: "merchant", color: "RED", input: 60},
	} {
		key := domain.NewVolumeKey("metadata-replay", tc.account, "USD/2", tc.color)
		volume, err := h.admission.attrs.Volume.Get(h.admission.store, key.Bytes())
		require.NoError(t, err)
		require.NotNil(t, volume, "volume for %s/%s", tc.account, tc.color)
		require.Equal(t, tc.input, volume.GetInput().GetV0())
		require.Equal(t, tc.output, volume.GetOutput().GetV0())
	}
}

func TestMergedAccountMetadataFeedsLaterNumscript(t *testing.T) {
	t.Parallel()

	const metadataScript = `vars { string $generated = meta(@cfg, "dest") }
set_account_meta(@cfg, "dest", $generated)
set_account_meta(@cfg, "script_only", "generated")
set_account_meta(@cfg, "count", "script value")`
	const readScript = `vars { account $dest = meta(@cfg, "dest") }
send [USD/2 50] (source = @world destination = $dest)`

	for _, tc := range []struct {
		name      string
		execute   bool
		withPosts bool
		wantError error
	}{
		{name: "metadata-only execution", execute: true},
		{name: "transaction", withPosts: true},
		{name: "create transaction without postings", wantError: domain.ErrEmptyTransaction},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			h := newMetadataReplayHarness(t)
			ctx := attributedTestContext(t.Context())
			_, err := h.admission.Admit(ctx, stateReadSetMetadata("users:script"))
			require.NoError(t, err)
			ledgerKey := domain.LedgerKey{Name: "metadata-replay"}
			boundary, err := h.admission.attrs.Boundary.Get(h.admission.store, ledgerKey.Bytes())
			require.NoError(t, err)
			require.NotNil(t, boundary)

			caller := &commonpb.MetadataMap{Values: map[string]*commonpb.MetadataValue{
				"dest":        commonpb.NewStringValue("users:caller"),
				"count":       commonpb.NewUintValue(7),
				"caller_only": commonpb.NewStringValue("caller"),
			}}
			original := caller.CloneVT()
			metadata := map[string]*commonpb.MetadataMap{"cfg": caller}
			script := metadataScript
			if tc.withPosts {
				script += "\nsend [USD/2 1] (source = @world destination = @funded)"
			}
			write := skipReplayCreate("", false, &servicepb.CreateTransactionPayload{
				Script:          &commonpb.Script{Plain: script},
				AccountMetadata: metadata,
			})
			if tc.execute {
				write.GetApply().Action = &servicepb.LedgerAction{Data: &servicepb.LedgerAction_ExecuteNumscript{
					ExecuteNumscript: &servicepb.ExecuteNumscriptPayload{
						Script:          &commonpb.Script{Plain: metadataScript},
						AccountMetadata: metadata,
					},
				}}
			}

			const reference = "dependent-transaction"
			read := skipReplayCreate(reference, true, &servicepb.CreateTransactionPayload{Script: &commonpb.Script{Plain: readScript}})
			before := len(h.proposals)
			result, err := h.admission.Admit(ctx, numscriptReplayBatch("", write, read))
			require.Len(t, h.proposals, before+1)
			require.True(t, original.EqualVT(caller))

			proposal := h.proposals[before]
			orders := proposal.GetBatch().GetOrders()
			require.Len(t, orders, 2)
			account := domain.AccountKey{LedgerName: "metadata-replay", Account: "cfg"}
			journal := verifyHandlerReads(proposal, orders[1])
			destKey := domain.MetadataKey{AccountKey: account, Key: "dest"}
			referenceKey := domain.TransactionReferenceKey{LedgerName: account.LedgerName, Reference: reference}
			if tc.wantError != nil {
				require.ErrorIs(t, err, tc.wantError)
				require.NoError(t, domaintest.ObservePreparationAttribute(journal, dal.SubAttrMetadata, destKey, "users:script", true))
				stored, err := h.admission.attrs.Metadata.Get(h.admission.store, destKey.Bytes())
				require.NoError(t, err)
				require.True(t, commonpb.NewStringValue("users:script").EqualVT(stored))

				return
			}

			require.NoError(t, err)
			require.Len(t, result.Logs, 2)
			require.NoError(t, domaintest.ObservePreparationAttribute(journal, dal.SubAttrMetadata, destKey, "users:caller", true))
			tx := result.Logs[1].GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction()
			require.Len(t, tx.GetPostings(), 1)
			require.Equal(t, "users:caller", tx.GetPostings()[0].GetDestination())
			ref, err := h.admission.attrs.References.Get(h.admission.store, referenceKey.Bytes())
			require.NoError(t, err)
			require.NotNil(t, ref)
			require.Equal(t, tx.GetId(), ref.GetTransactionId())

			log := result.Logs[0].GetPayload().GetApply().GetLog().GetData()
			if tc.withPosts {
				require.NotNil(t, log.GetCreatedTransaction())
			} else {
				require.NotNil(t, log.GetAccountMetadataUpdated())
				require.Equal(t, boundary.GetNextTransactionId(), tx.GetId(), "metadata-only execution leaves the next transaction ID available")
			}
			for key, expected := range map[string]*commonpb.MetadataValue{
				"dest":        commonpb.NewStringValue("users:caller"),
				"count":       commonpb.NewUintValue(7),
				"caller_only": commonpb.NewStringValue("caller"),
				"script_only": commonpb.NewStringValue("generated"),
			} {
				stored, err := h.admission.attrs.Metadata.Get(h.admission.store, (domain.MetadataKey{AccountKey: account, Key: key}).Bytes())
				require.NoError(t, err)
				require.True(t, expected.EqualVT(stored), "metadata %s", key)
			}
		})
	}
}

func TestUnkeyedLibraryCompileFailureFollowsLedgerPrerequisites(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())
	_, err := h.admission.Admit(ctx, numscriptReplayBatch("", numscriptReplaySaveContent("needs-dest", "1.0.0",
		"vars { account $dest }\nsend [USD/2 100] (source = @world destination = $dest)")))
	require.NoError(t, err)

	deleteLedger := &servicepb.Request{Type: &servicepb.Request_DeleteLedger{
		DeleteLedger: &servicepb.DeleteLedgerRequest{Name: numscriptReplayLedger},
	}}
	reference := numscriptReplayReference("needs-dest", "latest")
	audit := h.machine.State.NextAuditSequenceID
	_, err = h.admission.Admit(ctx, numscriptReplayBatch("", deleteLedger, reference))
	var deleted *domain.ErrLedgerDeleted
	require.ErrorAs(t, err, &deleted)
	require.Equal(t, audit+1, h.machine.State.NextAuditSequenceID)
	require.Equal(t, raftcmdpb.PreparationReadJournal_VERIFY_PREPARATION_FAILURE,
		lastProposedOrder(t, h).GetTechnical().GetPreparationReadJournal().GetOutcome())

	// Rollback leaves the ledger live, so a new attempt reaches compilation.
	_, err = h.admission.Admit(ctx, numscriptReplayBatch("", reference))
	var compile *domain.ErrNumscriptExecution
	require.ErrorAs(t, err, &compile)
	require.ErrorContains(t, err, "missing variable: $dest")
	require.Equal(t, audit+2, h.machine.State.NextAuditSequenceID)
}

func TestPreparationReadFaultReturnsUnavailableBeforeReplay(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"latest pointer", "script content", "revert target"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newMetadataReplayHarness(t)
			ctx := attributedTestContext(t.Context())
			const ledger = numscriptReplayLedger
			var request *servicepb.Request
			var key []byte
			if name == "revert target" {
				res, err := h.admission.Admit(ctx, numscriptReplayBatch("", skipReplayCreate("", false, skipReplayPosting("world", "alice"))))
				require.NoError(t, err)
				id := res.Logs[0].GetPayload().GetApply().GetLog().GetData().GetCreatedTransaction().GetTransaction().GetId()
				request = actions.RevertTransactionAction(ledger, id, true, false, nil)
				key = append(dal.DefaultBucketKey(dal.BucketZoneAttributes, dal.SubAttrTransaction), domain.TransactionKey{LedgerName: ledger, ID: id}.Bytes()...)
			} else {
				_, err := h.admission.Admit(ctx, numscriptReplayBatch("", numscriptReplaySave("payment", "1.0.0")))
				require.NoError(t, err)
				request = numscriptReplayReference("payment", "latest")
				if name == "latest pointer" {
					key = append(dal.DefaultBucketKey(dal.BucketZoneAttributes, dal.SubAttrNumscriptVersion),
						domain.NumscriptVersionKey{LedgerName: ledger, Name: "payment"}.Bytes()...)
				} else {
					key = append(dal.DefaultBucketKey(dal.BucketZoneAttributes, dal.SubAttrNumscriptContent),
						domain.NumscriptEntryKey{LedgerName: ledger, Name: "payment", Version: "1.0.0"}.Bytes()...)
				}
			}
			batch := numscriptReplayBatch("frozen", request)
			_, err := h.admission.Admit(ctx, batch)
			require.NoError(t, err)

			handle, err := h.admission.store.NewReadHandle()
			require.NoError(t, err)
			value, closer, err := handle.Get(key)
			require.NoError(t, err)
			saved := append([]byte(nil), value...)
			require.NoError(t, closer.Close())
			require.NoError(t, handle.Close())
			write := func(data []byte) {
				session := h.admission.store.OpenWriteSession()
				require.NoError(t, session.SetBytes(key, data))
				require.NoError(t, session.Commit())
			}
			write([]byte{0xff})
			proposals, audit := len(h.proposals), h.machine.State.NextAuditSequenceID
			_, err = h.admission.Admit(ctx, batch)
			require.ErrorIs(t, err, errPreloadUnavailable)
			require.Len(t, h.proposals, proposals)
			require.Equal(t, audit, h.machine.State.NextAuditSequenceID)

			write(saved)
			replay, err := h.admission.Admit(ctx, batch)
			require.NoError(t, err)
			require.True(t, replay.Replayed)
			require.Equal(t, audit, h.machine.State.NextAuditSequenceID)
		})
	}
}

// Preserve the intended access set while removing the preparation evidence.
// This isolates the handler's missing-journal behavior from the coverage gate.
func removePreparationTrace(proposal *raftcmdpb.Proposal) {
	journal := proposal.GetBatch().GetOrders()[0].GetTechnical().GetJournal()
	var scratch []byte
	journal.AdditionalAccesses = journal.AccessBits(&scratch, len(proposal.GetExecutionPlan().GetAttributes()))
	journal.Preparation = nil
}
