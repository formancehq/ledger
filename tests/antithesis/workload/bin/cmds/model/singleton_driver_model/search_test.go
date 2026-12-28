package main

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/pkg/actions"
	"github.com/formancehq/ledger/v3/tests/oracle"
	"github.com/formancehq/ledger/v3/tests/oracle/oracletest"
)

func bulkOf(reqs ...*servicepb.Request) oracle.Bulk { return oracle.Bulk{Requests: reqs} }

func collectBases(c *Checker) []oracle.GlobalState {
	var out []oracle.GlobalState
	// ^uint64(0): no high-water bound — fold every in-flight/pending bulk.
	c.candidateBases(^uint64(0), func(b oracle.GlobalState) bool {
		out = append(out, b)

		return false
	})

	return out
}

// candidateBases must not fold an operation dispatched after the observation's
// high-water — it could not have preceded the observation, and folding it would
// invent a state the server was never in.
func TestCandidateBases_BoundsInflightByMaxTicket(t *testing.T) {
	t.Parallel()

	c := NewChecker([]string{"L"}, nil)
	c.inflight[5] = bulkOf(oracletest.AddTypeReq("T"))

	collect := func(maxTicket uint64) []oracle.GlobalState {
		var out []oracle.GlobalState
		c.candidateBases(maxTicket, func(b oracle.GlobalState) bool {
			out = append(out, b)

			return false
		})

		return out
	}

	// Below the in-flight ticket: only modelState — the future bulk is excluded.
	require.Len(t, collect(4), 1)
	// At/above it: the bulk is folded (modelState + the add).
	require.Len(t, collect(5), 2)
}

// pending is minSeq-ordered, so once an entry is dispatched after the high-water
// the rest are too: candidateBases truncates pending there.
func TestCandidateBases_TruncatesPendingByMaxTicket(t *testing.T) {
	t.Parallel()

	c := NewChecker([]string{"L"}, nil)
	c.pending = []*pendingObservation{
		{minSeq: 1, obs: observation{bulk: bulkOf(oracletest.AddTypeReq("A")), ticket: 2}},
		{minSeq: 2, obs: observation{bulk: bulkOf(oracletest.AddTypeReq("B")), ticket: 6}},
	}

	var bases []oracle.GlobalState
	// maxTicket 4: P1 (ticket 2) folds, P2 (ticket 6) is excluded — states are
	// modelState and modelState+P1, never +P1+P2.
	c.candidateBases(4, func(b oracle.GlobalState) bool {
		bases = append(bases, b)

		return false
	})
	require.Len(t, bases, 2)
}

func TestCandidateBases_FoldsInflight(t *testing.T) {
	t.Parallel()

	c := NewChecker([]string{"L"}, nil)
	c.inflight[1] = bulkOf(oracletest.AddTypeReq("T"))

	// modelState (empty) and the state with the in-flight add folded in.
	require.Len(t, collectBases(c), 2)
}

func TestModelFailure_NoSelfExplanation(t *testing.T) {
	t.Parallel()

	alreadyExistsExplained := func(bases []oracle.GlobalState) bool {
		for _, b := range bases {
			res := b.Apply(bulkOf(oracletest.AddTypeReq("T")))
			if !res.OK && res.Reason == domain.ErrReasonAccountTypeAlreadyExists {
				return true
			}
		}

		return false
	}

	// No concurrent add -> AlreadyExists is not explainable (would be a finding).
	require.False(t, alreadyExistsExplained(collectBases(NewChecker([]string{"L"}, nil))))

	// Concurrent in-flight add of T -> AlreadyExists is explainable.
	withAdd := NewChecker([]string{"L"}, nil)
	withAdd.inflight[1] = bulkOf(oracletest.AddTypeReq("T"))
	require.True(t, alreadyExistsExplained(collectBases(withAdd)))
}

func TestCandidateBasesRejectsIntractableInflightSet(t *testing.T) {
	t.Parallel()

	c := NewChecker([]string{"L"}, nil)
	for ticket := uint64(1); ticket <= maxCandidateInflight+1; ticket++ {
		// Every bulk is independently committable. Without the explicit bound,
		// exhausting this search requires exploring every subset.
		c.inflight[ticket] = bulkOf(oracletest.AddTypeReq(string(rune('A' + ticket))))
	}

	require.PanicsWithValue(t, "candidate search exceeded its bounded in-flight set", func() {
		c.candidateBases(maxCandidateInflight+1, func(oracle.GlobalState) bool { return false })
	})
}

func TestCandidateBasesCompletesAtInflightBound(t *testing.T) {
	t.Parallel()

	// The bound holds the workers' bulks, the maintenance recovery, one
	// retained enable, and one pending policy change. Bulks are dispatched
	// writes whose order changes the state; the policy change is not one.
	c := NewChecker([]string{"L"}, nil)
	for ticket := uint64(1); ticket < maxCandidateInflight; ticket++ {
		c.inflight[ticket] = bulkOf(oracletest.AddTypeReq(string(rune('A' + ticket))))
	}
	c.pendingPolicy = &pendingPolicy{ticket: maxCandidateInflight, change: policyChange{policy: oracle.ClusterPolicy{Revision: 1}}}

	visited := 0
	c.candidateBases(maxCandidateInflight, func(oracle.GlobalState) bool {
		visited++

		return false
	})
	// Distinct insertion orders produce distinct fingerprints, so the bulks
	// alone reach the full sum of partial permutations, sum(8!/(8-k)!,
	// k=0..8). The policy change commutes with them, so it only doubles that:
	// each state is reached with it applied or not, wherever it was folded.
	require.Equal(t, 2*109601, visited)
}

// A delete commits between a scripted create's admission and apply. The
// ledger check precedes VM execution even when admission saw the live ledger
// and prepared the script using metadata that the delete has since purged.
func TestValidateFailure_AdmissionOlderThanApply(t *testing.T) {
	t.Parallel()

	c := NewChecker([]string{"L"}, nil)
	committed := c.modelState.Apply(bulkOf(oracletest.AddAccountMetaReq("cfg:1", "dst", commonpb.NewStringValue("a"))))
	require.True(t, committed.OK, committed.Reason)
	c.modelState = committed.State

	c.inflight[1] = bulkOf(&servicepb.Request{Type: &servicepb.Request_DeleteLedger{
		DeleteLedger: &servicepb.DeleteLedgerRequest{Name: "L"},
	}})

	scripted := &servicepb.Request{Type: &servicepb.Request_Apply{Apply: &servicepb.LedgerApplyRequest{
		Ledger: "L",
		Action: &servicepb.LedgerAction{Data: &servicepb.LedgerAction_CreateTransaction{CreateTransaction: &servicepb.CreateTransactionPayload{
			Script: &commonpb.Script{Plain: `vars {
	account $dst = meta(@cfg:1, "dst")
}
send [USD 1] (
	source = @world
	destination = $dst
)`},
		}}},
	}}}
	failed := bulkOf(scripted)

	live := c.modelState.Apply(failed)
	require.True(t, live.OK, live.Reason)

	admitted := c.modelState.Admit(failed)
	deletedBase := c.modelState.Apply(c.inflight[1]).State
	require.Equal(t, domain.ErrReasonLedgerDeleted, deletedBase.ApplyAdmitted(failed, admitted).Reason)
	require.Equal(t, domain.ErrReasonLedgerDeleted, deletedBase.Apply(failed).Reason)

	deleted := commonpb.MustFailureDetails("LEDGER_DELETED", map[string]string{"name": "L"})
	c.validateFailure(1, failed, failureErr(t, codes.FailedPrecondition, deleted))
	require.Contains(t, c.rejections, rejectedBulk{ledgers: "L", orders: 1, reason: domain.ErrReasonLedgerDeleted, details: canonicalFailureDetails(deleted)})
}

func TestValidateFailure_UsesEarlierLatestSelectorVerdict(t *testing.T) {
	t.Parallel()

	const first = "send [USD 1] (source = @world destination = @first)"
	const second = "send [USD 1] (source = @world destination = @second)"
	c := NewChecker([]string{"L"}, nil)
	saved := c.modelState.Apply(bulkOf(actions.SaveNumscriptWithVersionAction("L", "pay", first, "1.0.0")))
	require.True(t, saved.OK, saved.Reason)
	c.modelState = saved.State
	c.inflight[1] = bulkOf(actions.SaveNumscriptWithVersionAction("L", "pay", second, "2.0.0"))

	request := &servicepb.Request{Type: &servicepb.Request_Apply{Apply: &servicepb.LedgerApplyRequest{
		Ledger: "L",
		Action: &servicepb.LedgerAction{Data: &servicepb.LedgerAction_CreateTransaction{
			CreateTransaction: &servicepb.CreateTransactionPayload{
				ScriptReference: &servicepb.ScriptReference{Name: "pay", Version: "latest"},
			},
		}},
	}}}
	bulk := bulkOf(request)
	newer := c.modelState.Apply(c.inflight[1])
	require.True(t, newer.OK, newer.Reason)
	require.True(t, c.modelState.Apply(bulk).OK)
	require.True(t, newer.State.Apply(bulk).OK)
	stale := domain.ErrStaleInputsResolution.Reason()
	require.Equal(t, stale, newer.State.ApplyAdmitted(bulk, c.modelState.Admit(bulk)).Reason)

	c.validateFailure(1, bulk, reasonErr(t, codes.Unavailable, stale))
	require.Contains(t, c.rejections, rejectedBulk{ledgers: "L", orders: 1, reason: stale})
}
