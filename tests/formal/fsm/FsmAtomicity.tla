-------------------------- MODULE FsmAtomicity --------------------------
EXTENDS Naturals, Integers, Sequences

\* Multi-step FSM batch & overlay atomicity model:
\*   - Explicitly separates `committedBal` (WriteSet parent) from `stagedBal`
\*     (in-progress proposal WriteSet) and models Order 1 -> Order 2 as distinct
\*     steps so partial writes exist in intermediate states before Commit/Discard.
\*   - Computes `oracleBal`, `oracleAuditSeq`, and `oracleIdemPayload` strictly
\*     and INDEPENDENTLY from oracle state (never sharing execution flags such
\*     as `o2Admissible`, and locking `oracleIdemPayload` on first keyed FundA).
\*   - Verifies idempotency replay (zero balance or audit change) and conflict
\*     (zero balance change, +1 audit entry, original live key preserved).
\*
\* CONSTANTS:
\*   FaultLeakSkipped: when TRUE, a skipped Order 2 leaks a balanced 1-unit
\*     transfer into `stagedBal` instead of discarding its overlay (violates
\*     CommittedMatchesOracle while MonetaryConservation still holds).
\*   FaultSkipValidOrder: when TRUE, Order 2 in a skippable batch is wrongly
\*     dropped even when funds are sufficient (violates CommittedMatchesOracle).
\*   FaultReplayAudits: when TRUE, ApplyReplay wrongly increments `auditSeq`
\*     (violates AuditCountMatchesOracle).
\*   FaultConflictClearsIdem: when TRUE, ApplyConflict wrongly clears `idemLive`
\*     (violates IdempotencyNeverOverwritten).
\*   FaultConflictOverwritesPayload: when TRUE, ApplyConflict overwrites
\*     `idemPayload` while keeping `idemLive` TRUE (violates IdempotencyNeverOverwritten).
CONSTANTS FaultLeakSkipped, FaultSkipValidOrder, FaultReplayAudits, FaultConflictClearsIdem, FaultConflictOverwritesPayload

MaxProposals == 3
Accounts == {"world", "A", "B"}
Payloads == {"p1", "p2"}

VARIABLES
    proposals,         \* Number of completed proposals (0..MaxProposals)
    phase,             \* "idle" | "atomic_o1" | "skip_o1"
    committedBal,      \* Durable committed balances
    stagedBal,         \* In-progress WriteSet overlay
    oracleBal,         \* Independent oracle: exact sum of admissible committed orders
    hlc,               \* Monotonic HLC (can jump ahead on proposalDate)
    auditSeq,          \* Authoritative audit chain count
    oracleAuditSeq,    \* Independent oracle audit count
    idemLive,          \* Live idempotency key K present
    idemPayload,       \* Bound payload for key K
    oracleIdemPayload, \* Immutable first payload bound to key K (locked once set)
    idemOutcome        \* Bound outcome for key K

vars == <<proposals, phase, committedBal, stagedBal, oracleBal, hlc, auditSeq,
          oracleAuditSeq, idemLive, idemPayload, oracleIdemPayload, idemOutcome>>

ZeroBal == [a \in Accounts |-> 0]

Init ==
    /\ proposals = 0
    /\ phase = "idle"
    /\ committedBal = ZeroBal
    /\ stagedBal = ZeroBal
    /\ oracleBal = ZeroBal
    /\ hlc = 0
    /\ auditSeq = 0
    /\ oracleAuditSeq = 0
    /\ idemLive = FALSE
    /\ idemPayload = "none"
    /\ oracleIdemPayload = "none"
    /\ idemOutcome = "none"

NextHLC(cur, propDate) == IF propDate > cur THEN propDate ELSE cur + 1

\* Proposal 1: Fund A by 2 from world (single atomic order).
FundA(propDate, withKey, payload) ==
    /\ phase = "idle"
    /\ proposals < MaxProposals
    /\ (~withKey \/ ~idemLive)
    /\ proposals' = proposals + 1
    /\ committedBal' = [committedBal EXCEPT !["world"] = @ - 2, !["A"] = @ + 2]
    /\ stagedBal' = committedBal'
    /\ oracleBal' = [oracleBal EXCEPT !["world"] = @ - 2, !["A"] = @ + 2]
    /\ hlc' = NextHLC(hlc, propDate)
    /\ auditSeq' = auditSeq + 1
    /\ oracleAuditSeq' = oracleAuditSeq + 1
    /\ idemLive' = IF withKey THEN TRUE ELSE idemLive
    /\ idemPayload' = IF withKey THEN payload ELSE idemPayload
    /\ oracleIdemPayload' = IF withKey /\ oracleIdemPayload = "none" THEN payload ELSE oracleIdemPayload
    /\ idemOutcome' = IF withKey THEN "success" ELSE idemOutcome
    /\ UNCHANGED phase

\* Proposal 2 (multi-step atomic batch):
\* Step 2a: Order 1 stages A -> B (1 unit) into `stagedBal` (committedBal untouched!).
StartAtomicBatch ==
    /\ phase = "idle"
    /\ proposals < MaxProposals
    /\ committedBal["A"] >= 1
    /\ phase' = "atomic_o1"
    /\ stagedBal' = [committedBal EXCEPT !["A"] = @ - 1, !["B"] = @ + 1]
    /\ UNCHANGED <<proposals, committedBal, oracleBal, hlc, auditSeq, oracleAuditSeq,
                   idemLive, idemPayload, oracleIdemPayload, idemOutcome>>

\* Step 2b: Order 2 tries A -> B (2 units) against `stagedBal`.
\* Oracle decides independently from `oracleBal["A"] >= 3` (1 + 2).
FinishAtomicBatch(propDate) ==
    /\ phase = "atomic_o1"
    /\ proposals' = proposals + 1
    /\ phase' = "idle"
    /\ hlc' = NextHLC(hlc, propDate)
    /\ auditSeq' = auditSeq + 1
    /\ oracleAuditSeq' = oracleAuditSeq + 1
    /\ oracleBal' = IF oracleBal["A"] >= 3
                    THEN [oracleBal EXCEPT !["A"] = @ - 3, !["B"] = @ + 3]
                    ELSE oracleBal
    /\ IF stagedBal["A"] >= 2
       THEN /\ committedBal' = [stagedBal EXCEPT !["A"] = @ - 2, !["B"] = @ + 2]
            /\ stagedBal' = committedBal'
       ELSE /\ committedBal' = committedBal
            /\ stagedBal' = committedBal
    /\ UNCHANGED <<idemLive, idemPayload, oracleIdemPayload, idemOutcome>>

\* Proposal 3 (multi-step continue-on-failure skippable batch):
\* Step 3a: Order 1 (A -> B, 1 unit) runs in its overlay and commits into `stagedBal` if A >= 1.
StartSkippableBatch ==
    /\ phase = "idle"
    /\ proposals < MaxProposals
    /\ phase' = "skip_o1"
    /\ stagedBal' = IF committedBal["A"] >= 1
                    THEN [committedBal EXCEPT !["A"] = @ - 1, !["B"] = @ + 1]
                    ELSE committedBal
    /\ UNCHANGED <<proposals, committedBal, oracleBal, hlc, auditSeq, oracleAuditSeq,
                   idemLive, idemPayload, oracleIdemPayload, idemOutcome>>

\* Step 3b: Order 2 (A -> B, 2 units, skippable) runs in its own overlay.
\* Oracle computes admissibility strictly from `oracleBal` (never reading `o2Admissible`).
FinishSkippableBatch(propDate) ==
    /\ phase = "skip_o1"
    /\ proposals' = proposals + 1
    /\ phase' = "idle"
    /\ hlc' = NextHLC(hlc, propDate)
    /\ auditSeq' = auditSeq + 1
    /\ oracleAuditSeq' = oracleAuditSeq + 1
    /\ LET oracleAfter1 == IF oracleBal["A"] >= 1
                           THEN [oracleBal EXCEPT !["A"] = @ - 1, !["B"] = @ + 1]
                           ELSE oracleBal
           oracleAfter2 == IF oracleAfter1["A"] >= 2
                           THEN [oracleAfter1 EXCEPT !["A"] = @ - 2, !["B"] = @ + 2]
                           ELSE oracleAfter1
           o2Admissible == ~FaultSkipValidOrder /\ stagedBal["A"] >= 2
       IN /\ oracleBal' = oracleAfter2
          /\ committedBal' = IF o2Admissible
                             THEN [stagedBal EXCEPT !["A"] = @ - 2, !["B"] = @ + 2]
                             ELSE IF FaultLeakSkipped /\ stagedBal["A"] >= 1
                                  THEN [stagedBal EXCEPT !["A"] = @ - 1, !["B"] = @ + 1]
                                  ELSE stagedBal
          /\ stagedBal' = committedBal'
    /\ UNCHANGED <<idemLive, idemPayload, oracleIdemPayload, idemOutcome>>

\* Idempotency replay: leaves balances, HLC, auditSeq, and idempotency untouched.
ApplyReplay ==
    /\ phase = "idle"
    /\ proposals < MaxProposals
    /\ idemLive
    /\ proposals' = proposals + 1
    /\ auditSeq' = IF FaultReplayAudits THEN auditSeq + 1 ELSE auditSeq
    /\ UNCHANGED <<phase, committedBal, stagedBal, oracleBal, hlc, oracleAuditSeq,
                   idemLive, idemPayload, oracleIdemPayload, idemOutcome>>

\* Idempotency conflict: advances HLC and auditSeq, NEVER mutates balances or
\* overwrites/clears the live idempotency entry.
ApplyConflict(propDate, payload) ==
    /\ phase = "idle"
    /\ proposals < MaxProposals
    /\ idemLive
    /\ payload # idemPayload
    /\ proposals' = proposals + 1
    /\ hlc' = NextHLC(hlc, propDate)
    /\ auditSeq' = auditSeq + 1
    /\ oracleAuditSeq' = oracleAuditSeq + 1
    /\ idemLive' = IF FaultConflictClearsIdem THEN FALSE ELSE idemLive
    /\ idemPayload' = IF FaultConflictOverwritesPayload THEN payload ELSE idemPayload
    /\ UNCHANGED <<phase, committedBal, stagedBal, oracleBal, oracleIdemPayload, idemOutcome>>

Done ==
    /\ phase = "idle"
    /\ proposals = MaxProposals
    /\ UNCHANGED vars

Next ==
    \/ \E d \in {0, 2, 5}, k \in {FALSE, TRUE}, p \in Payloads : FundA(d, k, p)
    \/ StartAtomicBatch
    \/ \E d \in {0, 2, 5} : FinishAtomicBatch(d)
    \/ StartSkippableBatch
    \/ \E d \in {0, 2, 5} : FinishSkippableBatch(d)
    \/ ApplyReplay
    \/ \E d \in {0, 2, 5}, p \in Payloads : ApplyConflict(d, p)
    \/ Done

NonNegativeBalances ==
    /\ committedBal["A"] >= 0 /\ committedBal["B"] >= 0
    /\ stagedBal["A"] >= 0 /\ stagedBal["B"] >= 0

MonetaryConservation ==
    /\ committedBal["world"] + committedBal["A"] + committedBal["B"] = 0
    /\ stagedBal["world"] + stagedBal["A"] + stagedBal["B"] = 0

\* Committed balances match the independent oracle (catches partial leaks,
\* balanced leaks from skipped orders, dropped valid orders, and replay/conflict mutations).
CommittedMatchesOracle ==
    committedBal = oracleBal

\* Audit count matches independent oracle (replay writes 0 audit entries, conflict writes 1).
AuditCountMatchesOracle ==
    auditSeq = oracleAuditSeq

\* Once keyed FundA commits, idemLive stays TRUE and its bound payload/outcome
\* can never be cleared or overwritten by a conflict or duplicate keyed FundA.
IdempotencyNeverOverwritten ==
    /\ idemLive = (oracleIdemPayload # "none")
    /\ idemLive => (idemPayload = oracleIdemPayload /\ idemOutcome = "success")

=============================================================================
