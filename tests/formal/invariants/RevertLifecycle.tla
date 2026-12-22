------------------------- MODULE RevertLifecycle -------------------------
EXTENDS Naturals, Integers, Sequences

\* Faithful model of RC.7 reverse-order chain revert and double-revert prevention:
\*   - Both compensating postings (p1, p2) execute individually through the EXACT
\*     SAME non-negative balance check (`bal[src] >= 1`).
\*   - Explicitly models a multi-step 2-order batch with a staged overlay
\*     (`phase`, `stagedBal`, `stagedReverted`, `stagedTx`) so Order 2 genuinely
\*     reads the staged reverted bitset written by Order 1.
\*
\* CONSTANTS:
\*   FaultAllowDoubleRevert: when TRUE, bypasses the committed `revertCount[id] = 0`
\*     guard across separate proposals (violates NoDoubleRevert).
\*   FaultIgnoreStagedReverted: when TRUE, Order 2 of a 2-order batch checks ONLY
\*     committed `revertCount` and ignores `stagedReverted` in the batch overlay
\*     (violates NoDoubleRevert even when FaultAllowDoubleRevert = FALSE).
\*   FaultForwardRevert: when TRUE, executes B->A before C->B using the same
\*     balance check, failing on an unspent chain (violates UnspentChainRevertAlwaysSucceeds).
CONSTANTS FaultAllowDoubleRevert, FaultIgnoreStagedReverted, FaultForwardRevert

MaxSteps == 5
MaxTx == 2
Accounts == {"world", "A", "B", "C"}

VARIABLES
    step,
    phase,           \* "idle" | "batch_o1_done"
    bal,
    stagedBal,
    stagedReverted,  \* Set of tx IDs marked reverted in the in-flight batch overlay
    stagedTx,        \* Tx ID reverted by Order 1 of the in-flight batch
    nextTx,
    txExists,
    revertCount,
    unexpectedRevertReject

vars == <<step, phase, bal, stagedBal, stagedReverted, stagedTx,
          nextTx, txExists, revertCount, unexpectedRevertReject>>

Init ==
    /\ step = 0
    /\ phase = "idle"
    /\ bal = [a \in Accounts |-> 0]
    /\ stagedBal = [a \in Accounts |-> 0]
    /\ stagedReverted = {}
    /\ stagedTx = 0
    /\ nextTx = 0
    /\ txExists = [id \in 1..MaxTx |-> FALSE]
    /\ revertCount = [id \in 1..MaxTx |-> 0]
    /\ unexpectedRevertReject = FALSE

FundA ==
    /\ phase = "idle"
    /\ step < MaxSteps
    /\ step' = step + 1
    /\ bal' = [bal EXCEPT !["world"] = @ - 2, !["A"] = @ + 2]
    /\ stagedBal' = bal'
    /\ UNCHANGED <<phase, stagedReverted, stagedTx, nextTx, txExists, revertCount, unexpectedRevertReject>>

\* Create a 2-hop chain transaction: p1 = (A->B, 1), p2 = (B->C, 1).
CreateChainTx ==
    /\ phase = "idle"
    /\ step < MaxSteps
    /\ nextTx < MaxTx
    /\ bal["A"] >= 1
    /\ LET id == nextTx + 1
           b1 == [bal EXCEPT !["A"] = @ - 1, !["B"] = @ + 1]
           b2 == [b1 EXCEPT !["B"] = @ - 1, !["C"] = @ + 1]
       IN /\ step' = step + 1
          /\ nextTx' = id
          /\ txExists' = [txExists EXCEPT ![id] = TRUE]
          /\ bal' = b2
          /\ stagedBal' = b2
          /\ UNCHANGED <<phase, stagedReverted, stagedTx, revertCount, unexpectedRevertReject>>

\* Single-order proposal reverting tx `id` via two sequential compensating postings.
RevertTx(id) ==
    /\ phase = "idle"
    /\ step < MaxSteps
    /\ id \in 1..MaxTx
    /\ txExists[id]
    /\ (FaultAllowDoubleRevert \/ revertCount[id] = 0)
    /\ LET firstSrc == IF FaultForwardRevert THEN "B" ELSE "C"
           firstDst == IF FaultForwardRevert THEN "A" ELSE "B"
           secondSrc == IF FaultForwardRevert THEN "C" ELSE "B"
           secondDst == IF FaultForwardRevert THEN "B" ELSE "A"
           canFirst == bal[firstSrc] >= 1
           b1 == IF canFirst THEN [bal EXCEPT ![firstSrc] = @ - 1, ![firstDst] = @ + 1] ELSE bal
           canSecond == canFirst /\ b1[secondSrc] >= 1
           b2 == IF canSecond THEN [b1 EXCEPT ![secondSrc] = @ - 1, ![secondDst] = @ + 1] ELSE bal
       IN /\ step' = step + 1
          /\ IF canSecond
             THEN /\ bal' = b2
                  /\ stagedBal' = b2
                  /\ revertCount' = [revertCount EXCEPT ![id] = @ + 1]
                  /\ unexpectedRevertReject' = unexpectedRevertReject
             ELSE /\ bal' = bal
                  /\ stagedBal' = bal
                  /\ revertCount' = revertCount
                  /\ unexpectedRevertReject' = (unexpectedRevertReject \/ (bal["C"] >= 1))
          /\ UNCHANGED <<phase, stagedReverted, stagedTx, nextTx, txExists>>

\* Multi-step 2-order batch, Step 1: Order 1 reverts `id` into `stagedBal` and
\* records `id` in the staged `stagedReverted` overlay (committed state untouched!).
StartBatchRevertOrder1(id) ==
    /\ phase = "idle"
    /\ step < MaxSteps
    /\ id \in 1..MaxTx
    /\ txExists[id]
    /\ revertCount[id] = 0
    /\ bal["C"] >= 1
    /\ LET b1 == [bal EXCEPT !["C"] = @ - 1, !["B"] = @ + 1]
           b2 == [b1 EXCEPT !["B"] = @ - 1, !["A"] = @ + 1]
       IN /\ phase' = "batch_o1_done"
          /\ stagedBal' = b2
          /\ stagedReverted' = {id}
          /\ stagedTx' = id
          /\ UNCHANGED <<step, bal, nextTx, txExists, revertCount, unexpectedRevertReject>>

\* Multi-step 2-order batch, Step 2: Order 2 tries to revert the SAME `stagedTx`.
\* Reads committed `revertCount` AND (unless FaultIgnoreStagedReverted) the
\* staged overlay `stagedReverted`. If already reverted, the atomic batch aborts
\* and discards `stagedBal`. If the overlay is ignored, Order 2 runs against
\* `stagedBal` and commits BOTH reverts!
FinishBatchSecondRevertSameTx ==
    /\ phase = "batch_o1_done"
    /\ LET alreadyReverted == (revertCount[stagedTx] > 0) \/
                              (~FaultIgnoreStagedReverted /\ stagedTx \in stagedReverted)
       IN /\ step' = step + 1
          /\ phase' = "idle"
          /\ stagedReverted' = {}
          /\ stagedTx' = 0
          /\ IF alreadyReverted
             THEN \* Order 2 rejected: atomic batch discards staged overlay.
                  /\ bal' = bal
                  /\ stagedBal' = bal
                  /\ revertCount' = revertCount
             ELSE IF stagedBal["C"] >= 1
                  THEN \* Faulty overlay ignored: Order 2 ALSO executes and both commit!
                       LET b1 == [stagedBal EXCEPT !["C"] = @ - 1, !["B"] = @ + 1]
                           b2 == [b1 EXCEPT !["B"] = @ - 1, !["A"] = @ + 1]
                       IN /\ bal' = b2
                          /\ stagedBal' = b2
                          /\ revertCount' = [revertCount EXCEPT ![stagedTx] = @ + 2]
                  ELSE /\ bal' = bal
                       /\ stagedBal' = bal
                       /\ revertCount' = revertCount
          /\ UNCHANGED <<nextTx, txExists, unexpectedRevertReject>>

Done ==
    /\ phase = "idle"
    /\ step = MaxSteps
    /\ UNCHANGED vars

Next ==
    \/ FundA
    \/ CreateChainTx
    \/ \E id \in 1..MaxTx : RevertTx(id)
    \/ \E id \in 1..MaxTx : StartBatchRevertOrder1(id)
    \/ FinishBatchSecondRevertSameTx
    \/ Done

NonNegativeUserBalances ==
    /\ bal["A"] >= 0 /\ bal["B"] >= 0 /\ bal["C"] >= 0
    /\ stagedBal["A"] >= 0 /\ stagedBal["B"] >= 0 /\ stagedBal["C"] >= 0

MonetaryConservation ==
    /\ bal["world"] + bal["A"] + bal["B"] + bal["C"] = 0
    /\ stagedBal["world"] + stagedBal["A"] + stagedBal["B"] + stagedBal["C"] = 0

NoDoubleRevert ==
    \A id \in 1..MaxTx : revertCount[id] <= 1

OnlyExistingTxReverted ==
    \A id \in 1..MaxTx : revertCount[id] > 0 => txExists[id]

UnspentChainRevertAlwaysSucceeds ==
    ~unexpectedRevertReject

=========================================================================
