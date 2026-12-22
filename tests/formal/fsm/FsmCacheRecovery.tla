------------------------ MODULE FsmCacheRecovery ------------------------
EXTENDS Naturals, Sequences, FiniteSets

\* Faithful 2-node FSM cache & crash/recovery model:
\*   - Pipelined writes: `CommitWrite(k)` may propose a new entry using the
\*     leader's current `pebbleMain[1]` BEFORE earlier committed writes in
\*     `raftLog` have been applied to `pebbleMain[1]`, producing genuine stale
\*     proposal preloads.
\*   - Modeling assumption on `CommitRotate`: rotation is enabled only when
\*     `appliedIdx[1] = Len(raftLog)`. In production, cache rotation is driven by
\*     Raft-index thresholds during apply (not an explicit proposal); this bound
\*     prevents two blind unapplied rotations from evicting a key before an
\*     in-flight stale preload applies.
\*   - Each applied write computes `newVal = readVal + 1`, so the written value
\*     genuinely depends on the value read through the cache vs stale preload.
\*   - `PebbleMatchesOracle` verifies every node's durable state against an
\*     independent sequential count of writes in `raftLog`.
\*   - `CacheConsistency` verifies FULL physical generation equality
\*     (`gen0[1] = gen0[2] /\ gen1[1] = gen1[2]`), not merely `Visible`.
\*
\* CONSTANTS:
\*   FaultSkipMirror: when TRUE, Preload installs into in-memory gen0 without
\*     mirroring to durable `pebbleGen0`, causing physical cache divergence
\*     after CrashRecover (violates CacheConsistency, Invariant #1).
\*   FaultIgnoreCache: when TRUE, ApplyNext reads `cmd.preloadKey` instead of
\*     preferring the live in-memory cache (`Visible`), causing a pipelined
\*     stale preload to lose an earlier write (violates PebbleMatchesOracle).
CONSTANTS FaultSkipMirror, FaultIgnoreCache

Nodes == {1, 2}
Keys == {"k1", "k2"}
MaxLog == 4
NoVal == 0

VARIABLES
    raftLog,      \* Committed entries: [kind, key, preloadKey, preloadOther]
    appliedIdx,   \* [n \in Nodes -> 0..MaxLog]
    gen0,         \* [n \in Nodes -> [k \in Keys -> 0..MaxLog]]
    gen1,         \* [n \in Nodes -> [k \in Keys -> 0..MaxLog]]
    pebbleMain,   \* [n \in Nodes -> [k \in Keys -> 0..MaxLog]]
    pebbleGen0,   \* [n \in Nodes -> [k \in Keys -> 0..MaxLog]]
    pebbleGen1,   \* [n \in Nodes -> [k \in Keys -> 0..MaxLog]]
    checkpoint    \* [taken, idx, main]

EmptyMap == [k \in Keys |-> NoVal]

Visible(n, k) ==
    IF gen0[n][k] # NoVal THEN gen0[n][k]
    ELSE gen1[n][k]

OracleVal(k, idx) ==
    Cardinality({i \in 1..idx : raftLog[i].kind = "write" /\ raftLog[i].key = k})

Init ==
    /\ raftLog = <<>>
    /\ appliedIdx = [n \in Nodes |-> 0]
    /\ gen0 = [n \in Nodes |-> EmptyMap]
    /\ gen1 = [n \in Nodes |-> EmptyMap]
    /\ pebbleMain = [n \in Nodes |-> EmptyMap]
    /\ pebbleGen0 = [n \in Nodes |-> EmptyMap]
    /\ pebbleGen1 = [n \in Nodes |-> EmptyMap]
    /\ checkpoint = [taken |-> FALSE, idx |-> 0, main |-> EmptyMap]

\* Leader constructs an ExecutionPlan from its durable pebbleMain at proposal
\* time WITHOUT waiting for earlier committed entries in raftLog to apply.
\* This creates genuine pipelined stale preloads when appliedIdx[1] < Len(raftLog).
CommitWrite(k) ==
    /\ Len(raftLog) < MaxLog
    /\ LET otherK == IF k = "k1" THEN "k2" ELSE "k1"
       IN raftLog' = Append(raftLog, [
              kind |-> "write",
              key |-> k,
              preloadKey |-> pebbleMain[1][k],
              preloadOther |-> pebbleMain[1][otherK]
          ])
    /\ UNCHANGED <<appliedIdx, gen0, gen1, pebbleMain, pebbleGen0, pebbleGen1, checkpoint>>

\* Modeling assumption: cache rotation is only enabled when the leader is
\* caught up (`appliedIdx[1] = Len(raftLog)`). In production, rotation is
\* triggered deterministically by Raft-index thresholds during apply rather than
\* as a separate proposal; without this bound, two blind unapplied rotations
\* ahead of a stale preload would violate PebbleMatchesOracle.
CommitRotate ==
    /\ Len(raftLog) < MaxLog
    /\ appliedIdx[1] = Len(raftLog)
    /\ raftLog' = Append(raftLog, [
           kind |-> "rotate",
           key |-> "k1",
           preloadKey |-> NoVal,
           preloadOther |-> NoVal
       ])
    /\ UNCHANGED <<appliedIdx, gen0, gen1, pebbleMain, pebbleGen0, pebbleGen1, checkpoint>>

\* Node n applies the next committed Raft entry purely from its in-memory cache
\* + the preload carried inside `cmd` (Invariant #3: ZERO Pebble reads in apply!).
ApplyNext(n) ==
    /\ appliedIdx[n] < Len(raftLog)
    /\ LET idx == appliedIdx[n] + 1
           cmd == raftLog[idx]
       IN IF cmd.kind = "write"
          THEN LET k == cmd.key
                   otherK == IF k = "k1" THEN "k2" ELSE "k1"
                   \* Healthy FSM reads live cache first and falls back to preload
                   \* only on cache miss. FaultIgnoreCache blindly trusts preloadKey.
                   kVal == IF ~FaultIgnoreCache /\ Visible(n, k) # NoVal
                           THEN Visible(n, k)
                           ELSE cmd.preloadKey
                   newVal == kVal + 1
                   installOther == Visible(n, otherK) = NoVal /\ cmd.preloadOther # NoVal
                   g0WithOther == IF installOther
                                  THEN [gen0[n] EXCEPT ![otherK] = cmd.preloadOther]
                                  ELSE gen0[n]
                   pg0WithOther == IF ~FaultSkipMirror /\ installOther
                                   THEN [pebbleGen0[n] EXCEPT ![otherK] = cmd.preloadOther]
                                   ELSE pebbleGen0[n]
               IN /\ appliedIdx' = [appliedIdx EXCEPT ![n] = idx]
                  /\ gen0' = [gen0 EXCEPT ![n] = [g0WithOther EXCEPT ![k] = newVal]]
                  /\ pebbleGen0' = [pebbleGen0 EXCEPT ![n] = [pg0WithOther EXCEPT ![k] = newVal]]
                  /\ pebbleMain' = [pebbleMain EXCEPT ![n] = [pebbleMain[n] EXCEPT ![k] = newVal]]
                  /\ UNCHANGED <<raftLog, gen1, pebbleGen1, checkpoint>>
          ELSE /\ appliedIdx' = [appliedIdx EXCEPT ![n] = idx]
               /\ gen1' = [gen1 EXCEPT ![n] = gen0[n]]
               /\ gen0' = [gen0 EXCEPT ![n] = EmptyMap]
               /\ pebbleGen1' = [pebbleGen1 EXCEPT ![n] = pebbleGen0[n]]
               /\ pebbleGen0' = [pebbleGen0 EXCEPT ![n] = EmptyMap]
               /\ UNCHANGED <<raftLog, pebbleMain, checkpoint>>

CrashRecover(n) ==
    /\ appliedIdx[n] > 0
    /\ gen0' = [gen0 EXCEPT ![n] = pebbleGen0[n]]
    /\ gen1' = [gen1 EXCEPT ![n] = pebbleGen1[n]]
    /\ UNCHANGED <<raftLog, appliedIdx, pebbleMain, pebbleGen0, pebbleGen1, checkpoint>>

TakeCheckpoint(n) ==
    /\ ~checkpoint.taken
    /\ appliedIdx[n] > 0
    /\ checkpoint' = [taken |-> TRUE, idx |-> appliedIdx[n], main |-> pebbleMain[n]]
    /\ UNCHANGED <<raftLog, appliedIdx, gen0, gen1, pebbleMain, pebbleGen0, pebbleGen1>>

Next ==
    \/ \E k \in Keys : CommitWrite(k)
    \/ CommitRotate
    \/ \E n \in Nodes : ApplyNext(n)
    \/ \E n \in Nodes : CrashRecover(n)
    \/ \E n \in Nodes : TakeCheckpoint(n)

\* Invariant #1: Two nodes at the same appliedIdx have IDENTICAL physical cache
\* generations (gen0 and gen1), not merely identical Visible lookups.
CacheConsistency ==
    appliedIdx[1] = appliedIdx[2] =>
        (gen0[1] = gen0[2] /\ gen1[1] = gen1[2])

\* Invariant #2: Identical committed Pebble state at the same appliedIdx.
DeterministicPebble ==
    appliedIdx[1] = appliedIdx[2] =>
        pebbleMain[1] = pebbleMain[2]

\* Sequential oracle parity: pipelined stale preloads never lose earlier writes.
PebbleMatchesOracle ==
    \A n \in Nodes, k \in Keys :
        pebbleMain[n][k] = OracleVal(k, appliedIdx[n])

\* Invariant #11: Captured checkpoint matches any node at the capture index.
CheckpointParity ==
    checkpoint.taken =>
        \A n \in Nodes : appliedIdx[n] = checkpoint.idx => pebbleMain[n] = checkpoint.main

CacheMatchesPebble ==
    \A n \in Nodes, k \in Keys :
        Visible(n, k) # NoVal => Visible(n, k) = pebbleMain[n][k]

=========================================================================
