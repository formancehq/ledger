-------------------------- MODULE Idempotency --------------------------
EXTENDS Naturals, Sequences

\* Faithful model of Ledger v3 idempotency lifecycle:
\*   - Physical wall clock (`wallClock`) advances independently of logical HLC
\*     (`hlc`). In production (idempotency_eviction_scheduler.go), eviction scans
\*     against wall-clock time without advancing HLC, so `evictionCutoff` can
\*     exceed `hlc` (though `evictionCutoff <= wallClock` and `hlc <= wallClock`).
\*   - Modeling assumption: `wallClock` models a single monotonic global wall
\*     clock (cross-leader wall-clock skew is outside this finite model).
\*   - Fresh applies and conflicts advance HLC via max(hlc + 1, wallClock),
\*     ensuring a newly created outcome's `createdAt` is never earlier than an
\*     already committed eviction's wall clock. Replays preserve HLC, and only
\*     fresh applies write to `bridge` and `disk`.
\*   - Apply reads ONLY the in-memory `bridge` map (never falls back to disk).
\*   - `Evict` removes expired entries from BOTH `bridge` and `disk` and
\*     advances `evictionCutoff` without advancing `hlc`.
\*   - `CrashRestart` rebuilds `bridge` verbatim from `disk` (RestoreFromStore).
\*   - `FinishPreload` applies the real production guards from idempotency_rules.go:
\*       ~Evicted(pending, evictionCutoff)
\*       /\ (bridge = None \/ pending.createdAt >= bridge.createdAt)
\*
\* CONSTANTS:
\*   AllowStale: when TRUE, drops `pending.createdAt >= bridge.createdAt`,
\*     letting a delayed preload overwrite a newer live outcome (violates CorrectDecision).
\*   FaultUseHLCForPreload: when TRUE, replaces `evictionCutoff` with `hlc` in
\*     the preload eviction gate; because wall-clock eviction does not advance
\*     HLC, a stale preload can resurrect an evicted outcome (violates EvictedNeverResurrected).
CONSTANTS AllowStale, FaultUseHLCForPreload

VARIABLES wallClock, hlc, evictionCutoff, history, bridge, disk, pending, last

None == [payload |-> "", result |-> "", createdAt |-> 0, until |-> 0, id |-> 0]

Live(r, t) == IF r = None THEN FALSE ELSE r.until = 0 \/ t < r.until
Evicted(r, cutoff) == IF r = None THEN FALSE ELSE r.until # 0 /\ cutoff >= r.until

Latest == IF history = <<>> THEN None ELSE history[Len(history)]

Answer(r, t, payload) ==
    IF ~Live(r, t) THEN "fresh"
    ELSE IF r.payload # payload THEN "conflict"
    ELSE r.result

Init ==
    /\ wallClock = 0
    /\ hlc = 0
    /\ evictionCutoff = 0
    /\ history = <<>>
    /\ bridge = None
    /\ disk = None
    /\ pending = None
    /\ last = [expected |-> "init", actual |-> "init"]

\* Apply a keyed proposal at the next HLC = max(hlc + 1, wallClock).
\* Every committed apply writes to both `bridge` and `disk` (Pebble batch).
Apply(payload, result, ttl) ==
    /\ LET nextHLC == IF wallClock > hlc THEN wallClock ELSE hlc + 1
       IN /\ nextHLC <= 3
          /\ LET actual == Answer(bridge, nextHLC, payload)
                 expected == Answer(Latest, nextHLC, payload)
                 fresh == actual = "fresh"
                 outcome == [payload |-> payload, result |-> result,
                             createdAt |-> nextHLC,
                             until |-> IF ttl = 0 THEN 0 ELSE nextHLC + ttl,
                             id |-> Len(history) + 1]
             IN /\ last' = [expected |-> expected, actual |-> actual]
                /\ IF fresh
                   THEN /\ hlc' = nextHLC
                        /\ wallClock' = IF nextHLC > wallClock THEN nextHLC ELSE wallClock
                        /\ history' = Append(history, outcome)
                        /\ bridge' = outcome
                        /\ disk' = outcome
                   ELSE /\ hlc' = IF actual = "conflict" THEN nextHLC ELSE hlc
                        /\ wallClock' = IF actual = "conflict" /\ nextHLC > wallClock THEN nextHLC ELSE wallClock
                        /\ UNCHANGED <<history, bridge, disk>>
                /\ UNCHANGED <<evictionCutoff, pending>>

\* Leader builds a proposal ExecutionPlan by reading `disk` before commit.
StartPreload ==
    /\ pending = None
    /\ disk # None
    /\ pending' = disk
    /\ UNCHANGED <<wallClock, hlc, evictionCutoff, history, bridge, disk, last>>

\* Follower/leader applies the plan's preload using the real production guards.
FinishPreload ==
    /\ pending # None
    /\ LET gateCutoff == IF FaultUseHLCForPreload THEN hlc ELSE evictionCutoff
           allow == ~Evicted(pending, gateCutoff) /\
                    (AllowStale \/ bridge = None \/ pending.createdAt >= bridge.createdAt)
       IN bridge' = IF allow THEN pending ELSE bridge
    /\ pending' = None
    /\ UNCHANGED <<wallClock, hlc, evictionCutoff, history, disk, last>>

\* Deterministic Raft IdempotencyEviction: scans against wallClock (never advances HLC),
\* removing expired entries from BOTH bridge and disk and advancing evictionCutoff.
Evict(cutoff) ==
    /\ cutoff > evictionCutoff
    /\ cutoff <= wallClock
    /\ evictionCutoff' = cutoff
    /\ bridge' = IF Evicted(bridge, cutoff) THEN None ELSE bridge
    /\ disk' = IF Evicted(disk, cutoff) THEN None ELSE disk
    /\ UNCHANGED <<wallClock, hlc, history, pending, last>>

\* Node restarts and rebuilds `bridge` from `disk` (RestoreFromStore, no TTL filter).
CrashRestart ==
    /\ bridge' = disk
    /\ pending' = None
    /\ UNCHANGED <<wallClock, hlc, evictionCutoff, history, disk, last>>

\* Physical wall clock advances independently of HLC (allowing wall-clock eviction
\* to move ahead of HLC when no business proposals commit in between).
WallTick ==
    /\ wallClock < 3
    /\ wallClock' = wallClock + 1
    /\ UNCHANGED <<hlc, evictionCutoff, history, bridge, disk, pending, last>>

Next ==
    \/ \E p \in {"A", "B"}, r \in {"success", "failure"}, t \in 0..1 : Apply(p, r, t)
    \/ StartPreload
    \/ FinishPreload
    \/ \E c \in 1..3 : Evict(c)
    \/ CrashRestart
    \/ WallTick

CorrectDecision == last.actual = last.expected

CurrentOutcome ==
    IF Live(Latest, hlc) /\ ~Evicted(Latest, evictionCutoff)
    THEN bridge = Latest
    ELSE ~Live(bridge, hlc) \/ bridge = None

EvictedNeverResurrected ==
    ~Evicted(bridge, evictionCutoff)

=============================================================================
