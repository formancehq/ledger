-------------------- MODULE BackupCheckpointParity --------------------
EXTENDS Naturals, Integers, Sequences

\* Models Ledger v3 Invariant #11 (Double-checkpoint restore parity) with
\* explicit separation between:
\*   - `memtable` (committed writes and delete tombstones not yet flushed to SST)
\*   - `flushedDisk` (durable Pebble SST state visible to checkpoint capture)
\*   - `history` (independent oracle recording authoritative committed state at
\*     every Raft index 0..MaxIdx)
\*
\* CaptureCheckpoint flushes `memtable` to `flushedDisk` before snapshotting
\* (unless FaultSkipFlush=TRUE, which snapshots `flushedDisk` without flushing
\* pending mutations/deletes, causing cross-cluster restore to diverge from
\* `history[cpIdx]`).
CONSTANT FaultSkipFlush

Keys == {"k1", "k2"}
MaxIdx == 4
Absent == 0
Unset == -1

VARIABLES
    idx,            \* Live cluster LastAppliedIndex (0..MaxIdx)
    live,           \* Authoritative logical state (memtable overlaid on flushedDisk)
    memtable,       \* Unflushed mutations: Unset = clean, 0 = delete tombstone, >0 = value
    flushedDisk,    \* Persisted Pebble SSTs
    evictCutoff,    \* Monotonic persisted eviction cutoff
    flushedCutoff,  \* Cutoff persisted to SSTs
    history,        \* Oracle sequence: history[i+1] = [data, cutoff] at Raft index i
    cp1Taken, cp1Idx, cp1Data, cp1Cutoff,
    cp2Taken, cp2Idx, cp2Data, cp2Cutoff,
    restored1,
    restored2

vars == <<idx, live, memtable, flushedDisk, evictCutoff, flushedCutoff, history,
          cp1Taken, cp1Idx, cp1Data, cp1Cutoff,
          cp2Taken, cp2Idx, cp2Data, cp2Cutoff,
          restored1, restored2>>

EmptyMap == [k \in Keys |-> Absent]
CleanMem == [k \in Keys |-> Unset]

Merged(disk, mem) ==
    [k \in Keys |-> IF mem[k] = Unset THEN disk[k] ELSE mem[k]]

Init ==
    /\ idx = 0
    /\ live = EmptyMap
    /\ memtable = CleanMem
    /\ flushedDisk = EmptyMap
    /\ evictCutoff = 0
    /\ flushedCutoff = 0
    /\ history = <<[data |-> EmptyMap, cutoff |-> 0]>>
    /\ cp1Taken = FALSE /\ cp1Idx = 0 /\ cp1Data = EmptyMap /\ cp1Cutoff = 0
    /\ cp2Taken = FALSE /\ cp2Idx = 0 /\ cp2Data = EmptyMap /\ cp2Cutoff = 0
    /\ restored1 = [done |-> FALSE, data |-> EmptyMap, cutoff |-> 0]
    /\ restored2 = [done |-> FALSE, data |-> EmptyMap, cutoff |-> 0]

CommitWrite(k) ==
    /\ idx < MaxIdx
    /\ LET next == idx + 1
           newLive == [live EXCEPT ![k] = next]
       IN /\ idx' = next
          /\ live' = newLive
          /\ memtable' = [memtable EXCEPT ![k] = next]
          /\ history' = Append(history, [data |-> newLive, cutoff |-> evictCutoff])
          /\ UNCHANGED <<flushedDisk, evictCutoff, flushedCutoff,
                         cp1Taken, cp1Idx, cp1Data, cp1Cutoff,
                         cp2Taken, cp2Idx, cp2Data, cp2Cutoff, restored1, restored2>>

CommitDelete(k) ==
    /\ idx < MaxIdx
    /\ live[k] # Absent
    /\ LET next == idx + 1
           newLive == [live EXCEPT ![k] = Absent]
       IN /\ idx' = next
          /\ live' = newLive
          /\ memtable' = [memtable EXCEPT ![k] = Absent]
          /\ evictCutoff' = next
          /\ history' = Append(history, [data |-> newLive, cutoff |-> next])
          /\ UNCHANGED <<flushedDisk, flushedCutoff,
                         cp1Taken, cp1Idx, cp1Data, cp1Cutoff,
                         cp2Taken, cp2Idx, cp2Data, cp2Cutoff, restored1, restored2>>

FlushMemtable ==
    /\ (memtable # CleanMem \/ flushedCutoff # evictCutoff)
    /\ flushedDisk' = Merged(flushedDisk, memtable)
    /\ memtable' = CleanMem
    /\ flushedCutoff' = evictCutoff
    /\ UNCHANGED <<idx, live, evictCutoff, history,
                   cp1Taken, cp1Idx, cp1Data, cp1Cutoff,
                   cp2Taken, cp2Idx, cp2Data, cp2Cutoff, restored1, restored2>>

CaptureCheckpoint1 ==
    /\ ~cp1Taken
    /\ idx > 0
    /\ LET snapDisk == IF FaultSkipFlush THEN flushedDisk ELSE Merged(flushedDisk, memtable)
           snapCutoff == IF FaultSkipFlush THEN flushedCutoff ELSE evictCutoff
       IN /\ cp1Taken' = TRUE
          /\ cp1Idx' = idx
          /\ cp1Data' = snapDisk
          /\ cp1Cutoff' = snapCutoff
          /\ flushedDisk' = snapDisk
          /\ flushedCutoff' = snapCutoff
          /\ memtable' = IF FaultSkipFlush THEN memtable ELSE CleanMem
    /\ UNCHANGED <<idx, live, evictCutoff, history,
                   cp2Taken, cp2Idx, cp2Data, cp2Cutoff, restored1, restored2>>

CaptureCheckpoint2 ==
    /\ cp1Taken
    /\ ~cp2Taken
    /\ idx > cp1Idx
    /\ LET snapDisk == IF FaultSkipFlush THEN flushedDisk ELSE Merged(flushedDisk, memtable)
           snapCutoff == IF FaultSkipFlush THEN flushedCutoff ELSE evictCutoff
       IN /\ cp2Taken' = TRUE
          /\ cp2Idx' = idx
          /\ cp2Data' = snapDisk
          /\ cp2Cutoff' = snapCutoff
          /\ flushedDisk' = snapDisk
          /\ flushedCutoff' = snapCutoff
          /\ memtable' = IF FaultSkipFlush THEN memtable ELSE CleanMem
    /\ UNCHANGED <<idx, live, evictCutoff, history,
                   cp1Taken, cp1Idx, cp1Data, cp1Cutoff, restored1, restored2>>

RestoreCheckpoint1 ==
    /\ cp1Taken
    /\ ~restored1.done
    /\ restored1' = [done |-> TRUE, data |-> cp1Data, cutoff |-> cp1Cutoff]
    /\ UNCHANGED <<idx, live, memtable, flushedDisk, evictCutoff, flushedCutoff, history,
                   cp1Taken, cp1Idx, cp1Data, cp1Cutoff,
                   cp2Taken, cp2Idx, cp2Data, cp2Cutoff, restored2>>

RestoreCheckpoint2 ==
    /\ cp2Taken
    /\ ~restored2.done
    /\ restored2' = [done |-> TRUE, data |-> cp2Data, cutoff |-> cp2Cutoff]
    /\ UNCHANGED <<idx, live, memtable, flushedDisk, evictCutoff, flushedCutoff, history,
                   cp1Taken, cp1Idx, cp1Data, cp1Cutoff,
                   cp2Taken, cp2Idx, cp2Data, cp2Cutoff, restored1>>

Done ==
    /\ idx = MaxIdx
    /\ (~cp1Taken \/ restored1.done)
    /\ (~cp2Taken \/ restored2.done)
    /\ UNCHANGED vars

Next ==
    \/ \E k \in Keys : CommitWrite(k)
    \/ \E k \in Keys : CommitDelete(k)
    \/ FlushMemtable
    \/ CaptureCheckpoint1
    \/ CaptureCheckpoint2
    \/ RestoreCheckpoint1
    \/ RestoreCheckpoint2
    \/ Done

\* Cross-cluster restore from CP1 matches the independent committed history at cp1Idx.
Checkpoint1Parity ==
    restored1.done =>
        (restored1.data = history[cp1Idx + 1].data /\ restored1.cutoff = history[cp1Idx + 1].cutoff)

\* Cross-cluster restore from CP2 matches the independent committed history at cp2Idx.
Checkpoint2Parity ==
    restored2.done =>
        (restored2.data = history[cp2Idx + 1].data /\ restored2.cutoff = history[cp2Idx + 1].cutoff)

CutoffMonotonicAcrossCheckpoints ==
    (cp1Taken /\ cp2Taken) => (cp2Cutoff >= cp1Cutoff /\ cp2Idx > cp1Idx)

=========================================================================
