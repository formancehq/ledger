import { NODE } from "./topology";
import type { Msg, NodeId } from "./types";

// Human-readable labels for the topology nodes. Keeps the banner text
// terse and consistent — "Leader" reads better than an internal node ID in a
// narrative line, and grouping followers under generic "F1 / F2" hides
// implementation detail.
const NODE_LABELS: Record<NodeId, string> = {
  [NODE.client]:        "Client",
  [NODE.grpc]:          "gRPC",
  [NODE.controller]:    "Controller",
  [NODE.admission]:     "Admission",
  [NODE.tracker]:       "IndexTracker",
  [NODE.leader]:        "Leader",
  [NODE.followerF1]:    "F1",
  [NODE.followerF2]:    "F2",
  [NODE.walLeader]:     "WAL(L)",
  [NODE.walF1]:         "WAL(F1)",
  [NODE.walF2]:         "WAL(F2)",
  [NODE.fsmL]:          "FSM(L)",
  [NODE.fsmF1]:         "FSM(F1)",
  [NODE.fsmF2]:         "FSM(F2)",
  [NODE.cache]:         "Cache",
  [NODE.pebble]:        "Pebble",
  [NODE.processing]:    "Processing",
  [NODE.notifier]:      "Notifier",
  [NODE.compactor]:     "Compactor",
  [NODE.workerIndex]:   "IndexBuilder",
  [NODE.workerSinks]:   "EventSinks",
};

export function labelFor(id: NodeId): string {
  return NODE_LABELS[id] ?? id;
}

// Every txId a msg "touches" — used to filter the log by tx for the
// lifecycle panel. For AppendEntries it's the union of all the
// entries' txIds, so a batched AE shows up in EACH tx's lifecycle.
// Returns an empty array for batch-level msgs (commit triggers,
// fsync acks, heartbeats with no entries, …).
export function relevantTxIds(msg: Msg): number[] {
  switch (msg.kind) {
    case "Propose":              return [msg.txId];
    case "ClientResp":           return [msg.txId];
    // Every batch-level msg carries the full lot of entries through
    // `batch.entries`. One uniform case handles them all — no more
    // grey dots on WriteWAL / WALAck / FsmAck / NotifyLogs etc.
    case "AppendEntries":
    case "AppendResp":
    case "ApplyTrigger":
    case "ApplyTriggerAck":
    case "FsmAck":
    case "PreparedBatch":
    case "ConsultCache":
    case "CacheResp":
    case "ConsultProcessing":
    case "ProcessingResp":
    case "WritePebble":
    case "PebbleAck":
    case "NotifyLogs":
    case "WriteWAL":
    case "WALAck":               return msg.batch.entries.map(e => e.txId);
    case "ReadTracker":
    case "ReadTrackerResp":
    case "IncrementTracker":
    case "IncrementTrackerResp":
    case "ReadCache":
    case "ReadCacheResp":
    case "ReadPebble":
    case "ReadPebbleResp":       return [msg.txId];
    default:                     return [];
  }
}

// Pick a single tx id from a msg — used to color the in-flight token
// when multiple txs are racing. Heartbeats / batch-level msgs return
// null and render in grey.
export function txIdOf(msg: Msg): number | null {
  const ids = relevantTxIds(msg);
  return ids.length > 0 ? ids[0] : null;
}

// Structured fields for the lifecycle accordion's expanded body. Each
// row is a (label, value) pair. Per kind, surface the most relevant
// fields — keeps the body tighter than a raw JSON dump.
export function detailsFor(msg: Msg): Array<[string, string]> {
  const rows: Array<[string, string]> = [];
  switch (msg.kind) {
    case "Propose":
      rows.push(["txId", `#${msg.txId}`]);
      rows.push(["source", msg.order.source]);
      rows.push(["destination", msg.order.destination]);
      rows.push(["asset", msg.order.asset]);
      rows.push(["amount", String(msg.order.amount)]);
      rows.push(["reference", msg.order.reference]);
      break;
    case "AppendEntries":
      rows.push(["entries", msg.batch.entries.length === 0 ? "(heartbeat — 0 entries)" : msg.batch.entries.map(e => `idx ${e.index} tx#${e.txId}`).join("; ")]);
      rows.push(["leaderCommit", String(msg.leaderCommit)]);
      rows.push(["term", String(msg.term)]);
      rows.push(["from", labelFor(msg.from)]);
      break;
    case "AppendResp":
      rows.push(["matchIdx", String(msg.matchIdx)]);
      rows.push(["success", String(msg.success)]);
      rows.push(["from", labelFor(msg.from)]);
      break;
    case "ApplyTrigger":
      rows.push(["upTo", String(msg.batch.upTo)]);
      rows.push(["entries", msg.batch.entries.map(e => `idx ${e.index} tx#${e.txId}`).join("; ")]);
      break;
    case "FsmAck":
      rows.push(["appliedIdx", String(msg.batch.upTo)]);
      rows.push(["from", labelFor(msg.from)]);
      break;
    case "ClientResp":
      rows.push(["txId", `#${msg.txId}`]);
      rows.push(["ok", String(msg.ok)]);
      break;
    case "ReadTracker":
    case "IncrementTracker":
      rows.push(["txId", `#${msg.txId}`]);
      rows.push(["from", labelFor(msg.from)]);
      break;
    case "ReadTrackerResp":
    case "IncrementTrackerResp":
      rows.push(["txId", `#${msg.txId}`]);
      rows.push(["nextIndex", String(msg.nextIndex)]);
      break;
    case "ReadCache":
    case "ReadPebble":
      rows.push(["txId", `#${msg.txId}`]);
      rows.push(["from", labelFor(msg.from)]);
      break;
    case "ReadCacheResp":
    case "ReadPebbleResp":
      rows.push(["txId", `#${msg.txId}`]);
      break;
    case "ConsultCache":
    case "WritePebble":
      rows.push(["upTo", String(msg.batch.upTo)]);
      rows.push(["entries", msg.batch.entries.map(e => `idx ${e.index} tx#${e.txId}`).join("; ")]);
      rows.push(["from", labelFor(msg.from)]);
      break;
    case "ConsultProcessing":
    case "WriteWAL":
      rows.push(["upTo", String(msg.batch.upTo)]);
      rows.push(["from", labelFor(msg.from)]);
      break;
    case "ApplyTriggerAck":
    case "CacheResp":
    case "ProcessingResp":
    case "PebbleAck":
      rows.push(["upTo", String(msg.batch.upTo)]);
      break;
    case "PreparedBatch":
      rows.push(["upTo", String(msg.batch.upTo)]);
      rows.push(["entries", msg.batch.entries.map(e => `idx ${e.index} tx#${e.txId}`).join("; ")]);
      rows.push(["from", labelFor(msg.from)]);
      break;
    case "WALAck":
      rows.push(["upTo", String(msg.batch.upTo)]);
      rows.push(["from", labelFor(msg.from)]);
      break;
    case "NotifyLogs":
      rows.push(["upTo", String(msg.batch.upTo)]);
      break;
    case "Compact":
      break;
    case "ReadPersisted":
      rows.push(["from", labelFor(msg.from)]);
      break;
    case "ReadPersistedResp":
      rows.push(["upTo", String(msg.upTo)]);
      break;
    case "TruncateWAL":
      rows.push(["upTo", String(msg.upTo)]);
      rows.push(["from", labelFor(msg.from)]);
      break;
    case "TruncateWALAck":
      rows.push(["firstIdx", String(msg.firstIdx)]);
      break;
  }
  return rows;
}

// Turn a (node, msg) pair into a one-line narrative. `node` is the
// node whose handler processed the msg, so the phrasing is "X did
// something because of msg". Phrasing favours active voice and elides
// uninteresting fields (e.g., `term` is always 1 in this demo).
export function describeMsg(node: NodeId, msg: Msg): string {
  const at = labelFor(node);
  switch (msg.kind) {
    case "Propose":
      return `${at} forwards tx#${msg.txId}`;
    case "AppendEntries": {
      const n = msg.batch.entries.length;
      if (n === 0) return `${at} ← heartbeat AE (leaderCommit=${msg.leaderCommit})`;
      const idxs = msg.batch.entries.map(e => e.index).join(", ");
      const txs  = msg.batch.entries.map(e => `tx#${e.txId}`).join(", ");
      return `${at} ← AE [${idxs}] (${txs}), leaderCommit=${msg.leaderCommit}`;
    }
    case "AppendResp":
      return `${at} ← ${labelFor(msg.from)} acked matchIdx=${msg.matchIdx}`;
    case "ApplyTrigger":
      return `${at} ← apply trigger upTo=${msg.batch.upTo}`;
    case "ApplyTriggerAck":
      return `${at} ← fsm.PrepareEntries returned (upTo=${msg.batch.upTo})`;
    case "PreparedBatch":
      return `${at} ← prepared batch ready (upTo=${msg.batch.upTo})`;
    case "FsmAck":
      return `${at} ← FSM applied=${msg.batch.upTo}`;
    case "ClientResp":
      return `${at} forwards client response for tx#${msg.txId}`;

    case "ReadTracker":
      return `${at} ← peek next index for tx#${msg.txId}`;
    case "ReadTrackerResp":
      return `${at} ← tracker says next=${msg.nextIndex} (tx#${msg.txId})`;
    case "IncrementTracker":
      return `${at} ← reserve index for tx#${msg.txId}`;
    case "IncrementTrackerResp":
      return `${at} ← tracker reserved index=${msg.nextIndex} for tx#${msg.txId}`;

    case "ReadCache":
      return `${at} ← cache preload check for tx#${msg.txId}`;
    case "ReadCacheResp":
      return `${at} ← cache resp for tx#${msg.txId}`;
    case "ReadPebble":
      return `${at} ← pebble lazy-load for tx#${msg.txId}`;
    case "ReadPebbleResp":
      return `${at} ← pebble resp for tx#${msg.txId}`;

    case "ConsultCache":
      return `${at} ← MirrorPreload upTo=${msg.batch.upTo}`;
    case "CacheResp":
      return `${at} ← cache resp upTo=${msg.batch.upTo}`;
    case "ConsultProcessing":
      return `${at} ← compute / numscript upTo=${msg.batch.upTo}`;
    case "ProcessingResp":
      return `${at} ← processing resp upTo=${msg.batch.upTo}`;
    case "WritePebble":
      return `${at} ← batch.Commit upTo=${msg.batch.upTo}`;
    case "PebbleAck":
      return `${at} ← pebble commit ack upTo=${msg.batch.upTo}`;

    case "WriteWAL":
      return `${at} ← fsync WAL upTo=${msg.batch.upTo}`;
    case "WALAck":
      return `${at} ← WAL fsync ack upTo=${msg.batch.upTo}`;

    case "NotifyLogs":
      return `${at} ← NotifyLogs upTo=${msg.batch.upTo}`;

    case "Compact":
      return `${at} ← compact trigger`;
    case "ReadPersisted":
      return `${at} ← read highestPersistedIdx`;
    case "ReadPersistedResp":
      return `${at} ← pebble.persisted=${msg.upTo}`;
    case "TruncateWAL":
      return `${at} ← truncate WAL upTo=${msg.upTo}`;
    case "TruncateWALAck":
      return `${at} ← WAL truncated, firstIdx=${msg.firstIdx}`;
  }
}

// Long-form description: title + paragraph explaining the protocol
// detail behind a given (node, msg) event. Drives the rich bottom
// banner so the user gets the legacy-style "step.desc" feel back.
//
// `node` is the handler that processed the msg, so phrasing favors
// "X just did Y because Z".
export function describeMsgLong(node: NodeId, msg: Msg): { title: string; desc: string } {
  const at = labelFor(node);
  switch (msg.kind) {
    case "Propose":
      return {
        title: `${at} — Propose tx#${msg.txId}`,
        desc:  `The model carries tx#${msg.txId} (${msg.order.source} → ${msg.order.destination}, ${msg.order.amount} ${msg.order.asset}) through client, gRPC, controller and admission. After preload and tracker reservation, it reaches proposeCh. The leader batches proposals handled in the same tick.`,
      };
    case "AppendEntries": {
      if (msg.batch.entries.length === 0) {
        return {
          title: `${at} — heartbeat AppendEntries`,
          desc:  `Empty AE from the leader carrying the latest leaderCommit=${msg.leaderCommit}. No new entries to fsync — followers can advance their commit index and trigger local FSM apply on previously-replicated entries. This is how committed-but-not-yet-propagated state reaches the followers when there's no fresh traffic.`,
        };
      }
      const idxs = msg.batch.entries.map(e => e.index).join(",");
      return {
        title: `${at} — AppendEntries (${msg.batch.entries.length} entr${msg.batch.entries.length > 1 ? "ies" : "y"})`,
        desc:  `Leader broadcasts indices [${idxs}] with leaderCommit=${msg.leaderCommit}. Receiving followers send fresh entries to their modeled WAL before acknowledging them. Already-known entries are deduplicated and acknowledged without another write. In real Raft this is one batch per Ready emission — drain-all in the scheduler models that "all proposes received this tick collapse into one AE" behavior.`,
      };
    }
    case "AppendResp":
      return {
        title: `${at} — AppendResp(${msg.matchIdx})`,
        desc:  `${labelFor(msg.from)} confirms its WAL is fsync'd through matchIdx=${msg.matchIdx}. The leader updates its matchIdx[${labelFor(msg.from)}] and recomputes quorum (the k-th highest matchIdx for k = quorum size). Crossing a new watermark advances commitIdx. The leader dispatches apply work through its applier and propagates the new commit to followers.`,
      };
    case "ApplyTrigger":
      return {
        title: `${at} — ApplyTrigger(upTo=${msg.batch.upTo})`,
        desc:  `Entries up through index ${msg.batch.upTo} are committed and ready for the deterministic apply path. The raft node hands them off via a cap-1 channel to the applier goroutine, which then calls fsm.PrepareEntries(...). Each apply walks Cache → Processing → Pebble before acking back through the applier.`,
      };
    case "ApplyTriggerAck":
      return {
        title: `${at} — fsm.PrepareEntries returned`,
        desc:  `Synchronous response to the applier's call into the FSM. The cache mutations + Pebble batch have been built (or — in the animation — the cache phase has been kicked off). In the animation, preparation continues after this visual call return. PreparedBatch arrives later, and FsmAck follows the modeled Pebble commit.`,
      };
    case "PreparedBatch":
      return {
        title: `${at} — PreparedBatch(upTo=${msg.batch.upTo})`,
        desc:  `FSM finished PrepareEntries: cache mutations are committed in-memory, the pebble batch is built. The applier sends it through the modeled committer channel. The server commits with pebble.NoSync; crash recovery also depends on the durable Raft WAL.`,
      };
    case "FsmAck":
      return {
        title: `${at} — FsmAck(applied=${msg.batch.upTo})`,
        desc:  `${labelFor(msg.from)}'s FSM finished applying through index ${msg.batch.upTo}. On the leader this triggers ClientResp messages for newly applied transactions. The model advances its next prepare slot when preparation finishes, independently of this commit acknowledgement.`,
      };
    case "ClientResp":
      return {
        title: `${at} — ClientResp(tx#${msg.txId}, ok=${msg.ok})`,
        desc:  `End of the chain. The apply ack walks leader → Admission → Controller → gRPC → Client, arriving at the originating Client to correlate by txId. The client moves the tx from pending to done — the Inflight panel shrinks, History grows.`,
      };

    case "ReadTracker":
      return {
        title: `${at} — IndexTracker.Next()`,
        desc:  `Admission peeks the predicted next Raft index for tx#${msg.txId}. Non-mutating — multiple in-flight preloads can see the same value. The actual reserved index will be taken later via IncrementTracker once cache + pebble preload completes.`,
      };
    case "ReadTrackerResp":
      return {
        title: `${at} — predicted nextIndex=${msg.nextIndex}`,
        desc:  `Tracker returns the predicted Raft index for tx#${msg.txId}. Admission will now consult Cache (CheckCache) + Pebble (lazy-miss load) before reserving the actual index.`,
      };
    case "IncrementTracker":
      return {
        title: `${at} — IndexTracker.Increment(1)`,
        desc:  `The model reserves a predicted Raft index for tx#${msg.txId} by incrementing the tracker. This illustrates Node.Propose pre-incrementing its prediction under the proposal guard before enqueueing. The real tracker can roll back dropped proposals; a prediction is not an assigned Raft index.`,
      };
    case "IncrementTrackerResp":
      return {
        title: `${at} — reserved index=${msg.nextIndex}`,
        desc:  `Tracker reserved index ${msg.nextIndex} for tx#${msg.txId}. Admission can now forward the Propose to the leader; once leader's flush() fires, that tx becomes part of the next AppendEntries batch.`,
      };

    case "ReadCache":
    case "ReadCacheResp":
      return {
        title: `${at} — preload cache check`,
        desc:  `Admission consults the in-memory cache for keys the preloader needs (account volumes, posting metadata). Any miss is filled by a follow-up ReadPebble. The full preload payload is what makes the FSM apply deterministic across nodes — every node sees identical inputs.`,
      };
    case "ReadPebble":
    case "ReadPebbleResp":
      return {
        title: `${at} — preload pebble lazy-load`,
        desc:  `Admission reads from Pebble for keys unresolved by its cache and Bloom checks. A read may use Pebble caches or storage; it does not require an fsync. The values fetched here will be mirrored into Cache by the FSM's MirrorPreload during apply.`,
      };

    case "ConsultCache":
      return {
        title: `${at} — MirrorPreload`,
        desc:  `This model illustrates cache preparation before processing. In the server, MirrorPreload seeds missing Gen0 and Gen1 entries, preserves existing values and matching tombstones, and skips coverage-only entries. These are local function calls.`,
      };
    case "CacheResp":
      return {
        title: `${at} — cache responded`,
        desc:  `Cache acknowledged the modeled preload consult. The FSM schedules the processing phase next.`,
      };
    case "ConsultProcessing":
      return {
        title: `${at} — applyOrder (numscript)`,
        desc:  `FSM hands the entry to the Processing node: numscript execution, posting validation, logId / txId allocation. The resulting mutations land in Gen0 next to the preloaded payload.`,
      };
    case "ProcessingResp":
      return {
        title: `${at} — processing complete`,
        desc:  `Modeled processing is complete. The FSM returns PreparedBatch to the applier, which sends WritePebble through its committer edge. PebbleAck later triggers FsmAck and NotifyLogs.`,
      };
    case "WritePebble":
      return {
        title: `${at} — batch.Commit (NoSync)`,
        desc:  `The applier submits the prepared batch through the modeled committer queue. The server commits with pebble.NoSync, which updates Pebble without waiting for an fsync. Recovery relies on the durable Raft WAL until the main store is synchronized.`,
      };
    case "PebbleAck":
      return {
        title: `${at} — pebble persisted`,
        desc:  `The modeled Pebble commit completed through index ${msg.batch.upTo}. The applier emits FsmAck to Raft and NotifyLogs to subscribers. This acknowledgement does not represent a Pebble fsync.`,
      };

    case "WriteWAL":
      return {
        title: `${at} — wal.Append (fsync)`,
        desc:  `${labelFor(msg.from)} synchronously persists new entries to its local WAL. This is the durability step that gates the AppendResp (followers) or matchIdx[self] update (leader). In real Raft, fsync latency directly bounds proposal throughput.`,
      };
    case "WALAck":
      return {
        title: `${at} — WAL fsync done`,
        desc:  `WAL fsync of ${labelFor(msg.from)} reported up through index ${msg.batch.upTo}. ${node === NODE.leader ? "Leader can now count itself toward quorum." : "Follower can now reply AppendResp."}`,
      };

    case "NotifyLogs":
      return {
        title: `${at} — NotifyLogsCommitted`,
        desc:  `The leader's modeled applier signals the notifier after Pebble commit through index ${msg.batch.upTo}. The notifier fans out to all subscribers — Index Builder, Event Sinks — each of which does its own thing on its own schedule.`,
      };

    case "Compact":
      return {
        title: `${at} — compaction kicked`,
        desc:  `The model compacts automatically every 15 ticks or when explicitly triggered. It uses highestPersistedIdx alone. Production maintenance synchronizes Pebble and also respects the Raft snapshot, apply acknowledgement, and compaction margin.`,
      };
    case "ReadPersisted":
      return {
        title: `${at} — read Pebble.highestPersistedIdx`,
        desc:  `The model reads its Pebble commit watermark. It does not simulate the additional snapshot, Raft apply-acknowledgement, fsync, and margin checks required by production WAL compaction.`,
      };
    case "ReadPersistedResp":
      return {
        title: `${at} — safe floor = ${msg.upTo}`,
        desc:  `The model reports commit progress through index ${msg.upTo} and uses it directly for TruncateWAL. This is a teaching simplification, not evidence that production compaction is safe at that index.`,
      };
    case "TruncateWAL":
      return {
        title: `${at} — wal.Truncate(${msg.upTo})`,
        desc:  `The modeled compactor advances the WAL bounds past index ${msg.upTo}. No files are deleted by this animation.`,
      };
    case "TruncateWALAck":
      return {
        title: `${at} — WAL truncated, firstIdx=${msg.firstIdx}`,
        desc:  `WAL's first-stored index is now ${msg.firstIdx}; everything below was dropped. The Pebble / WAL panel's bounds reflect the new floor.`,
      };
  }
}
