package main

import (
	"time"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

// Hand-tunable knobs. The "t-N:{id}" naming and the generator's roll
// distributions stay inlined at their use sites.

// --- Fleet shape --------------------------------------------------------

// Overridable via MODEL_LEDGERS / MODEL_WORKERS. Tuned for a single-
// node local server.
const (
	defaultLedgers = 4
	defaultWorkers = 6
	// Leave candidate-search slots for the independently dispatched maintenance
	// recovery and one retained ambiguous enable. The search is exponential in
	// outstanding writes.
	maxWorkers = maxCandidateInflight - 2
)

// --- Address space ------------------------------------------------------

// Type-name pool size. Smaller pool → more collisions → more chaos.
const numPrefixes = 25

// Indexes for generation.Choice (uint8 slice). Derived to stay in
// lockstep with numPrefixes.
var typePool = func() []uint8 {
	out := make([]uint8, numPrefixes)
	for i := range out {
		out[i] = uint8(i)
	}

	return out
}()

// Address id range per prefix; small enough for frequent re-touches.
const numIDsPerPrefix = 100

// --- Assets -------------------------------------------------------------

var assets = []string{"USD/2", "EUR/2", "COIN"}

// --- Metadata -----------------------------------------------------------

// Metadata key/value pools, both tiny so concurrent sets of the same
// (address, key) with different values are frequent — last-writer-wins
// ordering is the property the model exists to check.
const numMetaKeys = 4

var metaKeyPool = func() []uint8 {
	out := make([]uint8, numMetaKeys)
	for i := range out {
		out[i] = uint8(i)
	}

	return out
}()

// Value mix spanning words, ints, and bools, written as strings and stored
// verbatim — declared_type is an index hint, not applied on read, so reads
// return exactly these strings. The spread keeps values distinct across keys and
// covers the sized-int boundaries (200, -1/-200, 40000, 5000000000) and a
// leading-zero string (030).
var metaValuePool = []string{
	"v0", "7", "42", "true", "false",
	"200", "-1", "-200", "40000", "5000000000", "030",
}

// Typed-value pools, used alongside metaValuePool so metadata writes exercise
// every MetadataValue wire kind, not just strings. The server stores values
// verbatim (a declared field type is an index hint, not applied on read), so
// each kind must round-trip unchanged. Small pools keep same-key collisions
// frequent. Values straddle the sized-int boundaries and include zero, negative,
// and pre-1970 datetimes.
var (
	metaIntPool          = []int64{0, 1, -1, 42, -200, 5000000000}
	metaUintPool         = []uint64{0, 1, 42, 200, 40000, 5000000000}
	metaDatetimePool     = []int64{0, 1, -1000000, 1700000000000000} // microseconds since the Unix epoch
	metaNullOriginalPool = []string{"", "null", "030"}
)

// Field types declared by SetMetadataFieldType (string, bool, datetime, and
// every signed/unsigned int width), exercising the schema declare/retype apply
// path across the full MetadataType set.
var metaTypePool = []commonpb.MetadataType{
	commonpb.MetadataType_METADATA_TYPE_STRING,
	commonpb.MetadataType_METADATA_TYPE_INT64,
	commonpb.MetadataType_METADATA_TYPE_BOOL,
	commonpb.MetadataType_METADATA_TYPE_UINT64,
	commonpb.MetadataType_METADATA_TYPE_INT8,
	commonpb.MetadataType_METADATA_TYPE_INT16,
	commonpb.MetadataType_METADATA_TYPE_INT32,
	commonpb.MetadataType_METADATA_TYPE_UINT8,
	commonpb.MetadataType_METADATA_TYPE_UINT16,
	commonpb.MetadataType_METADATA_TYPE_UINT32,
	commonpb.MetadataType_METADATA_TYPE_DATETIME,
}

// Targets whose metadata schema the model tracks.
var metaTargetPool = []commonpb.TargetType{
	commonpb.TargetType_TARGET_TYPE_ACCOUNT,
	commonpb.TargetType_TARGET_TYPE_LEDGER,
	commonpb.TargetType_TARGET_TYPE_TRANSACTION,
}

// --- Transaction back-pressure ------------------------------------------

// Each transaction the model tracks keeps a unique reference forever (they stay
// addressable, so they can't be pruned without breaking future reads), so the
// reference/metadata maps would grow without bound. New-transaction emission
// tapers with a ledger's committed-transaction count and stops past txEmitStop,
// shifting the workload toward exercising existing transactions. The cap keeps
// clone cost in the serialization search comparable to the volume table
// (numPrefixes*numIDsPerPrefix*len(assets) cells per ledger). Drain/transient
// transactions set no reference, so they are untracked and not gated here.
const (
	txEmitFull  = 500  // below this count: always create new transactions
	txEmitTaper = 2000 // below this: nominally half the time
	txEmitStop  = 4000 // below this: nominally 1-in-8; at or above: stop creating new ones
)

// --- Idempotency replay -------------------------------------------------

// A generated bulk becomes a replayable original — stamped with a tracked
// idempotency key so runReplay can re-send it — with nominal weight
// 1/replayTrackOneIn, but only while the registry has room. Capping the count
// of tracked keys bounds the model's frozen idempotency map, which is never
// evicted (the model assumes an infinite TTL).
const replayTrackOneIn = 4

// Max remembered replayable bulks. The server's idempotency TTL (24h default,
// unset in the antithesis cluster) dwarfs any run, so keys frozen early stay
// replayable throughout — including across a restore cycle, which is the point.
// Bounds the model's never-evicted frozen map; kept well under the transaction
// log the search already clones/hashes each fold, so it is not the cost driver.
const replayRegistryCap = 2048

// Once the registry is non-empty, a generated bulk reuses a committed key with
// its own (different) body — forcing an IDEMPOTENCY_KEY_CONFLICT — with
// nominal weight 1/replayConflictOneIn; Hegel controls actual frequencies.
const replayConflictOneIn = 32

// --- Worker pacing ------------------------------------------------------

// Workers run unpaced: each iteration blocks on a full RPC round-trip, and the
// incoming channel back-pressures dispatch when the processor falls behind.

// Worker → processor channel cap, well above steady-state inflight.
const incomingBuffer = 256

// Maximum maintenance window before an independently dispatched disable.
const maintenanceMaxWindow = 3 * time.Second

// --- Index readiness poller ---------------------------------------------

// Base interval between per-replica index-readiness reconciliations. Short so a
// freshly created (or restore-rebuilt) index is promoted to active — where the
// model then requires its queries to return results — soon after it goes live.
const indexPollInterval = 2 * time.Second

// --- Restore cycle ------------------------------------------------------

// Poll cadence while waiting for the driver to fully drain before a backup.
const quiescePoll = 25 * time.Millisecond

// Poll cadence while waiting for the external orchestrator to finish a restore.
const restorePoll = 200 * time.Millisecond

// Default hard cap (seconds) on one restore cycle when MODEL_RESTORE_TIMEOUT is
// unset. The cap is a lease: a dead orchestrator cannot park workers forever.
// A k8s restore (cluster teardown, download, rejoin — under fault injection)
// takes far longer than the local single-node swap, so the environment sets it.
const defaultRestoreTimeoutSecs = 180

// Base restore-cycle interval (seconds) when MODEL_RESTORE_INTERVAL is unset.
const defaultRestoreIntervalSecs = 90
