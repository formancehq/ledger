// +gobra

package state

// maxIdempotencyUint64 is math.MaxUint64 as a self-contained constant so Gobra
// verifies this file directly without needing external stdlib stubs.
const maxIdempotencyUint64 uint64 = 18446744073709551615

// IdempotencyDecision classifies how the FSM handles an incoming keyed proposal
// given the currently visible idempotency record.
type IdempotencyDecision uint8

const (
	// IdempotencyDecisionFresh allows the proposal to execute its business
	// handlers because no live prior outcome exists for the key.
	IdempotencyDecisionFresh IdempotencyDecision = 0
	// IdempotencyDecisionConflict rejects the proposal because a live prior
	// outcome exists for the key with a different proposal hash.
	IdempotencyDecisionConflict IdempotencyDecision = 1
	// IdempotencyDecisionReplayFailure replays a live frozen business failure
	// without re-executing handlers or writing a new audit entry.
	IdempotencyDecisionReplayFailure IdempotencyDecision = 2
	// IdempotencyDecisionReplaySuccess replays a live committed log sequence
	// without re-executing handlers or writing a new audit entry.
	IdempotencyDecisionReplaySuccess IdempotencyDecision = 3
)

// IdempotencyExpired reports whether a frozen outcome with the given absolute
// expires_at has expired as of nowMicros. expires_at == 0 means never expire.
// The expiry is stored per outcome — frozen from the committed policy TTL at
// write time — so this decision reads no node-local configuration and is
// identical on every node. Shared with the backup restore path so its overwrite
// guard uses the same rule as the FSM.
//
//nolint:godot // Gobra contract block cannot end with a period.
/*@
pure
decreases
ensures res == (expiresAt != 0 && nowMicros >= expiresAt)
@*/
func IdempotencyExpired(expiresAt, nowMicros uint64) (res bool) {
	return expiresAt != 0 && nowMicros >= expiresAt
}

// IdempotencyEvicted reports whether an outcome with the given expires_at has
// been removed by a committed IdempotencyEviction whose high-water cutoff is
// cutoffMicros. It is the same frontier test as IdempotencyExpired but against
// the replicated eviction cutoff (committed FSM state) rather than the HLC —
// which an eviction, being a technical-only proposal, never advances. The
// preload re-injection gate uses this so it identifies an evicted outcome from
// the eviction that removed it, not by inferring expiry from the order clock.
// expires_at == 0 (never-expire) is never evicted.
//
//nolint:godot // Gobra contract block cannot end with a period.
/*@
pure
decreases
ensures res == IdempotencyExpired(expiresAt, cutoffMicros)
ensures expiresAt == 0 ==> !res
@*/
func IdempotencyEvicted(expiresAt, cutoffMicros uint64) (res bool) {
	return IdempotencyExpired(expiresAt, cutoffMicros)
}

// IdempotencyExpiresAt returns the absolute expiry (HLC micros) an outcome frozen
// at createdAt receives under a policy TTL of ttlMicros. ttlMicros == 0 yields 0
// (never expires); an addition that would overflow uint64 saturates to the
// maximum, keeping the value finite and deterministic on every node.
//
// The overflow check is written before the addition rather than relying on
// unsigned wraparound so Gobra --overflow proves the absence of any uint64
// overflow, making Gobra's integer model sound with respect to Go's runtime.
//
//nolint:godot // Gobra contract block cannot end with a period.
/*@
decreases
requires 0 <= createdAt && createdAt <= maxIdempotencyUint64
requires 0 <= ttlMicros && ttlMicros <= maxIdempotencyUint64
ensures 0 <= res && res <= maxIdempotencyUint64
ensures ttlMicros == 0 ==> res == 0
ensures ttlMicros > 0 && createdAt <= maxIdempotencyUint64-ttlMicros ==> res == createdAt+ttlMicros
ensures ttlMicros > 0 && createdAt > maxIdempotencyUint64-ttlMicros ==> res == maxIdempotencyUint64
ensures ttlMicros > 0 ==> res >= createdAt && res != 0
ensures (ttlMicros == 0 || createdAt < maxIdempotencyUint64) ==> !IdempotencyExpired(res, createdAt)
@*/
func IdempotencyExpiresAt(createdAt, ttlMicros uint64) (res uint64) {
	if ttlMicros == 0 {
		return 0
	}

	if createdAt > maxIdempotencyUint64-ttlMicros {
		return maxIdempotencyUint64
	}

	return createdAt + ttlMicros
}

// IdempotencyPreloadCandidateValid reports whether a preloaded idempotency
// entry carries an outcome and has not been removed by a committed eviction.
// Checked before IdempotencyStore.Get so rejected entries avoid hashing the key.
//
//nolint:godot // Gobra contract block cannot end with a period.
/*@
pure
decreases
ensures !hasOutcome ==> !res
ensures IdempotencyEvicted(expiresAt, evictionCutoff) ==> !res
ensures res == (hasOutcome && !IdempotencyEvicted(expiresAt, evictionCutoff))
@*/
func IdempotencyPreloadCandidateValid(hasOutcome bool, expiresAt, evictionCutoff uint64) (res bool) {
	return hasOutcome && !IdempotencyEvicted(expiresAt, evictionCutoff)
}

// IdempotencyShouldPreload decides whether a preloaded idempotency entry from a
// proposal's execution plan may be installed into the in-memory bridge map.
//
// Three guards protect at-most-once execution and cross-node determinism:
//   - empty/incomplete entries (!hasOutcome) are never installed;
//   - entries already removed by a committed IdempotencyEviction are never
//     resurrected into the bridge map;
//   - stale entries (createdAt < existingCreatedAt) never overwrite a newer
//     outcome already present in the bridge map.
//
//nolint:godot // Gobra contract block cannot end with a period.
/*@
pure
decreases
ensures !hasOutcome ==> !res
ensures IdempotencyEvicted(expiresAt, evictionCutoff) ==> !res
ensures hasExisting && createdAt < existingCreatedAt ==> !res
ensures res == (IdempotencyPreloadCandidateValid(hasOutcome, expiresAt, evictionCutoff) && (!hasExisting || createdAt >= existingCreatedAt))
@*/
func IdempotencyShouldPreload(
	hasOutcome bool,
	createdAt, expiresAt, evictionCutoff uint64,
	hasExisting bool,
	existingCreatedAt uint64,
) (res bool) {
	return IdempotencyPreloadCandidateValid(hasOutcome, expiresAt, evictionCutoff) &&
		(!hasExisting || createdAt >= existingCreatedAt)
}

// IdempotencyClassify maps the visible idempotency record at apply time to the
// exact FSM handling decision: fresh execution, conflict rejection, failure
// replay, or success replay.
//
//nolint:godot // Gobra contract block cannot end with a period.
/*@
decreases
ensures (!hasStored || IdempotencyExpired(storedExpiresAt, nowMicros)) ==> res == IdempotencyDecisionFresh
ensures (hasStored && !IdempotencyExpired(storedExpiresAt, nowMicros) && !hashMatches) ==> res == IdempotencyDecisionConflict
ensures (hasStored && !IdempotencyExpired(storedExpiresAt, nowMicros) && hashMatches && storedHasFailure) ==> res == IdempotencyDecisionReplayFailure
ensures (hasStored && !IdempotencyExpired(storedExpiresAt, nowMicros) && hashMatches && !storedHasFailure) ==> res == IdempotencyDecisionReplaySuccess
ensures (hasStored && !IdempotencyExpired(storedExpiresAt, nowMicros)) ==> res != IdempotencyDecisionFresh
@*/
func IdempotencyClassify(
	hasStored bool,
	storedExpiresAt, nowMicros uint64,
	hashMatches, storedHasFailure bool,
) (res IdempotencyDecision) {
	if !hasStored || IdempotencyExpired(storedExpiresAt, nowMicros) {
		return IdempotencyDecisionFresh
	}

	if !hashMatches {
		return IdempotencyDecisionConflict
	}

	if storedHasFailure {
		return IdempotencyDecisionReplayFailure
	}

	return IdempotencyDecisionReplaySuccess
}

// ShouldFreezeIdempotencyFailure decides whether recordIdempotencyFailure may
// persist a frozen business rejection under an idempotency key.
//
// It returns false when there is no key, when the failure is already a replay,
// when the failure kind is not freezable, or when a live (non-expired) outcome
// already occupies the key (preserving the original outcome on conflict).
//
//nolint:godot // Gobra contract block cannot end with a period.
/*@
pure
decreases
ensures !hasKey ==> !res
ensures isReplayedFailure ==> !res
ensures !isFreezable ==> !res
ensures (hasExisting && !IdempotencyExpired(existingExpiresAt, nowMicros)) ==> !res
ensures res == (hasKey && !isReplayedFailure && isFreezable && (!hasExisting || IdempotencyExpired(existingExpiresAt, nowMicros)))
@*/
func ShouldFreezeIdempotencyFailure(
	hasKey, isReplayedFailure, isFreezable bool,
	hasExisting bool,
	existingExpiresAt, nowMicros uint64,
) (res bool) {
	return hasKey &&
		!isReplayedFailure &&
		isFreezable &&
		(!hasExisting || IdempotencyExpired(existingExpiresAt, nowMicros))
}
