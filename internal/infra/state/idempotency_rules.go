// +gobra

package state

// maxIdempotencyUint64 is math.MaxUint64 as a self-contained constant so Gobra
// verifies this file directly without needing external stdlib stubs.
const maxIdempotencyUint64 uint64 = 18446744073709551615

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
