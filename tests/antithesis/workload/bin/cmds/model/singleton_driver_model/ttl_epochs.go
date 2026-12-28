package main

import (
	"fmt"
	"slices"
)

// ttlEpochs holds the idempotency TTLs the cluster policy can take, in the
// order the driver requested them, and the audit sequences observed under
// each. The policy only moves forward, so the entries stamped under one TTL
// all precede the entries stamped under any later one. A requested TTL that
// never commits leaves its epoch empty. TTLs are never reused, so the TTL an
// entry carries names its epoch.
type ttlEpochs struct {
	ttls []uint64
	seen []seqRange
}

type seqRange struct {
	set      bool
	min, max uint64
}

func newTTLEpochs(initial uint64) ttlEpochs {
	return ttlEpochs{ttls: []uint64{initial}, seen: []seqRange{{}}}
}

func (t *ttlEpochs) add(ttl uint64) {
	t.ttls = append(t.ttls, ttl)
	t.seen = append(t.seen, seqRange{})
}

// observe records a keyed audit entry stamped with ttl at seq, or returns why
// no policy history explains it.
func (t *ttlEpochs) observe(seq, ttl uint64) string {
	epoch := slices.Index(t.ttls, ttl)
	if epoch < 0 {
		return fmt.Sprintf("ttl %d is none of the policy's TTLs %v", ttl, t.ttls)
	}

	for i, r := range t.seen {
		switch {
		case !r.set:
		case i < epoch && r.max > seq:
			return fmt.Sprintf("ttl %d at sequence %d precedes sequence %d stamped with the earlier ttl %d", ttl, seq, r.max, t.ttls[i])
		case i > epoch && r.min < seq:
			return fmt.Sprintf("ttl %d at sequence %d follows sequence %d stamped with the later ttl %d", ttl, seq, r.min, t.ttls[i])
		}
	}

	r := &t.seen[epoch]
	if !r.set {
		*r = seqRange{set: true, min: seq, max: seq}
	} else {
		r.min, r.max = min(r.min, seq), max(r.max, seq)
	}

	return ""
}

// entryTTL is the TTL a keyed entry was stamped with: its expiry less its own
// timestamp, or zero when it never expires.
func entryTTL(e auditEntry) (uint64, bool) {
	if e.idemExpiry == 0 {
		return 0, true
	}
	if e.idemExpiry <= e.timestamp {
		return 0, false
	}

	return e.idemExpiry - e.timestamp, true
}

// auditExpiryViolation checks a served entry's idempotency expiry: none
// without a key, and otherwise the timestamp plus a TTL the policy held at
// that point of the audit order. Caller holds c.mu.
func (c *Checker) auditExpiryViolation(e auditEntry) string {
	if e.idemKey == "" {
		if e.idemExpiry != 0 {
			return fmt.Sprintf("entry without a key expires at %d", e.idemExpiry)
		}

		return ""
	}

	ttl, ok := entryTTL(e)
	if !ok {
		return fmt.Sprintf("expires_at %d is not after timestamp %d", e.idemExpiry, e.timestamp)
	}

	return c.ttlEpochs.observe(e.seq, ttl)
}
