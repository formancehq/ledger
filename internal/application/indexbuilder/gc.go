package indexbuilder

import (
	"fmt"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

// parseScopedReverseMapKey decodes k and asserts it belongs to (ledger, ns).
// Its sole caller scans an exact (ledger, namespace, field, version) prefix.
// Divergence in ledger or namespace therefore means the stored key or range
// contract is corrupt, not a runtime condition. Per invariant #7 it fails
// loudly; the caller separately asserts the field and version before rewriting.
func parseScopedReverseMapKey(k []byte, ledger, ns string) (readstore.ParsedReverseMapKey, error) {
	rk, err := readstore.ParseReverseMapKey(k)
	if err != nil {
		return readstore.ParsedReverseMapKey{}, err
	}

	if rk.Ledger != ledger || rk.Namespace != ns {
		return readstore.ParsedReverseMapKey{}, fmt.Errorf("invariant: rmap key %x decoded to ledger %q ns %q, expected %q/%q", k, rk.Ledger, rk.Namespace, ledger, ns)
	}

	return rk, nil
}

// gcVersionAt purges every readstore key tied to (ledger, ns, metaKey,
// version) with one DeleteRange per keyspace.
//
// The forward and eidx keyspaces have a clean per-version prefix
// (MetadataIndexPrefixV / EntityExistsKeyPrefixV) so DeleteRange is
// the natural primitive. Reverse-map rows use the same field/version-first
// ordering, so their entity rows form one contiguous range too.
//
// All mutations land on the caller's batch — the caller decides when to
// commit, typically alongside the atomic switch.
func (b *Builder) gcVersionAt(batch *dal.WriteSession, kb *dal.KeyBuilder, ledger, ns, metaKey string, version uint32) error {
	fwdPrefix := readstore.MetadataIndexPrefixV(kb, ledger, ns, metaKey, version)
	fwdUpper := readstore.IncrementBytes(fwdPrefix)

	if err := batch.DeleteRangeNoSync(fwdPrefix, fwdUpper); err != nil {
		return fmt.Errorf("gc forward index at v=%d: %w", version, err)
	}

	eidxPrefix := readstore.EntityExistsKeyPrefixV(kb, ledger, ns, metaKey, version)
	eidxUpper := readstore.IncrementBytes(eidxPrefix)

	if err := batch.DeleteRangeNoSync(eidxPrefix, eidxUpper); err != nil {
		return fmt.Errorf("gc eidx at v=%d: %w", version, err)
	}

	return b.gcReverseMapVersion(batch, kb, ledger, ns, metaKey, version)
}

// gcReverseMapVersion deletes the contiguous rmap range for exactly one
// (ledger, namespace, metadata field, version). The entity suffix deliberately
// comes last in the physical key so maintenance never scans unrelated fields
// or versions.
func (b *Builder) gcReverseMapVersion(batch *dal.WriteSession, kb *dal.KeyBuilder, ledger, ns, metaKey string, version uint32) error {
	rmapPrefix := readstore.ReverseMapVersionPrefix(kb, ledger, ns, metaKey, version)
	upper := readstore.IncrementBytes(rmapPrefix)

	if err := batch.DeleteRangeNoSync(rmapPrefix, upper); err != nil {
		return fmt.Errorf("gc rmap at v=%d: %w", version, err)
	}

	return nil
}

// purgeOrphanVersions reclaims read-store entries that don't belong
// to either (current_version, pending_version) for any indexed
// metadata field. Called once at boot, after IndexVersionState is
// restored from disk.
//
// A version the state still names — current, pending, or the retained
// previous one (retirePrevious purges that one once its gate opens) — is
// live and skipped. Everything else is an orphan: a re-retype that bumped
// pending past an in-flight rewrite, a snapshot install that left stale
// version data. Each orphan version is purged via gcVersionAt — DeleteRange
// is a cheap tombstone even when the range is already empty, so the scan is
// safe to run unconditionally.
//
// Cost: iterate versions 1..max(current, pending, previous), skipping the
// live ones, and queue three range tombstones for each orphan version. It is
// independent of the number of reverse-map rows in the ledger.
func (b *Builder) purgeOrphanVersions() error {
	if b.indexVersions == nil {
		return nil
	}

	kb := dal.NewKeyBuilder()

	for ledgerName, inner := range b.indexVersions {
		cfg := b.ledgerConfig(ledgerName)
		if cfg == nil {
			continue
		}

		for canonical, state := range inner {
			idx, ok := cfg.byCanonical[canonical]
			if !ok || idx.GetId() == nil {
				continue
			}

			meta, ok := idx.GetId().GetKind().(*commonpb.IndexID_Metadata)
			if !ok || meta.Metadata == nil {
				// Only metadata indexes are versioned today. Builtin
				// indexes never carry a forward_encoding_version, so any
				// IndexVersionState pointing at one is itself stale.
				continue
			}

			ns := namespaceForTarget(meta.Metadata.GetTarget())
			if ns == "" {
				continue
			}

			metaKey := meta.Metadata.GetKey()

			maxV := max(state.CurrentVersion, state.PendingVersion, state.PreviousVersion)
			if maxV == 0 {
				continue
			}

			batch := b.readStore.NewBatch()

			var purged []uint32

			for v := uint32(1); v <= maxV; v++ {
				if v == state.CurrentVersion || v == state.PendingVersion || v == state.PreviousVersion {
					continue
				}

				if err := b.gcVersionAt(batch, kb, ledgerName, ns, metaKey, v); err != nil {
					_ = batch.Cancel()

					return err
				}

				purged = append(purged, v)
			}

			if len(purged) == 0 {
				_ = batch.Cancel()

				continue
			}

			if err := batch.Commit(); err != nil {
				return fmt.Errorf("committing orphan purge for %s/%s: %w", ledgerName, canonical, err)
			}

			b.logger.WithFields(map[string]any{
				"ledger":   ledgerName,
				"field":    metaKey,
				"current":  state.CurrentVersion,
				"pending":  state.PendingVersion,
				"previous": state.PreviousVersion,
				"purged":   purged,
			}).Infof("Purged orphan index versions")
		}
	}

	return nil
}

// eventGCKeyBudget bounds how many event keys one tick's GC pass visits per
// zone — enough to keep up with sustained metadata churn (the walk runs ~10
// times a second) while keeping each pass well under the tick interval.
const eventGCKeyBudget = 4096

type eventGCZoneFunc func(zone byte, resume []byte, watermark uint64, budget int) (changed int, next []byte, err error)

type eventGCCycleState struct {
	active    bool
	completed bool
	resume    []byte

	cycleWatermark  uint64
	cycleWriteEpoch uint64

	completedWatermark  uint64
	completedWriteEpoch uint64
}

func (b *Builder) gcEventZone(zone byte, resume []byte, watermark uint64, budget int) (int, []byte, error) {
	if b.eventGCZone != nil {
		return b.eventGCZone(zone, resume, watermark, budget)
	}

	return readstore.GCEventZone(b.readStore.DB(), zone, resume, watermark, budget)
}

func (b *Builder) eventGCCycle(zone byte) *eventGCCycleState {
	if b.eventGCCycles == nil {
		b.eventGCCycles = make(map[byte]*eventGCCycleState, 4)
	}

	state := b.eventGCCycles[zone]
	if state == nil {
		state = &eventGCCycleState{}
		b.eventGCCycles[zone] = state
	}

	return state
}

// flushWriteBatch couples event-GC scheduling to the actual commit boundary:
// zone dirtiness is captured before Flush resets the batch, but write epochs
// advance only after that commit succeeds. Cancelled, failed and event-free
// batches therefore cannot schedule a spurious sweep.
func (b *Builder) flushWriteBatch() error {
	eventZones := b.wb.EventZones()
	if err := b.wb.Flush(); err != nil {
		return err
	}

	if b.eventGCWriteEpoch == nil {
		b.eventGCWriteEpoch = make(map[byte]uint64, 4)
	}

	for _, zone := range []byte{readstore.PrefixMetadataIndex, readstore.PrefixEntityExists, readstore.PrefixAccountByAsset, readstore.PrefixAssetByAccount} {
		if eventZones.Has(zone) {
			b.eventGCWriteEpoch[zone]++
		}
	}

	return nil
}

// runEventGC advances edge-triggered reclamation of superseded event zones by one budgeted slice per active zone. A completed zone
// stays idle until either the lease-bounded watermark or that zone's committed
// write epoch advances.
//
// The fold cursor is only a proposal: BeginGC lowers it to the minimum live
// pin and publishes the result as the registry's reclaim floor, under the
// same lock that admits new leases. A reader whose pin is already registered
// keeps its history; one that arrives afterwards with a lower pin is refused
// and re-pins. Nothing here may assume a future pin is at least the fold
// cursor — a pin is read from a handle that can be arbitrarily older.
func (b *Builder) runEventGC(cursor uint64) {
	watermark := b.readStore.Leases().BeginGC(cursor)
	if watermark == 0 {
		return
	}

	for _, zone := range []byte{readstore.PrefixMetadataIndex, readstore.PrefixEntityExists, readstore.PrefixAccountByAsset, readstore.PrefixAssetByAccount} {
		state := b.eventGCCycle(zone)
		writeEpoch := b.eventGCWriteEpoch[zone]

		if !state.active {
			covered := state.completed &&
				watermark <= state.completedWatermark &&
				writeEpoch <= state.completedWriteEpoch
			if covered {
				continue
			}

			state.active = true
			state.resume = nil
			state.cycleWatermark = watermark
			state.cycleWriteEpoch = writeEpoch
		}

		changed, next, err := b.gcEventZone(zone, state.resume, state.cycleWatermark, eventGCKeyBudget)
		if err != nil {
			// One zone failing says nothing about the other; sweeping it is
			// what keeps the surviving zone from growing without bound. Keep
			// this zone's exact cycle tuple and resume key for its retry.
			b.logger.Errorf("event GC pass on zone %#x failed: %v", zone, err)

			continue
		}

		state.resume = next
		if next == nil {
			state.active = false
			state.completed = true
			state.completedWatermark = state.cycleWatermark
			state.completedWriteEpoch = state.cycleWriteEpoch
		}

		if changed > 0 {
			b.logger.Debugf("event GC changed %d index rows in zone %#x", changed, zone)
		}
	}
}
