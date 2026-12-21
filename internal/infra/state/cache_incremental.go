package state

import (
	"encoding/binary"
	"fmt"

	"github.com/cockroachdb/pebble/v2"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/pkg/kv"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// Cache values start with an 8-byte LE collision tag and a flag. Flags 0
// and 1 retain the unbound live/tombstone layout. Flags 2 and 3 mark canonical
// account entries and add an 8-byte LE birth before the live protobuf payload.
// Flags 4 and 5 mark account entries without a birth.
const (
	cacheValueFlagLive           byte = 0x00
	cacheValueFlagTombstone      byte = 0x01
	cacheValueFlagBirth          byte = 0x02
	cacheValueFlagUnboundAccount byte = 0x04
	cacheValueHeaderLen               = 9
	cacheValueBirthHeaderLen          = cacheValueHeaderLen + 8
)

func accountCacheType(cacheType byte) bool {
	return cacheType == dal.SubAttrVolume || cacheType == dal.SubAttrMetadata
}

// fillCacheKey builds a 0xFF cache key on the stack and returns it.
// Format: [0xFF][genByte][cacheType][16-byte U128] = 19 bytes.
func fillCacheKey(genByte, cacheType byte, id attributes.U128) [3 + 16]byte {
	var buf [3 + 16]byte
	buf[0] = dal.ZoneCache
	buf[1] = genByte
	buf[2] = cacheType
	copy(buf[3:], id[:])

	return buf
}

// writeCacheRaw reuses batch.CacheBuffer. Pebble copies the value into its
// repr buffer. Tombstones carry only the header, including the birth if bound.
func writeCacheRaw(batch *dal.WriteSession, genByte, cacheType byte, id attributes.U128, tag uint64, deleted bool, valueBytes []byte, birth kv.Optional[uint64]) error {
	headerLen := cacheValueHeaderLen
	flag := cacheValueFlagLive
	if birth.IsDefined() {
		headerLen = cacheValueBirthHeaderLen
		flag |= cacheValueFlagBirth
	} else if accountCacheType(cacheType) {
		flag |= cacheValueFlagUnboundAccount
	}
	needed := headerLen
	if deleted {
		flag |= cacheValueFlagTombstone
	} else {
		needed += len(valueBytes)
	}

	if cap(batch.CacheBuffer) >= needed {
		batch.CacheBuffer = batch.CacheBuffer[:needed]
	} else {
		batch.CacheBuffer = make([]byte, needed)
	}

	binary.LittleEndian.PutUint64(batch.CacheBuffer, tag)
	batch.CacheBuffer[8] = flag
	if birth.IsDefined() {
		binary.LittleEndian.PutUint64(batch.CacheBuffer[cacheValueHeaderLen:], birth.Value())
	}
	if !deleted {
		copy(batch.CacheBuffer[headerLen:], valueBytes)
	}

	key := fillCacheKey(genByte, cacheType, id)

	return batch.Set(key[:], batch.CacheBuffer, pebble.NoSync)
}

// writeCacheTombstone writes to Gen0, shadowing any matching Gen1 value.
func writeCacheTombstone(batch *dal.WriteSession, genByte, cacheType byte, id attributes.U128, tag uint64, birth kv.Optional[uint64]) error {
	if err := writeCacheRaw(batch, genByte, cacheType, id, tag, true, nil, birth); err != nil {
		return fmt.Errorf("writing cache tombstone: %w", err)
	}

	return nil
}

type cacheRowWriter func(batch *dal.WriteSession, genByte byte, id attributes.U128, tag uint64, deleted bool, raw []byte) error

func ordinaryCacheRow(cacheType byte) cacheRowWriter {
	return func(batch *dal.WriteSession, genByte byte, id attributes.U128, tag uint64, deleted bool, raw []byte) error {
		return writeCacheRaw(batch, genByte, cacheType, id, tag, deleted, raw, kv.None[uint64]())
	}
}

// mergeAttributeRows writes primary attributes and their cache mirrors,
// reusing the marshaled payload returned by attr.Set.
func mergeAttributeRows[K attributes.Key, V proto.Message](
	attr *attributes.Attribute[V],
	batch *dal.WriteSession,
	genByte byte,
	updates []attributes.Update[K, V],
	writeRow cacheRowWriter,
) error {
	for _, u := range updates {
		valueBytes, err := attr.Set(batch, u.CanonicalKey, u.New)
		if err != nil {
			return err
		}

		if err := writeRow(batch, genByte, u.ID, u.Tag, false, valueBytes); err != nil {
			return err
		}
	}

	return nil
}

// flushAttributeAndCache writes a pre-computed batch of attribute updates and
// deletions to ZoneAttributes (0xF1) + ZoneCache (0xFF), and tracks the
// canonical keys for bloom updates when bloomSlice is non-nil. It is the
// Pebble-write half of mergeAndTrackBloom — the in-memory overlay merge
// (derived.Merge()) is the caller's responsibility, so callers can interleave
// overlay merges with the
// cross-attribute side effects (counter aggregation, etc.) and still flush
// in zone+sub-prefix monotone order.
func flushAttributeAndCache[K attributes.Key, V proto.Message](
	attr *attributes.Attribute[V],
	batch *dal.WriteSession,
	genByte byte,
	cacheType byte,
	updates []attributes.Update[K, V],
	deletions []attributes.Deletion[K],
	bloomSlice *[]attributes.U128,
	label string,
) error {
	return flushAttributeRows(attr, batch, genByte, updates, deletions, bloomSlice, label, ordinaryCacheRow(cacheType))
}

func flushAttributeRows[K attributes.Key, V proto.Message](
	attr *attributes.Attribute[V],
	batch *dal.WriteSession,
	genByte byte,
	updates []attributes.Update[K, V],
	deletions []attributes.Deletion[K],
	bloomSlice *[]attributes.U128,
	label string,
	writeRow cacheRowWriter,
) error {
	if err := mergeAttributeRows(attr, batch, genByte, updates, writeRow); err != nil {
		return fmt.Errorf("failed merging %s attributes: %w", label, err)
	}

	if bloomSlice != nil {
		for _, update := range updates {
			*bloomSlice = append(*bloomSlice, update.ID)
		}
	}

	for _, deletion := range deletions {
		if err := attr.Delete(batch, deletion.CanonicalKey); err != nil {
			return fmt.Errorf("failed deleting %s attribute: %w", label, err)
		}

		if err := writeRow(batch, genByte, deletion.ID, deletion.Tag, true, nil); err != nil {
			return fmt.Errorf("failed writing %s cache tombstone: %w", label, err)
		}
	}

	return nil
}

// writeCacheRotation writes the 0xFF metadata and purges old gen1 data on a cache generation rotation.
// Must be called AFTER CheckRotationNeeded (which performs the in-memory rotation),
// so CurrentGeneration() and BaseIndex reflect the post-rotation state.
func writeCacheRotation(batch *dal.WriteSession, currentGeneration uint64, baseIndexGen0, baseIndexGen1 uint64) error {
	newGenByte := byte(currentGeneration % 2)
	gen1Byte := byte((currentGeneration + 1) % 2)

	// 1. Purge old gen1 data (same byte position as new gen0).
	clearStart := []byte{dal.ZoneCache, newGenByte}
	clearEnd := []byte{dal.ZoneCache, newGenByte + 1}

	if err := batch.DeleteRangeNoSync(clearStart, clearEnd); err != nil {
		return fmt.Errorf("clearing old gen1 cache data: %w", err)
	}

	// 2. Global cache snapshot meta.
	if err := batch.SetProto(
		[]byte{dal.ZoneCache, dal.SubCacheMeta},
		&raftcmdpb.CacheSnapshotMeta{CurrentGeneration: currentGeneration},
	); err != nil {
		return fmt.Errorf("updating cache snapshot meta: %w", err)
	}

	// 3. New gen0 metadata (empty generation).
	if err := batch.SetProto(
		[]byte{dal.ZoneCache, newGenByte, dal.SubCacheGenMeta},
		&raftcmdpb.CacheGenerationMeta{BaseIndex: baseIndexGen0},
	); err != nil {
		return fmt.Errorf("updating gen0 meta: %w", err)
	}

	// 4. Gen1 metadata (old gen0 entries, now at gen1Byte).
	if err := batch.SetProto(
		[]byte{dal.ZoneCache, gen1Byte, dal.SubCacheGenMeta},
		&raftcmdpb.CacheGenerationMeta{BaseIndex: baseIndexGen1},
	); err != nil {
		return fmt.Errorf("updating gen1 meta: %w", err)
	}

	return nil
}
