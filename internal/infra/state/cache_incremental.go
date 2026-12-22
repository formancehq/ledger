package state

import (
	"encoding/binary"
	"fmt"

	"github.com/cockroachdb/pebble/v2"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// Cache value format:
//
//	[8-byte tag LE][1-byte tombstone flag][raw value proto bytes]
//
// The tag is the U128-collision fingerprint from the attribute system.
// The flag byte at offset 8 is 0x00 for a live entry and 0x01 for a
// tombstone (no trailing bytes for tombstones — uniform 9-byte rows).
// The raw value bytes are the same proto bytes written to the attributes
// zone; attr.Set returns the marshaled bytes, avoiding a second marshal.
//
// An explicit flag byte is required because some attribute protos legitimately
// marshal to zero bytes (presence-only markers, all-default scalars, unset
// oneofs). Using len(value) == 0 as the tombstone signal would silently
// resurrect such live entries as tombstones on restore (EN-1377).

const (
	cacheValueFlagLive      byte = 0x00
	cacheValueFlagTombstone byte = 0x01
	// cacheValueHeaderLen is the size of [tag 8][flag 1].
	// Every cache value is at least this size.
	cacheValueHeaderLen = 9
)

const cacheKeyLen = dal.BucketPrefixSize + 3 + 16

// fillCacheKey builds [bucket prefix][cache zone][generation][type][U128].
func fillCacheKey(genByte, cacheType byte, id attributes.U128) [cacheKeyLen]byte {
	var buf [cacheKeyLen]byte
	key := dal.AppendBucketPrefix(buf[:0], dal.InitialBucketID)
	key = append(key, dal.BucketZoneCache, genByte, cacheType)
	copy(buf[len(key):], id[:])

	return buf
}

// appendCacheValue appends the stored tag and flag, followed by the live payload.
func appendCacheValue(dst []byte, tag uint64, deleted bool, payload []byte) []byte {
	dst = binary.LittleEndian.AppendUint64(dst, tag)
	if deleted {
		return append(dst, cacheValueFlagTombstone)
	}

	dst = append(dst, cacheValueFlagLive)

	return append(dst, payload...)
}

// writeCacheRaw reuses the write session's scratch space. Pebble copies the
// value into its batch before returning.
func writeCacheRaw(batch *dal.WriteSession, genByte, cacheType byte, id attributes.U128, tag uint64, deleted bool, valueBytes []byte) error {
	batch.CacheBuffer = appendCacheValue(batch.CacheBuffer[:0], tag, deleted, valueBytes)

	key := fillCacheKey(genByte, cacheType, id)

	return batch.Set(key[:], batch.CacheBuffer, pebble.NoSync)
}

func writeCacheTombstone(batch *dal.WriteSession, genByte, cacheType byte, id attributes.U128, tag uint64) error {
	if err := writeCacheRaw(batch, genByte, cacheType, id, tag, true, nil); err != nil {
		return fmt.Errorf("writing cache tombstone: %w", err)
	}

	return nil
}

// cacheWrites stages records as [value length LE8][fixed cache key][value]
// in the write session's reusable scratch space. The length is never persisted.
type cacheWrites []byte

func (w *cacheWrites) add(genByte, cacheType byte, id attributes.U128, tag uint64, deleted bool, payload []byte) {
	if deleted {
		payload = nil
	}

	key := fillCacheKey(genByte, cacheType, id)
	*w = binary.LittleEndian.AppendUint64(*w, uint64(cacheValueHeaderLen+len(payload)))
	*w = append(*w, key[:]...)
	*w = appendCacheValue(*w, tag, deleted, payload)
}

func (w cacheWrites) flush(batch *dal.WriteSession) error {
	const keyStart = 8
	const valueStart = keyStart + cacheKeyLen
	for len(w) > 0 {
		// The length was encoded from len(payload) plus the header on this process.
		end := valueStart + int(binary.LittleEndian.Uint64(w)) // #nosec G115
		if err := batch.Set(w[keyStart:valueStart], w[valueStart:end], pebble.NoSync); err != nil {
			return fmt.Errorf("writing staged cache entry: %w", err)
		}

		w = w[end:]
	}

	return nil
}

// flushAttribute writes the canonical rows now and stages the cache copies
// before the attribute reuses its marshal buffer. Updates precede tombstones
// in both zones.
func flushAttribute[K attributes.Key, V proto.Message](
	attr *attributes.Attribute[V],
	batch *dal.WriteSession,
	cache *cacheWrites,
	genByte byte,
	cacheType byte,
	updates []attributes.Update[K, V],
	deletions []attributes.Deletion[K],
	bloomSlice *[]attributes.U128,
	label string,
) error {
	for _, u := range updates {
		valueBytes, err := attr.Set(batch, u.CanonicalKey, u.New)
		if err != nil {
			return fmt.Errorf("failed merging %s attributes: %w", label, err)
		}

		cache.add(genByte, cacheType, u.ID, u.Tag, false, valueBytes)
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

		cache.add(genByte, cacheType, deletion.ID, deletion.Tag, true, nil)
	}

	return nil
}

func writeCacheRotation(batch *dal.WriteSession, currentGeneration uint64, baseIndexGen0, baseIndexGen1 uint64) error {
	newGenByte := byte(currentGeneration % 2)
	gen1Byte := byte((currentGeneration + 1) % 2)

	// 1. Purge old gen1 data (same byte position as new gen0).
	clearStart := dal.DefaultBucketKey(dal.BucketZoneCache, newGenByte)
	clearEnd := dal.DefaultBucketKey(dal.BucketZoneCache, newGenByte+1)

	if err := batch.DeleteRangeNoSync(clearStart, clearEnd); err != nil {
		return fmt.Errorf("clearing old gen1 cache data: %w", err)
	}

	// 2. Global cache snapshot meta.
	if err := batch.SetProto(
		dal.DefaultBucketKey(dal.BucketZoneCache, dal.SubCacheMeta),
		&raftcmdpb.CacheSnapshotMeta{CurrentGeneration: currentGeneration},
	); err != nil {
		return fmt.Errorf("updating cache snapshot meta: %w", err)
	}

	// 3. New gen0 metadata (empty generation).
	if err := batch.SetProto(
		dal.DefaultBucketKey(dal.BucketZoneCache, newGenByte, dal.SubCacheGenMeta),
		&raftcmdpb.CacheGenerationMeta{BaseIndex: baseIndexGen0},
	); err != nil {
		return fmt.Errorf("updating gen0 meta: %w", err)
	}

	// 4. Gen1 metadata (old gen0 entries, now at gen1Byte).
	if err := batch.SetProto(
		dal.DefaultBucketKey(dal.BucketZoneCache, gen1Byte, dal.SubCacheGenMeta),
		&raftcmdpb.CacheGenerationMeta{BaseIndex: baseIndexGen1},
	); err != nil {
		return fmt.Errorf("updating gen1 meta: %w", err)
	}

	return nil
}
