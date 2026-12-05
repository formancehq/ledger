// Portions of this file are derived from the blobloom library
// (https://github.com/greatroar/blobloom), copyright 2020-2024 the Blobloom
// authors, licensed under the Apache License, Version 2.0.
//
// Derived elements: block layout ([16]uint32), reducerange, doublehash,
// correctC table, and optimize/FPR estimation functions.
//
// Modifications: custom blocked bloom filter with dirty-block tracking for
// incremental Pebble persistence, atomic word operations for concurrent
// readers, and block-level serialization.

// Package blockedbloom implements the in-memory filter shared by admission and audit replay.
package blockedbloom

import (
	"math"
	"sync/atomic"
)

// BlockBits is the number of bits in a cache-line-sized filter block.
const BlockBits = 512

// MaxBits is the maximum filter size addressable by a uint32 block index.
const MaxBits = uint64(math.MaxUint32) * BlockBits

const (
	wordSize   = 32
	blockWords = BlockBits / wordSize
)

// Block is one cache-line-sized filter shard.
type Block [blockWords]uint32

// reducerange maps i to an integer in [0, n) using fast modular reduction.
// See https://lemire.me/blog/2016/06/27/a-fast-alternative-to-the-modulo-reduction/
func reducerange(i, n uint32) uint32 {
	return uint32((uint64(i) * uint64(n)) >> 32)
}

// doublehash produces the next pair of hash values for enhanced double hashing.
// See https://www.ccs.neu.edu/home/pete/pub/bloom-filters-verification.pdf.
func doublehash(h1, h2 uint32, i int) (uint32, uint32) {
	h1 += h2
	h2 += uint32(i) // #nosec G115 -- The loop supplies a positive hash probe number; double hashing uses modular uint32 arithmetic.

	return h1, h2
}

// Filter is a blocked Bloom filter. Concurrent readers (Has) and a
// single writer (Add) are supported lock-free via atomic operations.
type Filter struct {
	blocks []Block
	k      int // number of hash probes
}

// New creates a blocked Bloom filter with the given number of bits
// and hash functions. nbits is rounded up to a multiple of BlockBits.
func New(nbits uint64, nhashes int) *Filter {
	if nbits > MaxBits {
		panic("bloom: filter exceeds the uint32 block index range")
	}
	if nbits < BlockBits {
		nbits = BlockBits
	}

	if nhashes < 2 {
		nhashes = 2
	}

	if nbits%BlockBits != 0 {
		nbits += BlockBits - nbits%BlockBits
	}

	nblocks := nbits / BlockBits

	return &Filter{
		blocks: make([]Block, nblocks),
		k:      nhashes,
	}
}

// Add inserts a key with hash value h and returns the index of the touched
// block. Safe to call concurrently with Has (lock-free atomics), but only
// from a single writer goroutine.
func (f *Filter) Add(h uint64) uint32 {
	h1, h2 := uint32(h>>32), uint32(h)            // #nosec G115 -- Split the 64-bit hash into its upper and lower 32-bit words.
	idx := reducerange(h2, uint32(len(f.blocks))) // #nosec G115 -- New bounds the block count to the uint32 range.
	b := &f.blocks[idx]

	for i := 1; i < f.k; i++ {
		h1, h2 = doublehash(h1, h2, i)

		bit := uint32(1) << (h1 % wordSize)
		atomic.OrUint32(&b[(h1/wordSize)%blockWords], bit)
	}

	return idx
}

// Has reports whether a key with hash value h might be in the set.
// Thread-safe for concurrent readers (lock-free atomic loads).
func (f *Filter) Has(h uint64) bool {
	h1, h2 := uint32(h>>32), uint32(h)            // #nosec G115 -- Split the 64-bit hash into its upper and lower 32-bit words.
	idx := reducerange(h2, uint32(len(f.blocks))) // #nosec G115 -- New bounds the block count to the uint32 range.
	b := &f.blocks[idx]

	for i := 1; i < f.k; i++ {
		h1, h2 = doublehash(h1, h2, i)

		bit := uint32(1) << (h1 % wordSize)
		if atomic.LoadUint32(&b[(h1/wordSize)%blockWords])&bit == 0 {
			return false
		}
	}

	return true
}

// GetBlock returns a snapshot of the block at the given index (atomic loads).
func (f *Filter) GetBlock(idx uint64) Block {
	var snap Block

	for j := range blockWords {
		snap[j] = atomic.LoadUint32(&f.blocks[idx][j])
	}

	return snap
}

// SetBlock loads a block from persistent storage at the given index.
// Uses atomic stores to avoid racing with concurrent Has() readers.
func (f *Filter) SetBlock(idx uint64, b Block) {
	for j := range blockWords {
		atomic.StoreUint32(&f.blocks[idx][j], b[j])
	}
}

// OrBlock merges a persisted block into the in-memory block using OR,
// preserving bits set by concurrent Add() calls during restore.
// Bloom filters are monotone (bits are only added, never removed), so
// ORing the persisted state with the live state is safe and correct.
func (f *Filter) OrBlock(idx uint64, b Block) {
	for j := range blockWords {
		atomic.OrUint32(&f.blocks[idx][j], b[j])
	}
}

// BlockCount returns the number of blocks.
func (f *Filter) BlockCount() uint64 {
	return uint64(len(f.blocks))
}

// K returns the number of hash probes.
func (f *Filter) K() int {
	return f.k
}

// NumBits returns the total number of bits in the filter.
func (f *Filter) NumBits() uint64 {
	return BlockBits * uint64(len(f.blocks))
}
