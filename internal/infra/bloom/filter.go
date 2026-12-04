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

package bloom

import (
	"encoding/binary"
	"math"

	"github.com/formancehq/ledger/v3/internal/pkg/blockedbloom"
)

// BlockBits is the number of bits in a filter block.
const BlockBits = blockedbloom.BlockBits

const (
	blockWords = BlockBits / 32
	blockBytes = BlockBits / 8
	maxBits    = blockedbloom.MaxBits
)

// marshalBlock serializes a block as 16 little-endian uint32 values.
func marshalBlock(b *blockedbloom.Block) []byte {
	buf := make([]byte, blockBytes)

	for i := range blockWords {
		binary.LittleEndian.PutUint32(buf[4*i:], b[i])
	}

	return buf
}

// unmarshalBlock deserializes 64 bytes into a block.
func unmarshalBlock(data []byte) blockedbloom.Block {
	var b blockedbloom.Block

	for i := range blockWords {
		b[i] = binary.LittleEndian.Uint32(data[4*i:])
	}

	return b
}

// newBlockedFilterOptimized creates a blocked Bloom filter sized for the given
// capacity and false-positive rate.
func newBlockedFilterOptimized(capacity uint64, fpRate float64) *blockedbloom.Filter {
	nbits, nhashes := optimize(capacity, fpRate)

	return blockedbloom.New(nbits, nhashes)
}

// --- Optimization (blocked bloom filter sizing) ---

// correctC maps c = m/n for a vanilla Bloom filter to the corrected c' for a
// blocked Bloom filter. From Putze, Sanders and Singler, Table I.
var correctC = []byte{
	1, 1, 2, 4, 5,
	6, 7, 8, 9, 10, 11, 12, 13, 14, 16, 17, 18, 20, 21, 23,
	25, 26, 28, 30, 32, 35, 38, 40, 44, 48, 51, 58, 64, 74, 90,
}

// optimize returns the number of bits and hash functions for a blocked Bloom
// filter with the given capacity and false-positive rate.
func optimize(capacity uint64, fpRate float64) (nbits uint64, nhashes int) {
	if fpRate <= 0 || fpRate > 1 {
		panic("bloom: false positive rate must be > 0 and <= 1")
	}

	n := float64(capacity)
	if n == 0 {
		n = 1
	}

	c := math.Ceil(-math.Log2(fpRate) / math.Ln2)
	if c < float64(len(correctC)) {
		c = float64(correctC[int(c)])
	} else {
		c *= 3
	}

	size := c * n
	if size > float64(maxBits) {
		panic("bloom: filter exceeds the uint32 block index range")
	}
	nbits = uint64(size)

	if nbits%BlockBits != 0 {
		nbits += BlockBits - nbits%BlockBits
	}

	if nbits < BlockBits {
		nbits = BlockBits
	}

	// Optimal number of hash functions: k = c * ln(2).
	c = float64(nbits) / n
	k := c * math.Ln2

	if k < 2 {
		return nbits, 2
	}

	// Try rounding up and down; pick the one with lower FPR.
	floorK := math.Floor(k)
	ceilK := math.Ceil(k)

	if ceilK == floorK {
		return nbits, int(ceilK)
	}

	fprFloor := fpRateEstimate(c, floorK)
	fprCeil := fpRateEstimate(c, ceilK)

	if fprFloor < fprCeil {
		return nbits, int(floorK)
	}

	return nbits, int(ceilK)
}

// fpRateEstimate implements Putze et al.'s Equation (3).
func fpRateEstimate(c, k float64) float64 {
	const epsilon = 1e-9

	mean := BlockBits / c
	i := math.Ceil(mean)
	p := math.Exp(logPoisson(mean, i) + logFprBlock(BlockBits/i, k))

	for j := i - 1; j > 0; j-- {
		add := math.Exp(logPoisson(mean, j) + logFprBlock(BlockBits/j, k))
		p += add

		if add/p < epsilon {
			break
		}
	}

	for j := i + 1; ; j++ {
		add := math.Exp(logPoisson(mean, j) + logFprBlock(BlockBits/j, k))
		p += add

		if add/p < epsilon {
			break
		}
	}

	return p
}

// logFprBlock returns log((1 - exp(-k/c))^k).
func logFprBlock(c, k float64) float64 {
	return k * math.Log1p(-math.Exp(-k/c))
}

// logPoisson returns log(Poisson(k; lambda)).
func logPoisson(lambda, k float64) float64 {
	lg, _ := math.Lgamma(k + 1)

	return k*math.Log(lambda) - lambda - lg
}
