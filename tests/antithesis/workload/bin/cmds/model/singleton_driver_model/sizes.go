package main

import "math"

// Model counts come from local collections or generators. A negative size
// indicates a broken model invariant and would wrap on the wire.
func modelCount(n int) uint64 {
	if n < 0 {
		panic("negative model count")
	}

	return uint64(n)
}

// modelWireSize narrows a local page size or order count to its protobuf type.
func modelWireSize(n int) uint32 {
	size := modelCount(n)
	if size > math.MaxUint32 {
		panic("model size outside uint32 range")
	}

	return uint32(size)
}

// modelTxIndex converts a one-based transaction ID to a local slice index.
// Reject observed IDs outside the model's transaction list.
func modelTxIndex(id uint64, count int) (int, bool) {
	if id == 0 || id > math.MaxInt {
		return 0, false
	}

	index := int(id) - 1

	return index, index < count
}
