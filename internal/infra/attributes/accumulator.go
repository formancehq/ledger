package attributes

import (
	"fmt"

	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// ComputedEntry holds a computed attribute value alongside its canonical key.
type ComputedEntry[V proto.Message] struct {
	CanonicalKey []byte
	Value        V
}

// accumulatorBase tracks the latest value per canonical key during the forward
// scan driven by StreamingIter.
type accumulatorBase[V proto.Message] struct {
	attr             *Attribute[V]
	currentCanonical string
	baseValue        V
}

// feed processes a raw Pebble key-value pair, updating state.
// When a canonical key boundary is crossed, it returns the result for the
// previous key as prev (non-nil). The caller must handle prev
// before the next call.
func (ab *accumulatorBase[V]) feed(pebbleKey, pebbleValue []byte) (matched bool, prev *ComputedEntry[V], err error) {
	pebbleKey = dal.StripBucketPrefix(pebbleKey)
	if len(pebbleKey) <= 1+AttrTypeLen {
		return false, nil, nil
	}

	attrType := pebbleKey[1]
	if attrType != ab.attr.prefix {
		return false, nil, nil
	}

	canonical := string(pebbleKey[2:])

	if canonical != ab.currentCanonical {
		// Return the previous canonical key's result before resetting.
		if ab.currentCanonical != "" {
			if (any)(ab.baseValue) != nil {
				prev = &ComputedEntry[V]{
					CanonicalKey: []byte(ab.currentCanonical),
					Value:        ab.baseValue,
				}
			}
		}

		ab.currentCanonical = canonical

		var zero V

		ab.baseValue = zero
	}

	v := ab.attr.newValue()
	if err := unmarshalProto(pebbleValue, v); err != nil {
		return false, nil, fmt.Errorf("unmarshaling value: %w", err)
	}

	// Single entry per canonical key (Set overwrites in place since the
	// raft-index suffix was removed); this assignment just records it.
	ab.baseValue = v

	return true, prev, nil
}

// flush computes and returns the entry for the current canonical key (if any),
// then resets the accumulator state.
func (ab *accumulatorBase[V]) flush() *ComputedEntry[V] {
	if ab.currentCanonical == "" {
		return nil
	}

	value := ab.baseValue
	key := ab.currentCanonical
	ab.currentCanonical = ""

	var zero V

	ab.baseValue = zero

	if (any)(value) != nil {
		return &ComputedEntry[V]{
			CanonicalKey: []byte(key),
			Value:        value,
		}
	}

	return nil
}
