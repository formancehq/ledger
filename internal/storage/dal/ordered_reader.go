package dal

// OrderedIterator reads a bounded byte-ordered keyspace. Key and value are
// borrowed until the next movement. Callers must check Error at exhaustion.
type OrderedIterator interface {
	First() bool
	Next() bool
	Key() []byte
	ValueAndErr() ([]byte, error)
	Error() error
	Close() error
}

// OrderedReader is the read capability used by the isolated audit replay.
// It exposes point lookups and bounded scans, without a concrete Pebble cursor.
type OrderedReader interface {
	PebbleGetter
	OpenScan(lower, upper []byte) (OrderedIterator, error)
}

// OrderedPebble adapts an existing reader. The caller still owns its lifetime.
func OrderedPebble(reader PebbleReader) OrderedReader {
	return orderedPebble{reader}
}

type orderedPebble struct{ PebbleReader }

func (p orderedPebble) OpenScan(lower, upper []byte) (OrderedIterator, error) {
	return NewBoundedIter(p.PebbleReader, lower, upper)
}
