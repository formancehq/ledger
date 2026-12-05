package dal

import "github.com/cockroachdb/pebble/v2"

// ScratchBatch stages raw operations for a disposable, single-owner store.
// Commit failure may leave partial writes: the replay must stop and discard
// the store. Live writes always use a Pebble batch.
type ScratchBatch interface {
	Set(key, value []byte) error
	Delete(key []byte) error
	DeleteRange(lower, upper []byte) error
	Commit() error
	Close() error
	Len() int
}

// NewScratchWriteSession lets isolated replay use the same physical write
// encoding as Raft apply without granting access to the primary store.
func NewScratchWriteSession(batch ScratchBatch) *WriteSession {
	return &WriteSession{
		batch:       scratchWriteBatch{batch},
		KeyBuilder:  NewKeyBuilder(),
		protoBuffer: make([]byte, 0, 1024),
		CacheBuffer: make([]byte, 0, 128),
		scratch:     true,
	}
}

type scratchWriteBatch struct{ ScratchBatch }

func (b scratchWriteBatch) Set(k, v []byte, _ *pebble.WriteOptions) error {
	return b.ScratchBatch.Set(k, v)
}

func (b scratchWriteBatch) Delete(k []byte, _ *pebble.WriteOptions) error {
	return b.ScratchBatch.Delete(k)
}

func (b scratchWriteBatch) SingleDelete(k []byte, _ *pebble.WriteOptions) error {
	return b.ScratchBatch.Delete(k)
}

func (b scratchWriteBatch) DeleteRange(lower, upper []byte, _ *pebble.WriteOptions) error {
	return b.ScratchBatch.DeleteRange(lower, upper)
}

func (b scratchWriteBatch) Commit(_ *pebble.WriteOptions) error {
	return b.ScratchBatch.Commit()
}
