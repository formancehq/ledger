package auditreplay

import (
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/kv"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
)

type replayKeyDisk struct {
	data  []byte
	err   error
	reads int
}

func (d *replayKeyDisk) Get([]byte) ([]byte, io.Closer, error) {
	d.reads++
	if d.err != nil {
		return nil, nil, d.err
	}
	if d.data == nil {
		return nil, nil, pebble.ErrNotFound
	}

	return d.data, io.NopCloser(strings.NewReader("")), nil
}

func TestAuditReplayKeysReadThrough(t *testing.T) {
	t.Parallel()

	newCache := func() kv.KV[attributes.U128, attributes.Entry[*commonpb.MetadataValue]] {
		return kv.NewShardedMap[attributes.U128, attributes.Entry[*commonpb.MetadataValue]](attributes.U128.Lo)
	}
	mem := attributes.NewKeyStore[domain.LedgerMetadataKey](newCache())
	entry := state.NewCacheAwareEntry(mem, attributes.New().LedgerMetadata, 0)
	disk := &replayKeyDisk{}
	keys := newAuditReplayKeyStore(entry, disk, true, 1024)
	key := []byte("replayed-key")

	_, _, err := keys.Get(key)
	require.ErrorIs(t, err, domain.ErrNotFound)
	require.Zero(t, disk.reads, "the empty Bloom filter skips Pebble")

	original := commonpb.NewStringValue("original")
	old, hashed, err := keys.Put(key, original)
	require.NoError(t, err)
	require.False(t, old.IsDefined())
	disk.data, err = proto.Marshal(original)
	require.NoError(t, err)

	mem.M = newCache()
	_, _, err = mem.Get(key)
	require.ErrorIs(t, err, domain.ErrNotFound, "the shared KeyStore remains memory only")
	require.Zero(t, disk.reads)
	got, _, err := keys.Get(key)
	require.NoError(t, err)
	require.True(t, proto.Equal(original, got))
	_, _, err = keys.Get(key)
	require.NoError(t, err)
	require.Equal(t, 1, disk.reads, "a loaded value stays cached")

	mem.M = newCache()
	old, _, err = keys.Put(key, commonpb.NewStringValue("replacement"))
	require.NoError(t, err)
	require.True(t, old.IsDefined())
	require.True(t, proto.Equal(original, old.Value()))
	require.Equal(t, 2, disk.reads, "Put reloads an evicted previous value")

	mem.M = newCache()
	_, _, err = keys.Tombstone(key)
	require.NoError(t, err)
	require.Equal(t, 3, disk.reads, "Tombstone reloads an evicted entry")
	_, _, err = keys.Get(key)
	require.ErrorIs(t, err, domain.ErrNotFound)
	require.Equal(t, 3, disk.reads, "a cached tombstone shadows an older disk row")
	old, _, err = keys.Put(key, original)
	require.NoError(t, err)
	require.False(t, old.IsDefined(), "reviving a cached tombstone has no previous value")
	require.Equal(t, 3, disk.reads)

	mem.M = newCache()
	diskErr := errors.New("scratch read failed")
	disk.err = diskErr
	_, _, err = keys.Get(key)
	require.ErrorIs(t, err, diskErr)
	_, _, err = keys.Put(key, original)
	require.ErrorIs(t, err, diskErr)
	_, _, err = keys.Tombstone(key)
	require.ErrorIs(t, err, diskErr)
	require.Equal(t, 6, disk.reads)
	_, found := mem.GetEntry(key)
	require.False(t, found, "a failed fallback never publishes an entry")

	mem.M.Put(hashed.ID, attributes.Entry[*commonpb.MetadataValue]{Tag: hashed.Tag ^ 1, Data: original})
	_, _, err = keys.Get(key)
	require.ErrorAs(t, err, new(*attributes.ErrCollisionDetected))
	_, _, err = keys.Put(key, original)
	require.ErrorAs(t, err, new(*attributes.ErrCollisionDetected))
	_, _, err = keys.Tombstone(key)
	require.ErrorAs(t, err, new(*attributes.ErrCollisionDetected))
	require.Equal(t, 6, disk.reads, "a collision must never be treated as a cache miss")

	unfiltered := newAuditReplayKeyStore(entry, disk, false, 0)
	_, _, err = unfiltered.Get([]byte("unknown"))
	require.ErrorIs(t, err, diskErr, "disabling the Bloom filter must consult Pebble")
}
