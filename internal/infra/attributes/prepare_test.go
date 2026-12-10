package attributes

import (
	"archive/tar"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/pkg/tarutil"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// readLastAppliedIndex reads the last applied Raft index directly from PebbleReader.
// Defined here to avoid importing state (which imports attributes, creating a cycle).
func readLastAppliedIndex(reader dal.PebbleGetter) (uint64, error) {
	get, closer, err := reader.Get([]byte{dal.ZoneClusterPersistent, dal.SubGlobLastAppliedIndex})
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return 0, nil
		}

		return 0, err
	}

	defer func() { _ = closer.Close() }()

	if len(get) == 0 {
		return 0, nil
	}

	return binary.BigEndian.Uint64(get[:8]), nil
}

// setAppliedIndex writes the last applied Raft index via Batch.
// Defined here to avoid importing state (which imports attributes, creating a cycle).
func setAppliedIndex(b *dal.WriteSession, index uint64) error {
	value := make([]byte, 8)
	binary.BigEndian.PutUint64(value, index)

	return b.SetBytes([]byte{dal.ZoneClusterPersistent, dal.SubGlobLastAppliedIndex}, value)
}

// createTarFromDir creates a tar archive of dirPath and writes it to the given writer.
func createTarFromDir(t *testing.T, dirPath string, w io.Writer) {
	t.Helper()

	tw := tar.NewWriter(w)

	defer func() { require.NoError(t, tw.Close()) }()

	err := filepath.Walk(dirPath, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}

		relPath, err := filepath.Rel(dirPath, path)
		if err != nil {
			return err
		}

		header, err := tar.FileInfoHeader(info, "")
		if err != nil {
			return err
		}

		header.Name = relPath
		if err := tw.WriteHeader(header); err != nil {
			return err
		}

		if !info.IsDir() {
			f, err := os.Open(path) // #nosec G122 -- The walk reads only the test-owned checkpoint fixture.
			if err != nil {
				return err
			}

			defer func() { _ = f.Close() }()

			if _, err := io.Copy(tw, f); err != nil {
				return err
			}
		}

		return nil
	})
	require.NoError(t, err)
}

// snapshotAttributeZone reads every entry in the attribute zone [0xF1, 0xF2)
// into a key->value map for byte-for-byte comparison.
func snapshotAttributeZone(t *testing.T, s *dal.Store) map[string][]byte {
	t.Helper()

	handle, err := s.NewDirectReadHandle()
	require.NoError(t, err)

	defer func() { _ = handle.Close() }()

	iter, err := handle.NewIter(&pebble.IterOptions{
		LowerBound: []byte{dal.ZoneAttributes},
		UpperBound: []byte{dal.ZoneAttributes + 1},
	})
	require.NoError(t, err)

	defer func() { _ = iter.Close() }()

	out := make(map[string][]byte)
	for iter.First(); iter.Valid(); iter.Next() {
		v, err := iter.ValueAndErr()
		require.NoError(t, err)

		cp := make([]byte, len(v))
		copy(cp, v)
		out[string(iter.Key())] = cp
	}

	require.NoError(t, iter.Error())

	return out
}

// TestPrepareForBackupPreservesAttributesByteForByte asserts that the attribute
// zone is left untouched — no delete, no rewrite — across PrepareForBackup.
func TestPrepareForBackupPreservesAttributesByteForByte(t *testing.T) {
	t.Parallel()

	tmpDir := t.TempDir()
	logger := logging.FromContext(logging.TestingContext())
	s, err := dal.OpenDirect(tmpDir, logger)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })

	// Write one entry per registered attribute prefix so every type is covered.
	batch := s.OpenWriteSession()
	for _, a := range New().All() {
		require.NoError(t, batch.SetBytes([]byte{dal.ZoneAttributes, a.Prefix(), 'k'}, []byte("v")))
	}
	require.NoError(t, batch.Commit())
	require.NoError(t, s.Flush())

	before := snapshotAttributeZone(t, s)
	require.NotEmpty(t, before)

	require.NoError(t, PrepareForBackup(s))

	after := snapshotAttributeZone(t, s)
	require.Equal(t, before, after, "attribute zone must be byte-for-byte identical after PrepareForBackup")
}

// TestPrepareForBackupResetsClusterPersistentZone asserts the entire local
// zone is dropped, including a future sub-prefix unknown to this code.
func TestPrepareForBackupResetsClusterPersistentZone(t *testing.T) {
	t.Parallel()

	tmpDir := t.TempDir()
	logger := logging.FromContext(logging.TestingContext())
	s, err := dal.OpenDirect(tmpDir, logger)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })

	batch := s.OpenWriteSession()
	require.NoError(t, setAppliedIndex(batch, 200))
	require.NoError(t, batch.SetProto([]byte{dal.ZoneClusterPersistent, dal.SubGlobPersistedConfig}, &commonpb.PersistedConfig{
		NodeId: 1, ClusterId: "source", StorageSchemaVersion: dal.StorageSchemaVersion,
	}))
	require.NoError(t, batch.SetBytes([]byte{dal.ZoneClusterPersistent, dal.SubGlobBloom, 0x00}, []byte("stale-block")))
	require.NoError(t, batch.SetBytes([]byte{dal.ZoneClusterPersistent, 0xFE}, []byte("future-local")))
	require.NoError(t, batch.SetBytes([]byte{dal.ZoneGlobal, 0xFE}, []byte("future-business")))
	require.NoError(t, batch.SetBytes([]byte{dal.ZoneGlobal, dal.SubGlobClusterConfig}, []byte("replicated-config")))
	require.NoError(t, batch.SetProto([]byte{dal.ZoneGlobal, dal.SubGlobClusterPolicy}, &commonpb.ClusterPolicy{
		Revision: 2, TechnicalConfigPresent: true, RotationThreshold: 500,
	}))
	require.NoError(t, batch.SetBytes([]byte{dal.ZoneClusterPersistent, dal.SubGlobRemovedMembers, 0x01}, []byte("source-tombstone")))
	checkpointKey := dal.NewKeyBuilder().
		PutZonePrefix(dal.ZoneGlobal, dal.SubGlobQueryCheckpoint).
		PutUint64(7).
		Build()
	require.NoError(t, batch.SetProto(checkpointKey, &raftcmdpb.QueryCheckpointState{
		CheckpointId: 7,
		AppliedIndex: 190,
	}))
	// EN-1413: a peer entry left over from the source cluster — the
	// restore path must drop these so the booting node does not dial
	// the wrong pods.
	require.NoError(t, batch.SetBytes(
		append([]byte{dal.ZoneClusterPersistent, dal.SubGlobPeers},
			0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x07),
		[]byte("stale-peer-7"),
	))
	require.NoError(t, batch.Commit())

	require.NoError(t, PrepareForBackup(s))

	idx, err := readLastAppliedIndex(s)
	require.NoError(t, err)
	require.Equal(t, uint64(200), idx,
		"the checkpoint's applied index must be preserved as the genesis boundary — the WAL-snapshot index the restored FSM genesis occupies")

	_, _, err = s.Get([]byte{dal.ZoneClusterPersistent, dal.SubGlobPersistedConfig})
	require.ErrorIs(t, err, pebble.ErrNotFound, "persisted config must be deleted")

	_, _, err = s.Get([]byte{dal.ZoneClusterPersistent, dal.SubGlobBloom, 0x00})
	require.ErrorIs(t, err, pebble.ErrNotFound, "persisted bloom blocks must be dropped")
	_, _, err = s.Get([]byte{dal.ZoneClusterPersistent, 0xFE})
	require.ErrorIs(t, err, pebble.ErrNotFound, "the entire local zone must be dropped")
	value, closer, err := s.Get([]byte{dal.ZoneGlobal, 0xFE})
	require.NoError(t, err)
	require.Equal(t, []byte("future-business"), value)
	require.NoError(t, closer.Close())
	value, closer, err = s.Get([]byte{dal.ZoneGlobal, dal.SubGlobClusterConfig})
	require.NoError(t, err)
	require.Equal(t, []byte("replicated-config"), value)
	require.NoError(t, closer.Close())
	policy, err := dal.ReadProto[*commonpb.ClusterPolicy](s, []byte{dal.ZoneGlobal, dal.SubGlobClusterPolicy})
	require.NoError(t, err)
	require.Equal(t, uint64(2), policy.GetRevision())
	require.True(t, policy.GetTechnicalConfigPresent())
	require.Equal(t, uint64(500), policy.GetRotationThreshold())
	_, _, err = s.Get([]byte{dal.ZoneClusterPersistent, dal.SubGlobRemovedMembers, 0x01})
	require.ErrorIs(t, err, pebble.ErrNotFound, "source removed-member tombstones must not survive")

	_, _, err = s.Get(append([]byte{dal.ZoneClusterPersistent, dal.SubGlobPeers},
		0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x07))
	require.ErrorIs(t, err, pebble.ErrNotFound, "persisted Raft peers must be dropped (EN-1413)")

	checkpoint, err := dal.ReadProto[*raftcmdpb.QueryCheckpointState](s, checkpointKey)
	require.NoError(t, err)
	require.Equal(t, uint64(190), checkpoint.GetAppliedIndex())
	require.True(t, checkpoint.GetRestoredFromBackup(),
		"pre-checkpoint rows must be marked because physical query-checkpoint directories are not restored")
}

// TestPrepareForBackupRejectsOtherStorageSchemas asserts a checkpoint taken by
// another storage schema, including any RC.6 or earlier backup, is refused
// before restore preparation deletes the anchor that names its schema.
func TestPrepareForBackupRejectsOtherStorageSchemas(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name      string
		key       []byte
		schema    uint32
		wantError string
	}{
		{"rc.5 and rc.6 schema", []byte{dal.ZoneClusterPersistent, dal.SubGlobPersistedConfig}, 3, "v3.0.0-rc.6 or earlier"},
		{"rc.1 to rc.4 schema", []byte{dal.ZoneClusterPersistent, dal.SubGlobPersistedConfig}, 2, "v3.0.0-rc.6 or earlier"},
		{"unversioned anchor", []byte{dal.ZoneClusterPersistent, dal.SubGlobPersistedConfig}, 0, "v3.0.0-rc.6 or earlier"},
		{"prior-layout anchor", []byte{dal.ZoneGlobal, dal.SubGlobPersistedConfig}, 1, "v3.0.0-rc.6 or earlier"},
		{"newer schema", []byte{dal.ZoneClusterPersistent, dal.SubGlobPersistedConfig}, dal.StorageSchemaVersion + 1, "is newer than"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			s, err := dal.OpenDirect(t.TempDir(), logging.FromContext(logging.TestingContext()))
			require.NoError(t, err)
			t.Cleanup(func() { _ = s.Close() })
			batch := s.OpenWriteSession()
			require.NoError(t, setAppliedIndex(batch, 200))
			require.NoError(t, batch.SetProto(tc.key, &commonpb.PersistedConfig{NodeId: 1, ClusterId: "source", StorageSchemaVersion: tc.schema}))
			require.NoError(t, batch.Commit())

			require.ErrorContains(t, PrepareForBackup(s), tc.wantError)

			anchor, err := dal.ReadProto[*commonpb.PersistedConfig](s, tc.key)
			require.NoError(t, err)
			require.Equal(t, tc.schema, anchor.GetStorageSchemaVersion(), "a refused checkpoint is left unchanged")
		})
	}
}

// TestPrepareForBackupGenesisCheckpointFallback asserts a checkpoint taken at
// applied index 0 (genesis full backup, possibly followed by incremental
// exports) gets the fallback boundary 1: the restored bootstrap must never
// plant a WAL snapshot at 0 — that is the empty-snapshot shape that lets a
// learner catch up by log replay onto an empty store.
func TestPrepareForBackupGenesisCheckpointFallback(t *testing.T) {
	t.Parallel()

	tmpDir := t.TempDir()
	logger := logging.FromContext(logging.TestingContext())
	s, err := dal.OpenDirect(tmpDir, logger)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })

	require.NoError(t, PrepareForBackup(s))

	idx, err := readLastAppliedIndex(s)
	require.NoError(t, err)
	require.Equal(t, uint64(1), idx, "a genesis checkpoint must get the fallback boundary 1")
}

// TestPrepareForBackupRejectsMaxUint64 asserts a checkpoint carrying a
// MaxUint64 applied index is refused: raft paths compute boundary+1.
func TestPrepareForBackupRejectsMaxUint64(t *testing.T) {
	t.Parallel()

	tmpDir := t.TempDir()
	logger := logging.FromContext(logging.TestingContext())
	s, err := dal.OpenDirect(tmpDir, logger)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })

	batch := s.OpenWriteSession()
	require.NoError(t, setAppliedIndex(batch, math.MaxUint64))
	require.NoError(t, batch.Commit())

	err = PrepareForBackup(s)
	require.ErrorContains(t, err, "MaxUint64")
}

// TestPrepareForBackupRejectsMalformedAppliedIndex asserts a present but
// wrong-length applied index fails closed: only genuine absence may take the
// genesis fallback — silently treating a corrupt value as 0 would rewrite it
// as boundary 1 and misalign the restored raft genesis.
func TestPrepareForBackupRejectsMalformedAppliedIndex(t *testing.T) {
	t.Parallel()

	tmpDir := t.TempDir()
	logger := logging.FromContext(logging.TestingContext())
	s, err := dal.OpenDirect(tmpDir, logger)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })

	batch := s.OpenWriteSession()
	require.NoError(t, batch.SetBytes([]byte{dal.ZoneClusterPersistent, dal.SubGlobLastAppliedIndex}, []byte{0x01, 0x02, 0x03}))
	require.NoError(t, batch.Commit())

	err = PrepareForBackup(s)
	require.ErrorContains(t, err, "corrupt checkpoint")
}

// TestPrepareForBackupClearsCacheZone asserts the cache zone is dropped in
// full: per-entry rows in both generation slots, per-generation rotation
// metadata, and the global snapshot meta. A restored checkpoint may contain
// old cache rows; leaving them behind would let the restored FSM serve stale
// values as CacheHits.
func TestPrepareForBackupClearsCacheZone(t *testing.T) {
	t.Parallel()

	tmpDir := t.TempDir()
	logger := logging.FromContext(logging.TestingContext())
	s, err := dal.OpenDirect(tmpDir, logger)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })

	u128 := make([]byte, 16)
	cacheKeys := [][]byte{
		append([]byte{dal.ZoneCache, 0x00, dal.SubAttrVolume}, u128...),
		append([]byte{dal.ZoneCache, 0x01, dal.SubAttrLedger}, u128...),
		{dal.ZoneCache, 0x00, dal.SubCacheGenMeta},
		{dal.ZoneCache, dal.SubCacheMeta},
	}

	batch := s.OpenWriteSession()
	for _, k := range cacheKeys {
		require.NoError(t, batch.SetBytes(k, []byte("checkpoint-era")))
	}
	require.NoError(t, batch.Commit())

	require.NoError(t, PrepareForBackup(s))

	for _, k := range cacheKeys {
		_, _, err := s.Get(k)
		require.ErrorIsf(t, err, pebble.ErrNotFound, "cache-zone key % x must be dropped", k)
	}
}

// TestPrepareForBackupRestorableOnFreshCluster runs the full backup->restore
// pipeline (write -> prepare -> tar -> extract -> reopen) and asserts the
// attribute values survive and the seeded applied index reaches the fresh
// cluster as its genesis boundary.
func TestPrepareForBackupRestorableOnFreshCluster(t *testing.T) {
	t.Parallel()

	tmpDir := t.TempDir()
	logger := logging.FromContext(logging.TestingContext())
	canonicalKey := []byte("test-ledger")

	dbDir := filepath.Join(tmpDir, "db")
	require.NoError(t, os.MkdirAll(dbDir, 0755))

	// Phase 1: write data at index 5, prepare for backup, close.
	func() {
		s, err := dal.OpenDirect(dbDir, logger)
		require.NoError(t, err)

		defer func() { require.NoError(t, s.Close()) }()

		ledgerAttr := NewAttribute[*commonpb.LedgerInfo](dal.SubAttrLedger)
		batch := s.OpenWriteSession()
		_, err = ledgerAttr.Set(batch, canonicalKey, &commonpb.LedgerInfo{Name: "test-ledger"})
		require.NoError(t, err)

		boundaryAttr := NewAttribute[*raftcmdpb.LedgerBoundaries](dal.SubAttrBoundary)
		_, err = boundaryAttr.Set(batch, canonicalKey, &raftcmdpb.LedgerBoundaries{
			NextTransactionId: 1,
			NextLogId:         1,
		})
		require.NoError(t, err)

		require.NoError(t, setAppliedIndex(batch, 5))
		require.NoError(t, batch.Commit())

		require.NoError(t, PrepareForBackup(s))
	}()

	// Phase 2: tar the db dir.
	tarFile := filepath.Join(tmpDir, "backup.tar")
	func() {
		f, err := os.Create(tarFile)
		require.NoError(t, err)

		defer func() { require.NoError(t, f.Close()) }()

		createTarFromDir(t, dbDir, f)
	}()

	// Phase 3: extract to a fresh directory.
	extractDir := filepath.Join(tmpDir, "extracted")
	require.NoError(t, os.MkdirAll(extractDir, 0755))
	func() {
		f, err := os.Open(tarFile)
		require.NoError(t, err)

		defer func() { require.NoError(t, f.Close()) }()

		require.NoError(t, tarutil.ExtractTar(f, extractDir))
	}()

	// Phase 4: open the fresh cluster's data and verify.
	func() {
		s, err := dal.OpenDirect(extractDir, logger)
		require.NoError(t, err)

		defer func() { require.NoError(t, s.Close()) }()

		ledgerAttr := NewAttribute[*commonpb.LedgerInfo](dal.SubAttrLedger)
		val, err := ledgerAttr.Get(s, canonicalKey)
		require.NoError(t, err)
		require.NotNil(t, val, "ledger must survive the backup->restore pipeline")
		require.Equal(t, "test-ledger", val.GetName())

		boundaryAttr := NewAttribute[*raftcmdpb.LedgerBoundaries](dal.SubAttrBoundary)
		bval, err := boundaryAttr.Get(s, canonicalKey)
		require.NoError(t, err)
		require.NotNil(t, bval, "boundary must survive the backup->restore pipeline")
		require.Equal(t, uint64(1), bval.GetNextTransactionId())

		idx, err := readLastAppliedIndex(s)
		require.NoError(t, err)
		require.Equal(t, uint64(5), idx,
			"the checkpoint's applied index must reach the fresh cluster as its genesis boundary")
	}()
}

func TestAttributesAllCoversEveryRegisteredType(t *testing.T) {
	t.Parallel()

	attrs := New()
	all := attrs.All()

	got := make(map[byte]struct{}, len(all))
	for _, a := range all {
		got[a.Prefix()] = struct{}{}
	}

	want := []byte{
		dal.SubAttrVolume,
		dal.SubAttrMetadata,
		dal.SubAttrTransaction,
		dal.SubAttrLedger,
		dal.SubAttrBoundary,
		dal.SubAttrReference,
		dal.SubAttrLedgerMetadata,
		dal.SubAttrSinkConfig,
		dal.SubAttrNumscriptVersion,
		dal.SubAttrNumscriptContent,
		dal.SubAttrPreparedQuery,
		dal.SubAttrIndex,
	}

	require.Len(t, all, len(want), "All() must return every registered attribute")
	for _, w := range want {
		_, ok := got[w]
		require.Truef(t, ok, "All() missing attribute prefix 0x%02x", w)
	}
}
