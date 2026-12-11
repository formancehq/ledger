package indexbuilder

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain/indexes"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/internal/storage/readstore"
)

func TestAuditCheckpointRebuildsAFieldAlreadyDroppedFromLiveProjection(t *testing.T) {
	t.Parallel()
	b := newCheckpointTestBuilder(t)
	b.attrs = attributes.New()
	id := indexes.AuditID(commonpb.AuditField_AUDIT_FIELD_IDEMPOTENCY_KEY)
	key := indexes.KeyFor("", id).Bytes()
	batch := b.pebbleStore.OpenWriteSession()
	_, err := b.attrs.Index.Set(batch, key, &commonpb.Index{
		Id: id, CreatedAt: &commonpb.Timestamp{Data: 42}, ForwardEncodingVersion: 1,
	})
	require.NoError(t, err)
	require.NoError(t, batch.SetProto(dal.NewKeyBuilder().PutDefaultBucketZonePrefix(dal.BucketZoneHistory, dal.SubHistoryAudit).PutUint64(1).Build(), &auditpb.AuditEntry{
		Sequence: 1, Idempotency: &commonpb.Idempotency{Key: "history"},
	}))
	require.NoError(t, state.SetAppliedIndex(batch, 12))
	require.NoError(t, batch.Commit())
	require.NoError(t, CatchUpAuditSearch(t.Context(), b.pebbleStore, b.readStore, b.attrs.Index, 0))
	_, err = b.pebbleStore.CreateQueryCheckpoint(7)
	require.NoError(t, err)

	batch = b.pebbleStore.OpenWriteSession()
	require.NoError(t, b.attrs.Index.Delete(batch, key))
	require.NoError(t, state.SetAppliedIndex(batch, 13))
	require.NoError(t, batch.Commit())
	require.NoError(t, CatchUpAuditSearch(t.Context(), b.pebbleStore, b.readStore, b.attrs.Index, 0))
	keys, err := b.readStore.AuditSeqsByString(readstore.AuditFieldIdempotencyKey, "history")
	require.NoError(t, err)
	require.Empty(t, keys)
	_, generation := b.readStore.AuditProjectionStateWithGeneration()
	require.NoError(t, b.createReadIndexCheckpoint(t.Context(), 7, generation))

	path := b.pebbleStore.QueryCheckpointReadIndexDir(7)
	require.True(t, dal.CheckpointDirReady(path))
	frozen, err := readstore.OpenReadOnly(path, b.logger)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, frozen.Close()) })
	keys, err = frozen.AuditSeqsByString(readstore.AuditFieldIdempotencyKey, "history")
	require.NoError(t, err)
	require.Equal(t, []uint64{1}, keys)
	projection, err := readstore.ReadAuditFieldState(frozen.DB(), readstore.AuditFieldIdempotencyKey)
	require.NoError(t, err)
	require.Equal(t, readstore.AuditFieldState{CreatedAt: 42, Sequence: 1, AppliedIndex: 12}, projection)
}

func TestAuditCheckpointCertificationPinsPrimaryFiles(t *testing.T) {
	t.Parallel()

	b := newCheckpointTestBuilder(t)
	b.attrs = attributes.New()
	b.readStore.UseRegisteredAuditIndexes()
	const checkpointID = 29
	batch := b.pebbleStore.OpenWriteSession()
	require.NoError(t, state.SetAppliedIndex(batch, 12))
	key := dal.NewKeyBuilder().PutDefaultBucketZonePrefix(dal.BucketZoneHistory, dal.SubHistoryAudit).PutUint64(1).Build()
	require.NoError(t, batch.SetProto(key, &auditpb.AuditEntry{Sequence: 1}))
	require.NoError(t, batch.Commit())
	_, err := b.pebbleStore.CreateQueryCheckpoint(checkpointID)
	require.NoError(t, err)

	mainDir := b.pebbleStore.QueryCheckpointMainDir(checkpointID)
	readDir := b.pebbleStore.QueryCheckpointReadIndexDir(checkpointID)
	deletions := 0
	b.logger = checkpointCertificationLogger{onOpen: func() {
		deletions++
		// Certification has opened the main DB. Its audit scan may still
		// need to open SSTs lazily after deletion has been requested.
		require.NoError(t, b.pebbleStore.DeleteQueryCheckpointFiles(checkpointID))
		require.True(t, dal.CheckpointDirReady(mainDir), "certification must pin the frozen primary files")
		require.DirExists(t, readDir+".tmp")
	}}

	_, generation := b.readStore.AuditProjectionStateWithGeneration()
	require.NoError(t, b.createReadIndexCheckpoint(t.Context(), checkpointID, generation))
	require.Equal(t, 1, deletions)
	require.NoDirExists(t, filepath.Dir(readDir))
}

type checkpointCertificationLogger struct {
	noopLogger

	onOpen func()
}

func (l checkpointCertificationLogger) WithFields(map[string]any) logging.Logger { return l }

func (l checkpointCertificationLogger) Infof(message string, _ ...any) {
	if message == "Opening Pebble read index" {
		l.onOpen()
	}
}

// newCheckpointTestBuilder builds a minimal Builder wired with a real dal.Store
// (for checkpoint directory paths) and readstore.Store (source of the read-index
// checkpoint), enough to exercise createReadIndexCheckpoint end to end.
func newCheckpointTestBuilder(t *testing.T) *Builder {
	t.Helper()

	dataDir := t.TempDir()
	meter := noop.NewMeterProvider().Meter("test")

	pebbleStore, err := dal.NewStore(dataDir, logging.NopZap(), meter, dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = pebbleStore.Close() })

	readStore, err := readstore.New(filepath.Join(dataDir, "readindex-root"), logging.NopZap(), readstore.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = readStore.Close() })

	return &Builder{
		pebbleStore: pebbleStore,
		readStore:   readStore,
		logger:      logging.NopZap(),
	}
}

// TestCreateReadIndexCheckpointWritesReadyMarker verifies the happy path: the
// checkpoint directory is created and the .ready marker is written last, so the
// checkpoint reads as ready and is openable.
func TestCreateReadIndexCheckpointWritesReadyMarker(t *testing.T) {
	t.Parallel()

	b := newCheckpointTestBuilder(t)

	const cpID = uint64(7)
	require.NoError(t, b.createReadIndexCheckpoint(t.Context(), cpID, 0))

	dir := b.pebbleStore.QueryCheckpointReadIndexDir(cpID)
	require.True(t, dal.CheckpointDirReady(dir), "readiness marker must exist after creation")

	ro, err := readstore.OpenReadOnly(dir, logging.NopZap())
	require.NoError(t, err)
	require.NoError(t, ro.Close())
}

// TestCreateReadIndexCheckpointRebuildsUnmarkedDir reproduces a markerless
// directory left by a crash between rename and marker (or a pre-marker build):
// createReadIndexCheckpoint must discard it and rebuild atomically rather than
// trust or fail on it — a markerless directory is never adopted.
func TestCreateReadIndexCheckpointRebuildsUnmarkedDir(t *testing.T) {
	t.Parallel()

	b := newCheckpointTestBuilder(t)

	const cpID = uint64(11)
	dir := b.pebbleStore.QueryCheckpointReadIndexDir(cpID)

	// Simulate a stale, markerless directory left by a crashed prior attempt.
	require.NoError(t, os.MkdirAll(dir, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "stale.sst"), []byte("garbage"), 0o640))
	require.False(t, dal.CheckpointDirReady(dir))

	// Recreation must succeed and produce a ready, openable checkpoint.
	require.NoError(t, b.createReadIndexCheckpoint(t.Context(), cpID, 0))
	require.True(t, dal.CheckpointDirReady(dir))

	// The stale file must be gone (directory was rebuilt from scratch).
	_, err := os.Stat(filepath.Join(dir, "stale.sst"))
	require.True(t, os.IsNotExist(err), "stale file must be cleared on rebuild")

	ro, err := readstore.OpenReadOnly(dir, logging.NopZap())
	require.NoError(t, err)
	require.NoError(t, ro.Close())
}

// TestCreateReadIndexCheckpointLeavesNoTempDir verifies the atomic
// materialization cleans up its temp directory: after a successful build only
// the final directory exists, never the sibling ".tmp".
func TestCreateReadIndexCheckpointLeavesNoTempDir(t *testing.T) {
	t.Parallel()

	b := newCheckpointTestBuilder(t)

	const cpID = uint64(13)
	require.NoError(t, b.createReadIndexCheckpoint(t.Context(), cpID, 0))

	finalDir := b.pebbleStore.QueryCheckpointReadIndexDir(cpID)
	require.True(t, dal.CheckpointDirReady(finalDir))

	_, err := os.Stat(finalDir + ".tmp")
	require.True(t, os.IsNotExist(err), "temp dir must not survive a successful materialization")
}

// TestCreateReadIndexCheckpointNoopWhenReady verifies a redundant call on an
// already-ready checkpoint is a cheap no-op (does not rebuild or error).
func TestCreateReadIndexCheckpointNoopWhenReady(t *testing.T) {
	t.Parallel()

	b := newCheckpointTestBuilder(t)

	const cpID = uint64(17)
	require.NoError(t, b.createReadIndexCheckpoint(t.Context(), cpID, 0))

	dir := b.pebbleStore.QueryCheckpointReadIndexDir(cpID)
	// Drop a sentinel; a no-op second call must leave it untouched.
	require.NoError(t, os.WriteFile(filepath.Join(dir, "sentinel"), nil, 0o640))

	require.NoError(t, b.createReadIndexCheckpoint(t.Context(), cpID, 0))

	_, err := os.Stat(filepath.Join(dir, "sentinel"))
	require.NoError(t, err, "ready checkpoint must not be rebuilt on a redundant call")
}

// TestCreateReadIndexCheckpointClearsStaleTempDir verifies a leftover temp
// directory from a crashed prior attempt is cleared before the checkpoint is
// rebuilt (pebble.Checkpoint would otherwise fail with ErrExist on the temp
// path).
func TestCreateReadIndexCheckpointClearsStaleTempDir(t *testing.T) {
	t.Parallel()

	b := newCheckpointTestBuilder(t)

	const cpID = uint64(19)
	finalDir := b.pebbleStore.QueryCheckpointReadIndexDir(cpID)
	tmpDir := finalDir + ".tmp"

	// Simulate a stale temp dir left by a crash mid-materialization.
	require.NoError(t, os.MkdirAll(tmpDir, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(tmpDir, "partial.sst"), []byte("x"), 0o640))

	require.NoError(t, b.createReadIndexCheckpoint(t.Context(), cpID, 0))
	require.True(t, dal.CheckpointDirReady(finalDir))

	_, err := os.Stat(tmpDir)
	require.True(t, os.IsNotExist(err), "stale temp dir must be cleared and not survive")
}

// TestDeleteReadIndexCheckpoint verifies the delete path removes the checkpoint
// directory (and tolerates an absent directory).
func TestDeleteReadIndexCheckpoint(t *testing.T) {
	t.Parallel()

	b := newCheckpointTestBuilder(t)

	const cpID = uint64(23)
	require.NoError(t, b.createReadIndexCheckpoint(t.Context(), cpID, 0))

	dir := b.pebbleStore.QueryCheckpointReadIndexDir(cpID)
	require.True(t, dal.CheckpointDirReady(dir))

	require.NoError(t, b.deleteReadIndexCheckpoint(cpID))

	_, err := os.Stat(dir)
	require.True(t, os.IsNotExist(err), "checkpoint dir must be gone after delete")

	// Deleting an already-absent checkpoint is a tolerated no-op.
	require.NoError(t, b.deleteReadIndexCheckpoint(cpID))
}

func TestDeleteReadIndexCheckpointDefersRemovalForAcquiredReader(t *testing.T) {
	t.Parallel()

	b := newCheckpointTestBuilder(t)

	const cpID = uint64(29)
	require.NoError(t, b.createReadIndexCheckpoint(t.Context(), cpID, 0))
	release, acquired := b.pebbleStore.AcquireQueryCheckpoint(cpID)
	require.True(t, acquired)

	require.NoError(t, b.deleteReadIndexCheckpoint(cpID))
	require.True(t, dal.CheckpointDirReady(b.pebbleStore.QueryCheckpointReadIndexDir(cpID)))

	release()
	_, err := os.Stat(b.pebbleStore.QueryCheckpointReadIndexDir(cpID))
	require.True(t, os.IsNotExist(err))
}
