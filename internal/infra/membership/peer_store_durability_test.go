package membership

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// peerSyncFS observes the WAL fsync performed by a lifecycle commit. The
// subprocess keeps this process-global Pebble filesystem hook isolated from
// parallel tests in the package.
type peerSyncFS struct {
	vfs.FS

	path  string
	armed atomic.Bool
	syncs atomic.Int32
}

func (fs *peerSyncFS) wrap(name string, file vfs.File) vfs.File {
	if strings.HasPrefix(name, fs.path) && strings.HasSuffix(name, ".log") {
		return &peerSyncFile{File: file, fs: fs}
	}

	return file
}

func (fs *peerSyncFS) Create(name string, category vfs.DiskWriteCategory) (vfs.File, error) {
	file, err := fs.FS.Create(name, category)
	if err != nil {
		return nil, err
	}

	return fs.wrap(name, file), nil
}

func (fs *peerSyncFS) OpenReadWrite(name string, category vfs.DiskWriteCategory, opts ...vfs.OpenOption) (vfs.File, error) {
	file, err := fs.FS.OpenReadWrite(name, category, opts...)
	if err != nil {
		return nil, err
	}

	return fs.wrap(name, file), nil
}

func (fs *peerSyncFS) ReuseForWrite(oldname, newname string, category vfs.DiskWriteCategory) (vfs.File, error) {
	file, err := fs.FS.ReuseForWrite(oldname, newname, category)
	if err != nil {
		return nil, err
	}

	return fs.wrap(newname, file), nil
}

type peerSyncFile struct {
	vfs.File

	fs *peerSyncFS
}

func (f *peerSyncFile) Sync() error {
	if f.fs.armed.Load() {
		f.fs.syncs.Add(1)
	}

	return f.File.Sync()
}

func (f *peerSyncFile) SyncData() error {
	if f.fs.armed.Load() {
		f.fs.syncs.Add(1)
	}

	return f.File.SyncData()
}

func TestPeerStoreLifecycleWritesSyncBeforeAbruptExit(t *testing.T) {
	if mode := os.Getenv("LEDGER_PEER_SYNC_CHILD"); mode != "" {
		dir := os.Getenv("LEDGER_PEER_SYNC_DIR")
		fs := &peerSyncFS{FS: vfs.Default, path: filepath.Join(dir, "live") + string(filepath.Separator)}
		vfs.Default = fs
		store, err := dal.NewStore(dir, logging.Testing(), noop.NewMeterProvider().Meter("peer-sync"), dal.DefaultConfig())
		require.NoError(t, err)
		peers := NewPeerStore(store)
		id := fixedInstanceID(7)
		require.NoError(t, peers.Put(7, "old:7000", "old:8000", id, nil))
		fs.armed.Store(true)
		switch mode {
		case "refresh":
			_, err = peers.PutLocal(7, "new:7000", "new:8000", id, nil)
		case "delete":
			err = peers.Delete(7)
		default:
			t.Fatalf("unknown lifecycle mode %q", mode)
		}
		require.NoError(t, err)
		if fs.syncs.Load() == 0 {
			fmt.Fprintln(os.Stderr, "lifecycle write returned without syncing Pebble WAL")
			os.Exit(9)
		}
		// Model a process exit after the lifecycle write, without Store.Close.
		os.Exit(0)
	}

	for _, mode := range []string{"refresh", "delete"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			binary, err := os.Executable()
			require.NoError(t, err)
			cmd := exec.Command(binary, "-test.run=^TestPeerStoreLifecycleWritesSyncBeforeAbruptExit$")
			cmd.Env = append(os.Environ(), "LEDGER_PEER_SYNC_CHILD="+mode, "LEDGER_PEER_SYNC_DIR="+dir)
			output, err := cmd.CombinedOutput()
			require.NoError(t, err, string(output))
			store, err := dal.NewStore(dir, logging.Testing(), noop.NewMeterProvider().Meter("peer-sync"), dal.DefaultConfig())
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, store.Close()) })
			peers, err := NewPeerStore(store).LoadAll()
			require.NoError(t, err)
			if mode == "refresh" {
				require.Equal(t, "new:7000", peers[7].RaftAddress)
				require.Equal(t, "new:8000", peers[7].ServiceAddress)
			} else {
				require.NotContains(t, peers, uint64(7))
			}
		})
	}
}
