package wal

import (
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"
)

// A child forked by os/exec shares the parent's open file descriptions until
// it execs, including the flock on etcd WAL segments. A WAL path that closes
// segments and locks them again must not fail with fileutil.ErrLocked because
// of a concurrent fork.
//
// These tests are not parallel: the fork storm would also stress the
// close/reopen paths of unrelated parallel tests in this binary.

const (
	forkStormWorkers    = 8
	forkStormIterations = 25
)

// startForkStorm forks continuously until the test ends.
func startForkStorm(t *testing.T) {
	t.Helper()

	// Exec of a directory fails in the child right after the fork, the
	// cheapest fork available through os/exec's machinery.
	notExecutable := t.TempDir()
	stop := make(chan struct{})
	var spawners sync.WaitGroup
	for range forkStormWorkers {
		spawners.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				p, err := os.StartProcess(notExecutable, []string{notExecutable}, &os.ProcAttr{})
				if err == nil {
					_, _ = p.Wait() // The fork is the point; the child's outcome is irrelevant.
				}
			}
		})
	}
	t.Cleanup(func() {
		close(stop)
		spawners.Wait()
	})
}

// runForkStormWorkers runs work concurrently under a fork storm and fails the
// test on any returned error.
func runForkStormWorkers(t *testing.T, work func(dir string) error) {
	t.Helper()

	startForkStorm(t)
	errs := make(chan error, forkStormWorkers)
	var workers sync.WaitGroup
	for range forkStormWorkers {
		dir := t.TempDir()
		workers.Go(func() { errs <- work(dir) })
	}
	workers.Wait()
	close(errs)

	for err := range errs {
		require.NoError(t, err)
	}
}

func closeTestWAL(w *DefaultWAL) error {
	if err := w.Close(); err != nil {
		return err
	}

	return w.snapshotter.Close()
}

func TestNew_FreshWALSurvivesConcurrentForks(t *testing.T) {
	logger := logging.FromContext(logging.TestingContext())
	meter := noop.NewMeterProvider().Meter("test")

	runForkStormWorkers(t, func(string) error {
		for range forkStormIterations {
			w, err := New(t.TempDir(), logger, meter)
			if err != nil {
				return err
			}
			if err := closeTestWAL(w); err != nil {
				return err
			}
		}

		return nil
	})
}

func TestNew_ExistingWALSurvivesConcurrentForks(t *testing.T) {
	logger := logging.FromContext(logging.TestingContext())
	meter := noop.NewMeterProvider().Meter("test")

	runForkStormWorkers(t, func(dir string) error {
		for i := range uint64(forkStormIterations) {
			w, err := New(dir, logger, meter)
			if err != nil {
				return err
			}
			if err := w.Append(hs(1, 1, i+1), []*raftpb.Entry{ent(i+1, 1, nil)}); err != nil {
				return err
			}
			if err := closeTestWAL(w); err != nil {
				return err
			}
		}

		return nil
	})
}

// One worker: tearWALTail fails the test through require, which must run on
// the test goroutine.
func TestNew_RepairedWALSurvivesConcurrentForks(t *testing.T) {
	logger := logging.FromContext(logging.TestingContext())
	meter := noop.NewMeterProvider().Meter("test")
	dir := t.TempDir()
	startForkStorm(t)

	for i := range uint64(forkStormIterations) {
		w, err := New(dir, logger, meter)
		require.NoError(t, err)
		require.NoError(t, w.Append(hs(1, 1, i+1), []*raftpb.Entry{ent(i+1, 1, nil)}))
		require.NoError(t, closeTestWAL(w))
		tearWALTail(t, filepath.Join(dir, etcdWalDir))
	}

	w, err := New(dir, logger, meter)
	require.NoError(t, err)
	require.NoError(t, closeTestWAL(w))
	broken, err := filepath.Glob(filepath.Join(dir, etcdWalDir, "*.broken"))
	require.NoError(t, err)
	require.NotEmpty(t, broken, "the torn tail must have been repaired")
}
