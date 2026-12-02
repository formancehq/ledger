package wal

import (
	"os"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"
)

// A child forked by os/exec shares the parent's open file descriptions until
// it execs, including the flock on etcd WAL segments. Creating a WAL must not
// depend on reacquiring a segment lock it released, or a concurrent fork makes
// it fail with fileutil.ErrLocked.
//
// Not parallel: the fork storm would also stress the close/reopen paths of
// unrelated parallel tests in this binary.
func TestNew_FreshWALSurvivesConcurrentForks(t *testing.T) {
	logger := logging.FromContext(logging.TestingContext())
	meter := noop.NewMeterProvider().Meter("test")

	// Exec of a directory fails in the child right after the fork, the
	// cheapest fork available through os/exec's machinery.
	notExecutable := t.TempDir()
	stop := make(chan struct{})
	var spawners sync.WaitGroup
	for range 8 {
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
	defer spawners.Wait()
	defer close(stop)

	errs := make(chan error, 8*25*2)
	var creators sync.WaitGroup
	for range 8 {
		creators.Go(func() {
			for range 25 {
				w, err := New(t.TempDir(), logger, meter)
				if err != nil {
					errs <- err

					continue
				}
				errs <- w.Close()
				errs <- w.snapshotter.Close()
			}
		})
	}
	creators.Wait()
	close(errs)

	for err := range errs {
		require.NoError(t, err)
	}
}
