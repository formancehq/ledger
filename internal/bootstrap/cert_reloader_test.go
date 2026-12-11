package bootstrap

import (
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/fsnotify/fsnotify"
	"github.com/stretchr/testify/require"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/pkg/testserver"
)

func TestCertReloader_InitialLoad(t *testing.T) {
	t.Parallel()

	certs := generateTestCerts(t)
	r, err := NewCertReloader(TLSConfig{
		CertFile: certs.ServerCertFile,
		KeyFile:  certs.ServerKeyFile,
		CAFile:   certs.CACertFile,
	})
	require.NoError(t, err)

	srv, err := r.GetCertificate(nil)
	require.NoError(t, err)
	require.NotEmpty(t, srv.Certificate)

	cli, err := r.GetClientCertificate(nil)
	require.NoError(t, err)
	require.NotEmpty(t, cli.Certificate)

	require.NotNil(t, r.ClientCAs())
}

func TestCertReloader_GetCertificate_ReturnsErrWhenUnset(t *testing.T) {
	t.Parallel()

	r, err := NewCertReloader(TLSConfig{})
	require.NoError(t, err)

	_, err = r.GetCertificate(nil)
	require.Error(t, err)
}

// withFastReloaderPolling shortens the poll fallback for the duration of a
// single test. Belt-and-braces against flaky fsnotify backends — and since
// fsnotify on macOS occasionally misses Rename events on symlink swaps, the
// polling fallback is the contract we care about anyway.
func withFastReloaderPolling(t *testing.T, d time.Duration) {
	t.Helper()
	prev := certReloaderPollInterval
	certReloaderPollInterval = d
	t.Cleanup(func() { certReloaderPollInterval = prev })
}

// TestCertReloader_ReloadsServerCertOnFileChange copies a fresh keypair over
// the cert/key paths and asserts that GetCertificate returns the new
// fingerprint without restarting the process. This is the regression contract
// for #348 — cert-manager-style rotations must be picked up live.
func TestCertReloader_ReloadsServerCertOnFileChange(t *testing.T) {
	withFastReloaderPolling(t, 50*time.Millisecond)

	// First keypair: written to the paths the reloader watches.
	dir := t.TempDir()
	first, err := testserver.GenerateTestCerts(dir)
	require.NoError(t, err)

	r, err := NewCertReloader(TLSConfig{
		CertFile: first.ServerCertFile,
		KeyFile:  first.ServerKeyFile,
		CAFile:   first.CACertFile,
	})
	require.NoError(t, err)

	logger := logging.Testing()
	ctx := t.Context()

	r.Start(ctx, logger)
	defer r.Stop()

	initial, err := r.GetCertificate(nil)
	require.NoError(t, err)
	initialFP := certFingerprint(t, initial.Certificate[0])

	// Second keypair: generated in a sibling temp dir, then byte-copied over
	// the paths the reloader is watching. fsnotify should pick this up;
	// the polling fallback would catch it within a minute anyway.
	swapDir := t.TempDir()
	second, err := testserver.GenerateTestCerts(swapDir)
	require.NoError(t, err)

	copyFile(t, second.ServerCertFile, first.ServerCertFile)
	copyFile(t, second.ServerKeyFile, first.ServerKeyFile)

	require.Eventually(t, func() bool {
		cert, getErr := r.GetCertificate(nil)
		if getErr != nil {
			return false
		}

		return certFingerprint(t, cert.Certificate[0]) != initialFP
	}, 10*time.Second, 50*time.Millisecond,
		"GetCertificate must return the rotated cert after the file is replaced")
}

// TestCertReloader_ReloadsCAOnFileChange covers the trust-pool side: a fresh
// CA bundle on disk must rebuild the *x509.CertPool the server uses to verify
// client certs.
func TestCertReloader_ReloadsCAOnFileChange(t *testing.T) {
	withFastReloaderPolling(t, 50*time.Millisecond)

	dir := t.TempDir()
	first, err := testserver.GenerateTestCerts(dir)
	require.NoError(t, err)

	r, err := NewCertReloader(TLSConfig{
		CertFile: first.ServerCertFile,
		KeyFile:  first.ServerKeyFile,
		CAFile:   first.CACertFile,
	})
	require.NoError(t, err)

	logger := logging.Testing()
	ctx := t.Context()

	r.Start(ctx, logger)
	defer r.Stop()

	initialPool := r.ClientCAs()
	require.NotNil(t, initialPool)

	// Replace the CA file with a completely fresh one from a different
	// testserver.GenerateTestCerts run.
	swapDir := t.TempDir()
	second, err := testserver.GenerateTestCerts(swapDir)
	require.NoError(t, err)
	copyFile(t, second.CACertFile, first.CACertFile)

	require.Eventually(t, func() bool {
		pool := r.ClientCAs()
		// Pointer inequality is the contract: reload swaps the *CertPool
		// only when the PEM bytes actually changed, so a new pointer means
		// a new CA bundle was applied.
		return pool != nil && pool != initialPool
	}, 10*time.Second, 50*time.Millisecond,
		"ClientCAs must rebuild after the CA file is replaced")
}

// TestCertReloader_StopIsIdempotent guards against double-close panics from
// callers that don't centralize lifecycle (CLI tests, parallel fx graphs).
func TestCertReloader_StopIsIdempotent(t *testing.T) {
	t.Parallel()

	r, err := NewCertReloader(TLSConfig{})
	require.NoError(t, err)

	r.Stop()
	r.Stop() // must not panic
}

// TestCertReloader_StartWithoutStartIsNoOp ensures short-lived callers that
// never wire Stop don't leak goroutines: with Start uninvoked, no goroutine
// exists in the first place, and GetCertificate keeps working off the initial
// load.
func TestCertReloader_StartWithoutStartIsNoOp(t *testing.T) {
	t.Parallel()

	certs := generateTestCerts(t)
	r, err := NewCertReloader(TLSConfig{
		CertFile: certs.ServerCertFile,
		KeyFile:  certs.ServerKeyFile,
	})
	require.NoError(t, err)

	got, err := r.GetCertificate(nil)
	require.NoError(t, err)
	require.NotNil(t, got)

	// Stop() without Start() must still be safe.
	r.Stop()
}

// certFingerprint returns a sha256 of the DER-encoded leaf, so two distinct
// keypairs always produce distinct fingerprints even when the test fixture
// reuses the same serial/subject (testserver.GenerateTestCerts hardcodes both).
func certFingerprint(t *testing.T, der []byte) string {
	t.Helper()
	// Parse to make sure it's a valid cert; the hash itself is taken from
	// the raw DER so any change to the underlying public key is observable.
	_, err := x509.ParseCertificate(der)
	require.NoError(t, err)

	sum := sha256.Sum256(der)

	return hex.EncodeToString(sum[:])
}

// copyFile copies src over dst atomically enough for our reload tests: we
// write a tempfile next to dst then rename. The rename should fire a
// Create/Rename event on most fsnotify backends.
func copyFile(t *testing.T, src, dst string) {
	t.Helper()
	data, err := os.ReadFile(src)
	require.NoError(t, err)

	tmp, err := os.CreateTemp(filepath.Dir(dst), "swap-*")
	require.NoError(t, err)

	_, err = tmp.Write(data)
	require.NoError(t, err)
	require.NoError(t, tmp.Close())
	require.NoError(t, os.Rename(tmp.Name(), dst))
}

// feedbackLogger records reloader logs. Each error line also raises a Write
// event on a log file next to the certificate, as fsnotify does when the
// process log is redirected into the watched directory.
type feedbackLogger struct {
	logging.Logger

	mu     sync.Mutex
	errors []string
	infos  []string

	events  chan<- fsnotify.Event
	logFile string
	// maxFeedback bounds the injected events so a looping reloader ends the
	// test instead of spinning forever.
	maxFeedback int
}

func (l *feedbackLogger) Errorf(format string, args ...any) {
	l.mu.Lock()
	l.errors = append(l.errors, fmt.Sprintf(format, args...))
	n := len(l.errors)
	l.mu.Unlock()

	if n <= l.maxFeedback {
		l.events <- fsnotify.Event{Name: l.logFile, Op: fsnotify.Write}
	}
}

func (l *feedbackLogger) Infof(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.infos = append(l.infos, fmt.Sprintf(format, args...))
}

func (l *feedbackLogger) snapshot() (errs, infos []string) {
	l.mu.Lock()
	defer l.mu.Unlock()

	return slices.Clone(l.errors), slices.Clone(l.infos)
}

// TestCertReloader_MissingCertDoesNotLoopOnSiblingWrites is the EN-3627
// regression: with the certificate deleted and the process log written in the
// certificate's directory, every error line used to trigger another reload and
// another error line.
func TestCertReloader_MissingCertDoesNotLoopOnSiblingWrites(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		certs := generateTestCerts(t)
		dir := filepath.Dir(certs.ServerCertFile)

		r, err := NewCertReloader(TLSConfig{
			CertFile: certs.ServerCertFile,
			KeyFile:  certs.ServerKeyFile,
			CAFile:   certs.CACertFile,
		})
		require.NoError(t, err)

		initial, err := r.GetCertificate(nil)
		require.NoError(t, err)

		events := make(chan fsnotify.Event, 128)
		logger := &feedbackLogger{
			Logger:      logging.Testing(),
			events:      events,
			logFile:     filepath.Join(dir, "server.log"),
			maxFeedback: 64,
		}

		go r.watch(t.Context(), logger, events, nil)
		defer r.Stop()

		backup := filepath.Join(t.TempDir(), "server-cert.pem")
		copyFile(t, certs.ServerCertFile, backup)
		require.NoError(t, os.Remove(certs.ServerCertFile))
		events <- fsnotify.Event{Name: certs.ServerCertFile, Op: fsnotify.Remove}
		events <- fsnotify.Event{Name: dir, Op: fsnotify.Write}
		for range 10 {
			events <- fsnotify.Event{Name: filepath.Join(dir, "server.log"), Op: fsnotify.Write}
		}

		time.Sleep(time.Second)
		synctest.Wait()

		errs, _ := logger.snapshot()
		require.Len(t, errs, 1, "a missing certificate must be reported once, not once per event: %v", errs)
		require.Contains(t, errs[0], "no such file or directory")

		cur, err := r.GetCertificate(nil)
		require.NoError(t, err)
		require.Same(t, initial, cur, "the last good certificate must keep being served")

		copyFile(t, backup, certs.ServerCertFile)
		events <- fsnotify.Event{Name: certs.ServerCertFile, Op: fsnotify.Create}

		time.Sleep(time.Second)
		synctest.Wait()

		cur, err = r.GetCertificate(nil)
		require.NoError(t, err)
		require.NotSame(t, initial, cur, "restoring the certificate must reload it")

		errs, infos := logger.snapshot()
		require.Len(t, errs, 1)
		require.Len(t, infos, 1, "recovery must be reported once: %v", infos)
	})
}

// TestCertReloader_ReloadsOnlyOnTriggerPaths checks the event filter: a write
// to another file in the certificate's directory is ignored, while the
// Kubernetes `..data` swap entry reloads.
func TestCertReloader_ReloadsOnlyOnTriggerPaths(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		certs := generateTestCerts(t)
		dir := filepath.Dir(certs.ServerCertFile)

		r, err := NewCertReloader(TLSConfig{
			CertFile: certs.ServerCertFile,
			KeyFile:  certs.ServerKeyFile,
		})
		require.NoError(t, err)

		initial, err := r.GetCertificate(nil)
		require.NoError(t, err)

		events := make(chan fsnotify.Event, 1)
		go r.watch(t.Context(), logging.Testing(), events, nil)
		defer r.Stop()

		events <- fsnotify.Event{Name: filepath.Join(dir, "server.log"), Op: fsnotify.Write}
		time.Sleep(time.Second)
		synctest.Wait()

		cur, err := r.GetCertificate(nil)
		require.NoError(t, err)
		require.Same(t, initial, cur, "an unrelated file must not trigger a reload")

		events <- fsnotify.Event{Name: filepath.Join(dir, "..data"), Op: fsnotify.Create}
		time.Sleep(time.Second)
		synctest.Wait()

		cur, err = r.GetCertificate(nil)
		require.NoError(t, err)
		require.NotSame(t, initial, cur, "the ..data swap must trigger a reload")
	})
}

// TestCertReloader_CoalescesRotationEvents replaces the certificate, then the
// key, within one debounce window. A reload between the two writes would load
// a mismatched pair and log an error.
func TestCertReloader_CoalescesRotationEvents(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		certs := generateTestCerts(t)

		r, err := NewCertReloader(TLSConfig{
			CertFile: certs.ServerCertFile,
			KeyFile:  certs.ServerKeyFile,
		})
		require.NoError(t, err)

		next, err := testserver.GenerateTestCerts(t.TempDir())
		require.NoError(t, err)

		events := make(chan fsnotify.Event, 2)
		logger := &feedbackLogger{Logger: logging.Testing()}

		go r.watch(t.Context(), logger, events, nil)
		defer r.Stop()

		copyFile(t, next.ServerCertFile, certs.ServerCertFile)
		events <- fsnotify.Event{Name: certs.ServerCertFile, Op: fsnotify.Create}

		time.Sleep(certReloaderDebounce / 2)

		copyFile(t, next.ServerKeyFile, certs.ServerKeyFile)
		events <- fsnotify.Event{Name: certs.ServerKeyFile, Op: fsnotify.Create}

		time.Sleep(time.Second)
		synctest.Wait()

		errs, _ := logger.snapshot()
		require.Empty(t, errs, "the cert and key writes must be reloaded together")

		want, err := r.GetCertificate(nil)
		require.NoError(t, err)

		nextPair, err := NewCertReloader(TLSConfig{CertFile: next.ServerCertFile, KeyFile: next.ServerKeyFile})
		require.NoError(t, err)
		wantCert, err := nextPair.GetCertificate(nil)
		require.NoError(t, err)
		require.Equal(t, certFingerprint(t, wantCert.Certificate[0]), certFingerprint(t, want.Certificate[0]))
	})
}

// TestCertReloader_RelativePathsReloadOnFsnotify rotates a keypair configured
// with relative paths. The poll interval exceeds the deadline, so only an
// fsnotify event matched against the relative paths can reload it.
func TestCertReloader_RelativePathsReloadOnFsnotify(t *testing.T) {
	dir := t.TempDir()
	first, err := testserver.GenerateTestCerts(dir)
	require.NoError(t, err)

	t.Chdir(dir)

	r, err := NewCertReloader(TLSConfig{
		CertFile: filepath.Base(first.ServerCertFile),
		KeyFile:  filepath.Base(first.ServerKeyFile),
	})
	require.NoError(t, err)

	watcher, err := fsnotify.NewWatcher()
	require.NoError(t, err)
	t.Cleanup(func() { _ = watcher.Close() })

	for _, p := range r.watchPaths() {
		require.NoError(t, watcher.Add(p))
	}

	go r.watch(t.Context(), logging.Testing(), watcher.Events, watcher.Errors)
	defer r.Stop()

	initial, err := r.GetCertificate(nil)
	require.NoError(t, err)
	initialFP := certFingerprint(t, initial.Certificate[0])

	second, err := testserver.GenerateTestCerts(t.TempDir())
	require.NoError(t, err)

	copyFile(t, second.ServerCertFile, first.ServerCertFile)
	copyFile(t, second.ServerKeyFile, first.ServerKeyFile)

	require.Eventually(t, func() bool {
		cert, getErr := r.GetCertificate(nil)
		if getErr != nil {
			return false
		}

		return certFingerprint(t, cert.Certificate[0]) != initialFP
	}, 10*time.Second, 50*time.Millisecond,
		"a relative-path rotation must reload through fsnotify")
}

// TestCertReloader_KeepsPreviousStateOnCAFailure rotates a valid keypair next
// to an unreadable CA file. Nothing may be published until every file loads.
func TestCertReloader_KeepsPreviousStateOnCAFailure(t *testing.T) {
	t.Parallel()

	certs := generateTestCerts(t)

	r, err := NewCertReloader(TLSConfig{
		CertFile: certs.ServerCertFile,
		KeyFile:  certs.ServerKeyFile,
		CAFile:   certs.CACertFile,
	})
	require.NoError(t, err)

	initial, err := r.GetCertificate(nil)
	require.NoError(t, err)
	initialPool := r.ClientCAs()

	next, err := testserver.GenerateTestCerts(t.TempDir())
	require.NoError(t, err)

	copyFile(t, next.ServerCertFile, certs.ServerCertFile)
	copyFile(t, next.ServerKeyFile, certs.ServerKeyFile)
	require.NoError(t, os.Remove(certs.CACertFile))

	require.ErrorContains(t, r.reload(), "reading CA certificate")

	cur, err := r.GetCertificate(nil)
	require.NoError(t, err)
	require.Same(t, initial, cur, "a failed CA load must not publish the new keypair")
	require.Same(t, initialPool, r.ClientCAs())

	copyFile(t, next.CACertFile, certs.CACertFile)
	require.NoError(t, r.reload())

	cur, err = r.GetCertificate(nil)
	require.NoError(t, err)
	require.NotSame(t, initial, cur)
	require.NotSame(t, initialPool, r.ClientCAs())
}

// TestCertReloader_ReloadsOnSymlinkTargetEvents configures symlinked files
// and reports their rotation under the resolved target paths, as kqueue does
// for a watched symlink.
func TestCertReloader_ReloadsOnSymlinkTargetEvents(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		certs := generateTestCerts(t)
		linkDir := t.TempDir()

		certLink := filepath.Join(linkDir, "tls.crt")
		keyLink := filepath.Join(linkDir, "tls.key")
		require.NoError(t, os.Symlink(certs.ServerCertFile, certLink))
		require.NoError(t, os.Symlink(certs.ServerKeyFile, keyLink))

		r, err := NewCertReloader(TLSConfig{CertFile: certLink, KeyFile: keyLink})
		require.NoError(t, err)

		initial, err := r.GetCertificate(nil)
		require.NoError(t, err)

		certTarget, err := filepath.EvalSymlinks(certLink)
		require.NoError(t, err)
		keyTarget, err := filepath.EvalSymlinks(keyLink)
		require.NoError(t, err)

		events := make(chan fsnotify.Event, 2)
		go r.watch(t.Context(), logging.Testing(), events, nil)
		defer r.Stop()

		next, err := testserver.GenerateTestCerts(t.TempDir())
		require.NoError(t, err)

		copyFile(t, next.ServerCertFile, certTarget)
		copyFile(t, next.ServerKeyFile, keyTarget)
		events <- fsnotify.Event{Name: certTarget, Op: fsnotify.Write}
		events <- fsnotify.Event{Name: keyTarget, Op: fsnotify.Write}

		time.Sleep(time.Second)
		synctest.Wait()

		cur, err := r.GetCertificate(nil)
		require.NoError(t, err)
		require.NotSame(t, initial, cur, "an event on the symlink target must trigger a reload")
	})
}

// TestCertReloader_RepeatedFailureAcrossWindowsLogsOnce fails the same way in
// two separate debounce windows, then differently in a third.
func TestCertReloader_RepeatedFailureAcrossWindowsLogsOnce(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		certs := generateTestCerts(t)

		r, err := NewCertReloader(TLSConfig{
			CertFile: certs.ServerCertFile,
			KeyFile:  certs.ServerKeyFile,
		})
		require.NoError(t, err)

		events := make(chan fsnotify.Event, 1)
		logger := &feedbackLogger{Logger: logging.Testing()}

		go r.watch(t.Context(), logger, events, nil)
		defer r.Stop()

		backup := filepath.Join(t.TempDir(), "server-cert.pem")
		copyFile(t, certs.ServerCertFile, backup)
		require.NoError(t, os.Remove(certs.ServerCertFile))

		for range 2 {
			events <- fsnotify.Event{Name: certs.ServerCertFile, Op: fsnotify.Remove}
			time.Sleep(time.Second)
			synctest.Wait()
		}

		errs, _ := logger.snapshot()
		require.Len(t, errs, 1, "an identical failure in a later window must not be logged again: %v", errs)

		copyFile(t, backup, certs.ServerCertFile)
		require.NoError(t, os.Remove(certs.ServerKeyFile))
		events <- fsnotify.Event{Name: certs.ServerKeyFile, Op: fsnotify.Remove}
		time.Sleep(time.Second)
		synctest.Wait()

		errs, _ = logger.snapshot()
		require.Len(t, errs, 2, "a different failure must be logged: %v", errs)
	})
}
