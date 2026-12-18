package bootstrap

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/fx"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"
)

// certReloaderPollInterval is the time between two reloads. cert-manager
// renews a certificate well before it expires, so a one-minute lag is
// within the operational envelope.
//
// Variable rather than const so tests can shrink it; production code never
// reassigns it.
var certReloaderPollInterval = time.Minute

// CertReloader keeps the current TLS server key pair, client key pair, and
// trust pool in memory and refreshes them when the backing files change. It
// is wired into tls.Config via GetCertificate / GetClientCertificate /
// GetConfigForClient callbacks, so a long-running process picks up
// cert-manager rotations without a restart.
//
// Lifecycle:
//
//   - NewCertReloader(cfg) performs the initial load and returns a ready-to-use
//     instance even if Start is never called (used by short-lived CLIs and
//     tests, which don't need background reloading).
//   - Start(ctx, logger) launches the polling loop, which re-reads every
//     configured file each certReloaderPollInterval.
//   - Stop() ends the loop; Start/Stop are idempotent and safe to call in
//     any order.
type CertReloader struct {
	cfg TLSConfig

	// Atomic pointers so GetCertificate/GetClientCertificate are lock-free.
	serverCert atomic.Pointer[tls.Certificate]
	clientCert atomic.Pointer[tls.Certificate]
	caPool     atomic.Pointer[x509.CertPool]

	// mu serializes reload. caPEM is the last bytes loaded from CAFile, used
	// to skip a CertPool rebuild when the file content hasn't changed.
	mu    sync.Mutex
	caPEM []byte

	startOnce sync.Once
	stopOnce  sync.Once
	stopCh    chan struct{}
}

// NewCertReloader constructs a reloader and performs the initial load for the
// configured paths. Empty paths are simply skipped, which mirrors the
// pre-existing behavior of ServerTLSConfig / ClientTLSConfig — for example,
// a server with CAFile unset has no client trust pool.
func NewCertReloader(cfg TLSConfig) (*CertReloader, error) {
	r := &CertReloader{
		cfg:    cfg,
		stopCh: make(chan struct{}),
	}

	if err := r.reload(); err != nil {
		return nil, err
	}

	return r, nil
}

// reload re-reads all configured files and publishes them only once every one
// of them loaded, so a failure (e.g. a file written halfway through a
// rotation) leaves the previous certificate, key and CA pool in use.
func (r *CertReloader) reload() error {
	r.mu.Lock()
	defer r.mu.Unlock()

	var cert *tls.Certificate

	if r.cfg.CertFile != "" && r.cfg.KeyFile != "" {
		loaded, err := tls.LoadX509KeyPair(r.cfg.CertFile, r.cfg.KeyFile)
		if err != nil {
			return fmt.Errorf("loading certificate: %w", err)
		}

		cert = &loaded
	}

	var (
		pool  *x509.CertPool
		caPEM []byte
	)

	if r.cfg.CAFile != "" {
		var err error

		caPEM, err = os.ReadFile(r.cfg.CAFile)
		if err != nil {
			return fmt.Errorf("reading CA certificate: %w", err)
		}

		if !bytes.Equal(r.caPEM, caPEM) {
			pool = x509.NewCertPool()
			if !pool.AppendCertsFromPEM(caPEM) {
				return fmt.Errorf("failed to parse CA certificate from %s", r.cfg.CAFile)
			}
		}
	}

	if cert != nil {
		r.serverCert.Store(cert)
		r.clientCert.Store(cert)
	}

	if pool != nil {
		r.caPool.Store(pool)
		r.caPEM = caPEM
	}

	return nil
}

// GetCertificate is the tls.Config.GetCertificate callback for server-side
// handshakes. It returns the latest server certificate loaded from disk.
func (r *CertReloader) GetCertificate(_ *tls.ClientHelloInfo) (*tls.Certificate, error) {
	cert := r.serverCert.Load()
	if cert == nil {
		return nil, errors.New("no server certificate loaded")
	}

	return cert, nil
}

// GetClientCertificate is the tls.Config.GetClientCertificate callback for
// client-side handshakes. Returns an empty certificate (no client auth) when
// no key pair is configured — the caller-side guard, ClientTLSConfig, only
// installs this hook when CertFile/KeyFile are set, so the empty case is
// effectively unreachable in production but matters for tests.
func (r *CertReloader) GetClientCertificate(_ *tls.CertificateRequestInfo) (*tls.Certificate, error) {
	cert := r.clientCert.Load()
	if cert == nil {
		return &tls.Certificate{}, nil
	}

	return cert, nil
}

// ClientCAs returns the current CA trust pool, or nil when no CA was configured.
func (r *CertReloader) ClientCAs() *x509.CertPool {
	return r.caPool.Load()
}

// RootCAs is an alias for ClientCAs — semantically the same x509.CertPool is
// used for both inbound (ClientCAs) and outbound (RootCAs) trust in this
// codebase, since cluster nodes share a single CA bundle.
func (r *CertReloader) RootCAs() *x509.CertPool {
	return r.caPool.Load()
}

// Start launches the polling loop. It is idempotent: only the first call
// starts the goroutine; subsequent calls are no-ops. Safe to skip entirely (CLIs, tests) — GetCertificate keeps working
// against the initial load.
func (r *CertReloader) Start(ctx context.Context, logger logging.Logger) {
	r.startOnce.Do(func() {
		go r.run(ctx, logger)
	})
}

// RegisterCertReloaderLifecycle wires a reloader's Start/Stop into an fx
// Lifecycle. Safe to call with a nil reloader (e.g. TLS disabled): it's a
// no-op in that case. Pulled out to keep the bootstrap fx providers thin.
func RegisterCertReloaderLifecycle(lc fx.Lifecycle, r *CertReloader, logger logging.Logger) {
	if r == nil {
		return
	}

	lc.Append(fx.Hook{
		OnStart: func(ctx context.Context) error {
			r.Start(ctx, logger)

			return nil
		},
		OnStop: func(_ context.Context) error {
			r.Stop()

			return nil
		},
	})
}

// Stop signals the polling loop to exit. Idempotent. It returns without
// waiting for the goroutine to finish.
func (r *CertReloader) Stop() {
	r.stopOnce.Do(func() {
		close(r.stopCh)
	})
}

// run reloads every configured file on each tick until ctx or Stop ends it.
func (r *CertReloader) run(ctx context.Context, logger logging.Logger) {
	ticker := time.NewTicker(certReloaderPollInterval)
	defer ticker.Stop()

	reporter := reloadReporter{logger: logger}

	for {
		select {
		case <-ctx.Done():
			return
		case <-r.stopCh:
			return
		case <-ticker.C:
			reporter.report(r.reload())
		}
	}
}

// reloadReporter logs reload outcomes only when they change: the first
// failure, a different failure, and the recovery. A file that stays
// unreadable is reported once, however many ticks retry it.
type reloadReporter struct {
	logger  logging.Logger
	lastErr string
}

func (rr *reloadReporter) report(err error) {
	if err == nil {
		if rr.lastErr != "" {
			rr.logger.Infof("cert reloader: reload succeeded after failure: %s", rr.lastErr)
			rr.lastErr = ""
		}

		return
	}

	if msg := err.Error(); msg != rr.lastErr {
		rr.logger.Errorf("cert reloader: reload failed: %v", err)
		rr.lastErr = msg
	}
}
