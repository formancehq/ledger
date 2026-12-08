//go:build e2e

package cluster

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"
	"github.com/formancehq/go-libs/v5/pkg/testing/testservice"
	cmdserver "github.com/formancehq/ledger/v3/cmd/server"
	"github.com/formancehq/ledger/v3/internal/infra/membership"
	"github.com/formancehq/ledger/v3/internal/pkg/network"
	"github.com/formancehq/ledger/v3/internal/proto/clusterpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
	"github.com/formancehq/ledger/v3/pkg/testserver"
	jose "github.com/go-jose/go-jose/v4"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.opentelemetry.io/otel/metric/noop"
)

type synchronizedOutput struct {
	mu sync.Mutex
	b  strings.Builder
}

func (o *synchronizedOutput) Write(p []byte) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.b.Write(p)
}

func (o *synchronizedOutput) String() string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.b.String()
}

// TestOIDCJoinerChild runs only in the subprocess launched by the E2E spec.
// The parent transfers already-bound sockets through ExtraFiles before releasing them.
func TestOIDCJoinerChild(t *testing.T) {
	raw := os.Getenv("LEDGER_OIDC_JOINER_ARGS")
	if raw == "" {
		return
	}
	var args []string
	if err := json.Unmarshal([]byte(raw), &args); err != nil {
		t.Fatal(err)
	}
	listeners := make([]net.Listener, 4)
	for i := range listeners {
		file := os.NewFile(uintptr(3+i), fmt.Sprintf("joiner-listener-%d", i))
		listener, err := net.FileListener(file)
		_ = file.Close()
		if err != nil {
			t.Fatal(err)
		}
		listeners[i] = listener
	}
	cmd := cmdserver.NewRunCommandWithBindings(network.Bindings{
		HTTP: listeners[0], Service: listeners[1], Peer: listeners[2], Raft: listeners[3],
	})
	cmd.SetArgs(args)
	if err := cmd.Execute(); err != nil {
		t.Fatal(err)
	}
}

// Only the OIDC HTTP response is perturbed. WAL, Pebble, PVCs and Raft traffic
// are never edited by the test. The same node dirs are reused after startup
// fails, as they would be after a container restart.
var _ = Describe("Joiner OIDC network failure before restart", func() {
	It("retains outbound Raft routing after the OIDC endpoint recovers", func() {
		ctx := logging.TestingContext()
		certs, err := testserver.GenerateTestCerts(GinkgoT().TempDir())
		Expect(err).To(Succeed())

		key, err := rsa.GenerateKey(rand.Reader, 2048)
		Expect(err).To(Succeed())
		jwks := map[string]any{"keys": []jose.JSONWebKey{{Key: &key.PublicKey, KeyID: "network-test", Algorithm: string(jose.RS256), Use: "sig"}}}
		var oidcAvailable atomic.Bool
		var issuer *httptest.Server
		issuer = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !oidcAvailable.Load() {
				http.Error(w, "temporary network failure", http.StatusServiceUnavailable)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case "/.well-known/openid-configuration":
				_ = json.NewEncoder(w).Encode(map[string]string{"issuer": issuer.URL, "jwks_uri": issuer.URL + "/jwks"})
			case "/jwks":
				_ = json.NewEncoder(w).Encode(jwks)
			default:
				http.NotFound(w, r)
			}
		}))
		DeferCleanup(issuer.Close)

		leaderLease := testserver.AllocateNodeLease()
		const clusterSecret = "oidc-network-restart-cluster-secret"
		leaderWAL, leaderData := GinkgoT().TempDir(), GinkgoT().TempDir()
		joinerWAL, joinerData := GinkgoT().TempDir(), GinkgoT().TempDir()

		common := func(id int, lease *testserver.NodeLease, walDir, dataDir string, output io.Writer) []testservice.Instrumentation {
			return append(testserver.DefaultTestInstruments(testserver.TestNodeConfig{
				NodeID: id, ClusterID: "oidc-network-restart", Ports: lease.Ports(),
				WalDir: walDir, DataDir: dataDir, Output: output, TickInterval: 100 * time.Millisecond,
			}),
				testserver.WithTLSMode("required"),
				testserver.WithTLSCertFile(certs.ServerCertFile),
				testserver.WithTLSKeyFile(certs.ServerKeyFile),
				testserver.WithTLSCACertFile(certs.CACertFile),
				testserver.WithClusterSecret(clusterSecret),
			)
		}

		leaderOutput := &synchronizedOutput{}
		leaderInstruments := append(common(1, leaderLease, leaderWAL, leaderData, io.MultiWriter(GinkgoWriter, leaderOutput)), testserver.WithBootstrap())
		leader := leaderLease.NewService(cmdserver.NewRunCommandWithBindings, testservice.WithInstruments(leaderInstruments...))
		Expect(leader.Start(ctx)).To(Succeed())
		DeferCleanup(func() {
			stopCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_ = leader.Stop(stopCtx)
		})
		_, leaderClient, conn, err := newTLSGRPCClient(leaderLease.Ports().GRPC(), certs.CACertFile)
		Expect(err).To(Succeed())
		DeferCleanup(func() { _ = conn.Close() })
		Eventually(func(g Gomega) {
			state, err := leaderClient.GetClusterState(ctx, &clusterpb.GetClusterStateRequest{})
			g.Expect(err).To(Succeed())
			g.Expect(state.GetLeader()).To(Equal(uint64(1)))
		}).Within(10 * time.Second).Should(Succeed())

		// Failed Fx startup holds Pebble's lock until the process exits. Transfer
		// the lease's bound sockets to the child before releasing them here.
		joinerLease := testserver.AllocateNodeLease()
		httpAddr := fmt.Sprintf("127.0.0.1:%d", joinerLease.Ports().HTTP())
		httpPort := fmt.Sprint(joinerLease.Ports().HTTP())
		raftPort := fmt.Sprint(joinerLease.Ports().Raft())
		grpcPort := fmt.Sprint(joinerLease.Ports().GRPC())
		peerPort := fmt.Sprint(joinerLease.Ports().Peer())
		joinerArgs := []string{
			"run", "--node-id", "2", "--cluster-id", "oidc-network-restart",
			"--http-port", httpPort, "--wal-dir", joinerWAL, "--data-dir", joinerData,
			"--bind-addr", ":" + raftPort, "--grpc-port", grpcPort, "--grpc-peer-port", peerPort,
			"--maintenance-interval", "5s", "--raft-tick-interval", "100ms",
			"--raft-heartbeat-tick", "1", "--raft-election-tick", "10",
			"--health-wal-threshold", "1", "--health-data-threshold", "1",
			"--health-wal-resume-threshold", "0.99", "--health-data-resume-threshold", "0.99",
			"--tls-mode", "required", "--tls-cert-file", certs.ServerCertFile,
			"--tls-key-file", certs.ServerKeyFile, "--tls-ca-cert-file", certs.CACertFile,
			"--cluster-secret", clusterSecret,
			"--join", fmt.Sprintf("127.0.0.1:%d", leaderLease.Ports().Raft()),
			"--auth-enabled", "--auth-issuer", issuer.URL, "--auth-service", "ledger",
		}
		startJoiner := func(childCtx context.Context, output io.Writer) *exec.Cmd {
			argsJSON, err := json.Marshal(joinerArgs[1:])
			Expect(err).To(Succeed())
			binary, err := os.Executable()
			Expect(err).To(Succeed())
			bindings := joinerLease.NextGeneration()
			listeners := []net.Listener{bindings.HTTP, bindings.Service, bindings.Peer, bindings.Raft}
			files := make([]*os.File, 0, len(listeners))
			for _, listener := range listeners {
				file, fileErr := listener.(*net.TCPListener).File()
				Expect(fileErr).To(Succeed())
				files = append(files, file)
			}
			child := exec.CommandContext(childCtx, binary, "-test.run=^TestOIDCJoinerChild$")
			child.Env = append(os.Environ(), "LEDGER_OIDC_JOINER_ARGS="+string(argsJSON))
			child.ExtraFiles = files
			child.Stdout, child.Stderr = output, output
			startErr := child.Start()
			for _, file := range files {
				Expect(file.Close()).To(Succeed())
			}
			for _, listener := range listeners {
				Expect(listener.Close()).To(Succeed())
			}
			Expect(startErr).To(Succeed())
			return child
		}
		firstCtx, cancelFirst := context.WithTimeout(ctx, 30*time.Second)
		defer cancelFirst()
		firstOutput := &bytes.Buffer{}
		first := startJoiner(firstCtx, firstOutput)
		firstErr := first.Wait()
		fmt.Fprintln(GinkgoWriter, "First joiner output:\n", firstOutput.String())
		Expect(firstCtx.Err()).NotTo(HaveOccurred(), "first joiner timed out:\n%s", firstOutput.String())
		Expect(firstErr).To(HaveOccurred(), firstOutput.String())
		Expect(firstOutput.String()).To(ContainSubstring("discovering OIDC configuration"))
		// The learner now waits for a donor checkpoint before replay, so the
		// old rehydration log no longer appears on this startup path. Check the
		// durable peer row directly while the first process is stopped.
		store, err := dal.NewStore(joinerData, logging.Testing(),
			noop.NewMeterProvider().Meter("oidc-network-restart"), dal.DefaultConfig())
		Expect(err).To(Succeed())
		peers, err := membership.NewPeerStore(store).LoadAll()
		Expect(err).To(Succeed())
		Expect(peers).To(HaveKey(uint64(1)))
		Expect(store.Close()).To(Succeed())

		// Restore the only faulted network endpoint and restart the same node
		// against the same WAL and Pebble directories.
		leaderOutputBeforeRestart := len(leaderOutput.String())
		oidcAvailable.Store(true)
		secondOutput := &synchronizedOutput{}
		second := startJoiner(ctx, secondOutput)
		secondDone := make(chan error, 1)
		go func() { secondDone <- second.Wait() }()
		DeferCleanup(func() {
			_ = second.Process.Kill()
			<-secondDone
		})
		Eventually(func() bool {
			conn, err := net.DialTimeout("tcp", httpAddr, 100*time.Millisecond)
			if err == nil {
				_ = conn.Close()
				return true
			}
			return false
		}).Within(15*time.Second).Should(BeTrue(), secondOutput.String())
		Eventually(secondOutput.String).Within(15 * time.Second).
			Should(ContainSubstring("Restart detected: WAL already has ConfState"))
		Eventually(func() string { return leaderOutput.String()[leaderOutputBeforeRestart:] }).Within(5 * time.Second).
			Should(ContainSubstring("Peer 2 connected on high priority stream"))

		// A missing outbound peer route emits this on every Raft tick. A healthy
		// restarted learner must neither drop messages nor rely on its peers'
		// inbound streams to discover the missing address.
		Consistently(secondOutput.String).Within(3 * time.Second).ProbeEvery(100 * time.Millisecond).
			ShouldNot(ContainSubstring("No send channel for peer, dropping messages"))
	})
})
