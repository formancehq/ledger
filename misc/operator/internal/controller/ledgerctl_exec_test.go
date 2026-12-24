package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/httpstream"
	"k8s.io/apimachinery/pkg/util/httpstream/spdy"
	"k8s.io/apimachinery/pkg/util/remotecommand"
	"k8s.io/client-go/kubernetes"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestLedgerctlExecOutputWrappers(t *testing.T) {
	t.Parallel()

	for _, caller := range []string{"ledger", "cluster"} {
		for _, tlsMode := range []string{tlsModeDisabled, tlsModeOptional, tlsModeRequired} {
			for _, execFails := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/failure=%t", caller, tlsMode, execFails), func(t *testing.T) {
					t.Parallel()
					cluster, sts := scaleDownOwnershipFixture()
					sts.Spec.Template.Spec.Containers = []corev1.Container{{
						Name: ledgerContainer, Env: []corev1.EnvVar{{Name: "TLS_MODE", Value: tlsMode}},
					}}
					pod := ownedPod(sts, 0)
					requests := make(chan url.Values, 1)
					serverErrors := make(chan error, 1)
					clientDone := make(chan struct{})
					config := ledgerctlExecServer(t, pod, func(writer http.ResponseWriter, request *http.Request) {
						requests <- request.URL.Query()
						serverErrors <- serveLedgerctlExecStreams(writer, request, "command stdout", execFails, nil, clientDone)
					})
					clientset, err := kubernetes.NewForConfig(config)
					require.NoError(t, err)
					current := fake.NewClientBuilder().WithScheme(ownershipTestScheme(t)).WithObjects(sts).Build()
					ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
					defer cancel()
					var output string
					if caller == "ledger" {
						reconciler := &LedgerReconciler{Client: current, Config: config, Clientset: clientset}
						output, err = reconciler.ledgerctlExecOutput(ctx, cluster, 9999, ledgerctlInvocation{
							Args:   []string{"ledgers", "get", "--json"},
							Scopes: []string{"ledger:ReadLedger"},
						})
					} else {
						reconciler := &ClusterReconciler{Client: current, Config: config, Clientset: clientset}
						output, err = reconciler.ledgerctlExecOutput(ctx, cluster, 9999, ledgerctlInvocation{
							Args:   []string{"ledgers", "get", "--json"},
							Scopes: []string{"ledger:ReadLedger"},
						})
					}
					close(clientDone)
					if execFails {
						require.ErrorContains(t, err, "ledgerctl ledgers: exec failed:")
						require.ErrorContains(t, err, "exit code 7")
						require.ErrorContains(t, err, "command stderr")
						require.Empty(t, output)
					} else {
						require.NoError(t, err)
						require.Equal(t, "command stdout", output)
					}
					select {
					case err := <-serverErrors:
						require.NoError(t, err)
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					}
					query := <-requests
					require.Equal(t, ledgerContainer, query.Get("container"))
					require.Equal(t, "true", query.Get("stdout"))
					require.Equal(t, "true", query.Get("stderr"))
					require.Equal(t, mustLedgerctlCommand(t, podSelfServerAddr(headlessServiceName(cluster.Name), 9999), tlsMode, ledgerctlInvocation{
						Args:   []string{"ledgers", "get", "--json"},
						Scopes: []string{"ledger:ReadLedger"},
					}), query["command"])
				})
			}
		}
	}
}

func TestClusterLedgerctlExecSensitiveInput(t *testing.T) {
	t.Parallel()
	cluster, sts := scaleDownOwnershipFixture()
	pod := ownedPod(sts, 0)
	invocation := ledgerctlInvocation{
		Args:   []string{"events", "add-sink", "--kafka-sasl-credentials-stdin"},
		Scopes: []string{"ledger:WriteOps"},
		Stdin:  []byte(`{"username":"fixture-user","password":"fixture-password"}`),
	}
	requests := make(chan url.Values, 2)
	serverErrors := make(chan error, 2)
	clientDone := make(chan struct{}, 2)
	config := ledgerctlExecServer(t, pod, func(writer http.ResponseWriter, request *http.Request) {
		requests <- request.URL.Query()
		serverErrors <- serveLedgerctlExecStreams(writer, request, "", len(requests) == 1, invocation.Stdin, clientDone)
	})
	clientset, err := kubernetes.NewForConfig(config)
	require.NoError(t, err)
	current := fake.NewClientBuilder().WithScheme(ownershipTestScheme(t)).WithObjects(sts).Build()
	reconciler := &ClusterReconciler{Client: current, Config: config, Clientset: clientset}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for attempt := range 2 {
		output, err := reconciler.ledgerctlExecOutput(ctx, cluster, 9999, invocation)
		clientDone <- struct{}{}
		if attempt == 0 {
			require.EqualError(t, err, "ledgerctl events: exec with sensitive input failed")
		} else {
			require.NoError(t, err)
		}
		require.Empty(t, output)
		select {
		case err := <-serverErrors:
			require.NoError(t, err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	require.Len(t, requests, 2)
	for range 2 {
		query := <-requests
		require.Equal(t, "true", query.Get("stdin"))
		require.NotContains(t, query.Encode(), "fixture-user")
		require.NotContains(t, query.Encode(), "fixture-password")
		require.Len(t, query["command"], 3)
		require.Contains(t, query["command"][2], "--scopes ledger:WriteOps ")
	}
}

func ledgerctlExecServer(t *testing.T, pod *corev1.Pod, exec http.HandlerFunc) *rest.Config {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method == http.MethodGet && request.URL.Path == "/api/v1/namespaces/ns/pods/"+pod.Name {
			writer.Header().Set("Content-Type", "application/json")
			if err := json.NewEncoder(writer).Encode(pod); err != nil {
				t.Errorf("encoding pod: %v", err)
			}

			return
		}
		if request.Method != http.MethodPost || request.URL.Path != "/api/v1/namespaces/ns/pods/"+pod.Name+"/exec" {
			http.Error(writer, "unexpected request", http.StatusNotFound)

			return
		}
		exec(writer, request)
	}))
	t.Cleanup(server.Close)

	return &rest.Config{Host: server.URL}
}

func serveLedgerctlExecStreams(writer http.ResponseWriter, request *http.Request, stdout string, execFails bool, expectedStdin []byte, clientDone <-chan struct{}) error {
	if _, err := httpstream.Handshake(request, writer, []string{remotecommand.StreamProtocolV4Name}); err != nil {
		return err
	}
	type pendingStream struct {
		stream    httpstream.Stream
		replySent <-chan struct{}
	}
	streamCount := 3
	if request.URL.Query().Get("stdin") == "true" {
		streamCount++
	}
	streams := make(chan pendingStream, streamCount)
	connection := spdy.NewResponseUpgrader().UpgradeResponse(writer, request, func(stream httpstream.Stream, replySent <-chan struct{}) error {
		streams <- pendingStream{stream: stream, replySent: replySent}

		return nil
	})
	if connection == nil {
		return errors.New("SPDY upgrade failed")
	}
	defer func() {
		// The client may already have closed its socket after reading the
		// final status. A teardown error cannot change the command result.
		_ = connection.Close()
	}()
	byType := make(map[string]httpstream.Stream, streamCount)
	for range streamCount {
		select {
		case pending := <-streams:
			select {
			case <-pending.replySent:
				byType[pending.stream.Headers().Get(corev1.StreamType)] = pending.stream
			case <-request.Context().Done():
				return request.Context().Err()
			}
		case <-request.Context().Done():
			return request.Context().Err()
		}
	}
	for _, kind := range []string{corev1.StreamTypeStdout, corev1.StreamTypeStderr, corev1.StreamTypeError} {
		if byType[kind] == nil {
			return fmt.Errorf("missing %s stream", kind)
		}
	}
	stderr := "command stderr"
	if expectedStdin != nil {
		stream := byType[corev1.StreamTypeStdin]
		if stream == nil {
			return errors.New("missing stdin stream")
		}
		input, err := io.ReadAll(stream)
		if err != nil {
			return err
		}
		if !bytes.Equal(input, expectedStdin) {
			return errors.New("unexpected stdin payload")
		}
		// Simulate a command echoing sensitive input on both streams.
		stdout, stderr = string(input), string(input)
	}
	if _, err := io.WriteString(byType[corev1.StreamTypeStdout], stdout); err != nil {
		return err
	}
	if err := byType[corev1.StreamTypeStdout].Close(); err != nil {
		return err
	}
	if _, err := io.WriteString(byType[corev1.StreamTypeStderr], stderr); err != nil {
		return err
	}
	if err := byType[corev1.StreamTypeStderr].Close(); err != nil {
		return err
	}
	status := metav1.Status{Status: metav1.StatusSuccess}
	if execFails {
		status = metav1.Status{
			Status: metav1.StatusFailure, Reason: remotecommand.NonZeroExitCodeReason,
			Details: &metav1.StatusDetails{Causes: []metav1.StatusCause{{Type: remotecommand.ExitCodeCauseType, Message: "7"}}},
		}
	}

	statusStream, ok := byType[corev1.StreamTypeError].(interface {
		WriteData([]byte, bool) error
	})
	if !ok {
		return errors.New("SPDY status stream cannot write a final data frame")
	}
	payload, err := json.Marshal(status)
	if err != nil {
		return err
	}
	// Send the payload and FIN in one frame. Stream.Close writes an empty FIN
	// frame with a trailing zero-byte TCP write; the client may have read the
	// FIN and closed the connection before that write.
	if err := statusStream.WriteData(payload, true); err != nil {
		return err
	}
	// The client can finish reading the status before SPDY completes its
	// shutdown handshake. Once exec returns, the server can safely close.
	<-clientDone

	return nil
}

func TestLedgerctlExecOutputOwnershipWrappers(t *testing.T) {
	t.Parallel()
	for _, caller := range []string{"ledger", "cluster"} {
		for _, foreign := range []string{"StatefulSet", "Pod"} {
			t.Run(caller+"/"+foreign, func(t *testing.T) {
				t.Parallel()
				cluster, sts := scaleDownOwnershipFixture()
				pod := ownedPod(sts, 0)
				wantError := errResourceNameConflict
				if foreign == "StatefulSet" {
					sts.OwnerReferences = nil
				} else {
					pod.OwnerReferences = nil
					wantError = errPodNotOwned
				}
				current := fake.NewClientBuilder().WithScheme(ownershipTestScheme(t)).WithObjects(sts).Build()
				clientset := k8sfake.NewClientset(pod)
				var output string
				var err error
				if caller == "ledger" {
					reconciler := &LedgerReconciler{Client: current, Clientset: clientset,
						exec: func(context.Context, *rest.Config, kubernetes.Interface, string, string, string, []string) (*execResult, error) {
							t.Fatal("ownership refusal must not execute commands")

							return nil, nil
						},
					}
					output, err = reconciler.ledgerctlExecOutput(t.Context(), cluster, 8888, ledgerctlInvocation{
						Args:   []string{"ledgers", "get"},
						Scopes: []string{"ledger:ReadLedger"},
					})
				} else {
					reconciler := &ClusterReconciler{Client: current, Clientset: clientset}
					output, err = reconciler.ledgerctlExecOutput(t.Context(), cluster, 8888, ledgerctlInvocation{
						Args:   []string{"ledgers", "get"},
						Scopes: []string{"ledger:ReadLedger"},
					})
				}
				require.ErrorIs(t, err, wantError)
				require.Empty(t, output)
			})
		}
	}
}

func TestLedgerctlExecOutputInjectedExecutor(t *testing.T) {
	t.Parallel()
	for _, execFails := range []bool{false, true} {
		t.Run(fmt.Sprintf("failure=%t", execFails), func(t *testing.T) {
			t.Parallel()
			cluster, sts := scaleDownOwnershipFixture()
			sts.Spec.Template.Spec.Containers = []corev1.Container{{
				Name: ledgerContainer, Env: []corev1.EnvVar{{Name: "TLS_MODE", Value: tlsModeRequired}},
			}}
			current := fake.NewClientBuilder().WithScheme(ownershipTestScheme(t)).WithObjects(sts).Build()
			clientset := k8sfake.NewClientset(ownedPod(sts, 0))
			config := &rest.Config{Host: "https://unused.test"}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			injectedErr := errors.New("injected exec failed")
			calls := 0
			reconciler := &LedgerReconciler{Client: current, Config: config, Clientset: clientset,
				exec: func(actualCtx context.Context, actualConfig *rest.Config, actualClientset kubernetes.Interface, namespace, pod, container string, command []string) (*execResult, error) {
					calls++
					require.Same(t, ctx, actualCtx)
					require.Same(t, config, actualConfig)
					require.Same(t, clientset, actualClientset)
					require.Equal(t, cluster.Namespace, namespace)
					require.Equal(t, podName(cluster.Name, 0), pod)
					require.Equal(t, ledgerContainer, container)
					require.Equal(t, mustLedgerctlCommand(t, podSelfServerAddr(headlessServiceName(cluster.Name), 9999), tlsModeRequired, ledgerctlInvocation{
						Args:   []string{"ledgers", "get"},
						Scopes: []string{"ledger:ReadLedger"},
					}), command)
					if execFails {
						return &execResult{Stdout: "partial output"}, injectedErr
					}

					return &execResult{Stdout: "injected stdout", Stderr: "injected stderr"}, nil
				},
			}
			output, err := reconciler.ledgerctlExecOutput(ctx, cluster, 9999, ledgerctlInvocation{
				Args:   []string{"ledgers", "get"},
				Scopes: []string{"ledger:ReadLedger"},
			})
			require.Equal(t, 1, calls)
			if execFails {
				require.ErrorIs(t, err, injectedErr)
				require.ErrorContains(t, err, "ledgerctl ledgers")
				require.Empty(t, output)
			} else {
				require.NoError(t, err)
				require.Equal(t, "injected stdout", output)
			}
		})
	}
}
