package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"

	"github.com/Masterminds/semver/v3"
	corev1 "k8s.io/api/core/v1"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/remotecommand"
	"sigs.k8s.io/controller-runtime/pkg/log"

	ledgerv1alpha1 "github.com/formancehq/ledger/misc/operator/api/v1alpha1"
)

// execResult holds stdout/stderr from a pod exec command.
type execResult struct {
	Stdout string
	Stderr string
}

type ledgerctlExec func(
	ctx context.Context,
	cfg *rest.Config,
	clientset kubernetes.Interface,
	namespace, podName, container string,
	command []string,
) (*execResult, error)

const scaleDownLeaderNodeID int32 = 1

// podExec runs a command inside a container using the Kubernetes exec API.
func podExec(ctx context.Context, cfg *rest.Config, clientset kubernetes.Interface,
	namespace, podName, container string, command []string,
) (*execResult, error) {
	return streamPodExec(ctx, cfg, clientset, namespace, podName, container, command, nil)
}

// podExecWithStdin binds input before the executor is wrapped by ownedPodExec.
func podExecWithStdin(stdin []byte) ledgerctlExec {
	return func(ctx context.Context, cfg *rest.Config, clientset kubernetes.Interface,
		namespace, podName, container string, command []string,
	) (*execResult, error) {
		return streamPodExec(ctx, cfg, clientset, namespace, podName, container, command, stdin)
	}
}

func streamPodExec(ctx context.Context, cfg *rest.Config, clientset kubernetes.Interface,
	namespace, podName, container string, command []string, stdin []byte,
) (*execResult, error) {
	req := clientset.CoreV1().RESTClient().Post().
		Resource("pods").
		Name(podName).
		Namespace(namespace).
		SubResource("exec").
		VersionedParams(&corev1.PodExecOptions{
			Container: container,
			Command:   command,
			Stdin:     stdin != nil,
			Stdout:    true,
			Stderr:    true,
		}, scheme.ParameterCodec)

	exec, err := remotecommand.NewSPDYExecutor(cfg, "POST", req.URL())
	if err != nil {
		return nil, fmt.Errorf("creating SPDY executor: %w", err)
	}

	var stdout, stderr bytes.Buffer
	streams := remotecommand.StreamOptions{Stdout: &stdout, Stderr: &stderr}
	if stdin != nil {
		// Treat all remote output, including status messages, as potentially
		// echoing the credentials. A retry needs a fresh reader.
		streams.Stdin = bytes.NewReader(stdin)
		streams.Stdout, streams.Stderr = io.Discard, io.Discard
	}
	if err := exec.StreamWithContext(ctx, streams); err != nil {
		if stdin != nil {
			return nil, errors.New("exec with sensitive input failed")
		}

		return &execResult{
			Stdout: stdout.String(),
			Stderr: stderr.String(),
		}, fmt.Errorf("exec failed: %w (stdout: %s) (stderr: %s)", err, strings.TrimSpace(stdout.String()), strings.TrimSpace(stderr.String()))
	}

	return &execResult{
		Stdout: stdout.String(),
		Stderr: stderr.String(),
	}, nil
}

// podExecWithTimeout runs podExec under its own ledgerExecTimeout. Every
// operator-owned in-pod ledgerctl invocation must be bounded by a per-exec
// deadline so a single blocked exec — a stuck SPDY stream or a ledgerctl
// process sitting in its OTEL shutdown flush — cannot hold the whole reconcile.
// The Ledger reconcile path wraps its calls at each call site; the Cluster
// scale-down path, which reused the outer reconcile context, goes through this
// helper.
func podExecWithTimeout(ctx context.Context, cfg *rest.Config, clientset kubernetes.Interface,
	namespace, podName, container string, command []string,
) (*execResult, error) {
	execCtx, cancel := context.WithTimeout(ctx, ledgerExecTimeout)
	defer cancel()

	return podExec(execCtx, cfg, clientset, namespace, podName, container, command)
}

// nodeToRemove is a scale-down target classified by its pod state.
type nodeToRemove struct {
	ordinal int32
	nodeID  int32
	crashed bool
}

// raftScaleDown removes Raft nodes before StatefulSet scale-down.
// Every removed ordinal must pass the Raft membership check, regardless of
// its current Pod incarnation. Nodes are removed sequentially within each group.
// Leadership is transferred to node 1 (pod-0) first to ensure the leader isn't being removed.
//
// Crashed pods are force-removed first (bypassing Raft consensus) to restore
// quorum before attempting normal consensus-based removal of alive nodes.
//
// tlsMode is the TLS_MODE currently in effect on the running pods (read from
// the existing StatefulSet before the operator updates it); ledgerctl is
// configured accordingly so its connection matches what the pod's gRPC server
// expects.
func raftScaleDown(ctx context.Context, cfg *rest.Config, clientset kubernetes.Interface,
	ledger *ledgerv1alpha1.Cluster, currentReplicas, desiredReplicas int32, tlsMode string, exec ledgerctlExec,
) error {
	logger := log.FromContext(ctx)
	grpcPort := ledger.Spec.GrpcPort
	pod0 := podName(ledger.Name, 0)
	container := "ledger"
	serverAddr := podSelfServerAddr(headlessServiceName(ledger.Name), grpcPort)

	// Transfer leadership to node 1 (pod-0) so the leader is never among the removed nodes.
	logger.Info("transferring Raft leadership to node 1 before scale-down")
	transferCommand, err := ledgerctlCommand(serverAddr, tlsMode, ledgerctlInvocation{
		Args:   []string{"cluster", "transfer-leader", strconv.Itoa(int(scaleDownLeaderNodeID))},
		Scopes: []string{"ledger:WriteCluster"},
	})
	if err != nil {
		return err
	}
	result, err := exec(ctx, cfg, clientset, ledger.Namespace, pod0, container, transferCommand)
	if err != nil {
		// If already leader on node 1, that's fine — check for known benign messages.
		if result != nil && isAlreadyLeader(result.Stderr) {
			logger.Info("node 1 is already the leader")
		} else {
			return fmt.Errorf("transferring leadership to node 1: %w", err)
		}
	}

	// Partition nodes-to-remove into crashed (force) and alive (normal).
	// Pod status selects the removal mode; only Raft membership can establish
	// absence. A missing or Pending replacement may reuse a joined ordinal.
	// Force-removing crashed nodes first restores quorum for subsequent
	// consensus-based removals.
	var (
		crashedNodes []nodeToRemove
		aliveNodes   []nodeToRemove
	)
	for ordinal := currentReplicas - 1; ordinal >= desiredReplicas; ordinal-- {
		nodeID := ordinal + 1
		pod := podName(ledger.Name, int(ordinal))

		crashed := isPodCrashed(ctx, clientset, ledger.Namespace, pod)
		n := nodeToRemove{ordinal: ordinal, nodeID: nodeID, crashed: crashed}
		if crashed {
			crashedNodes = append(crashedNodes, n)
		} else {
			aliveNodes = append(aliveNodes, n)
		}
		logger.Info("classified node for scale-down",
			"nodeID", nodeID,
			"podOrdinal", ordinal,
			"crashed", crashed,
		)
	}

	// The leader pod runs both the server and ledgerctl. Only a release that
	// verifies absence lets its RemoveNode result stand alone.
	verified, err := podVerifiesRemoval(ctx, clientset, ledger.Namespace, pod0)
	if err != nil {
		return err
	}
	logger.Info("selected Raft removal confirmation",
		"verifiedRemoval", verified,
	)

	// Remove crashed nodes first with --force.
	if err := forceRemoveCrashedNodes(ctx, crashedNodes, func(nodeID int32) error {
		return removeNodeWithExec(ctx, cfg, clientset, ledger.Namespace, pod0, container, serverAddr, tlsMode, nodeID, true, verified, exec)
	}); err != nil {
		return err
	}

	// Remove alive nodes normally (highest ordinal first, already sorted).
	for _, n := range aliveNodes {
		if err := removeNodeWithExec(ctx, cfg, clientset, ledger.Namespace, pod0, container, serverAddr, tlsMode, n.nodeID, false, verified, exec); err != nil {
			return err
		}
	}

	return nil
}

// forceRemoveCrashedNodes force-removes every crashed node before returning an
// error. The leader refuses to force-remove a node while an unapplied
// membership change, such as its pending promotion, would add it back; that
// change applies only once the other crashed voters are gone. Failed removals
// are therefore deferred and retried once after another crashed node has been
// removed; with no such removal a retry cannot succeed, so the first error is
// returned. A node that still fails is left to the next reconcile, which
// removes every ordinal again: a verifying server succeeds without change for
// a node already absent, and the legacy check skips it through the status.
func forceRemoveCrashedNodes(ctx context.Context, crashedNodes []nodeToRemove, remove func(nodeID int32) error) error {
	logger := log.FromContext(ctx)

	var (
		deferred []nodeToRemove
		firstErr error
		removed  bool
	)
	for _, n := range crashedNodes {
		if err := remove(n.nodeID); err != nil {
			logger.Info("deferring force removal until the other crashed nodes are removed",
				"nodeID", n.nodeID,
				"error", err.Error(),
			)
			deferred = append(deferred, n)
			if firstErr == nil {
				firstErr = err
			}

			continue
		}
		removed = true
	}
	if !removed {
		return firstErr
	}

	for _, n := range deferred {
		if err := remove(n.nodeID); err != nil {
			return err
		}
	}

	return nil
}

// verifiedRemovalVersion is the first Ledger release whose RemoveNode verifies
// an absent target. It succeeds only when no unapplied ConfChange would add
// the node, and fails with FailedPrecondition otherwise. It is also a
// mandatory stopped upgrade, so no older server leads a cluster that runs it.
var verifiedRemovalVersion = semver.MustParse("3.0.0-rc.7")

// podVerifiesRemoval reports whether the operator must rely on RemoveNode
// alone. Only a published release tag older than verifiedRemovalVersion
// selects the legacy status check, because only such a tag proves that the
// server returns NotFound for an absent node. Every other image fails closed
// in verified mode: a newer release, a development build (its baseline tag
// does not say whether it contains the verification), an opaque tag, a digest
// or an untagged image. The legacy check on a verifying server would treat a
// node absent while its learner addition is still pending as removed. A
// non-verifying server in verified mode only fails the removal, which keeps
// replicas and PVCs. A pod that cannot be read is an error for the same
// reason.
func podVerifiesRemoval(ctx context.Context, clientset kubernetes.Interface, namespace, pod string) (bool, error) {
	p, err := clientset.CoreV1().Pods(namespace).Get(ctx, pod, metav1.GetOptions{})
	if err != nil {
		return false, fmt.Errorf("reading %s to select the Raft removal check: %w", pod, err)
	}
	tag, err := ledgerContainerTag(p.Spec.Containers)
	if err != nil {
		// A digest or untagged image names no release.
		return true, nil //nolint:nilerr // An unidentifiable image fails closed in verified mode.
	}
	if developmentImageSuffix.MatchString(tag) {
		return true, nil
	}
	version := canonicalVersion(tag)

	return version == nil || !version.LessThan(verifiedRemovalVersion), nil
}

// removeNodeWithExec executes ledgerctl cluster remove-node via pod exec. If force
// is true, --force is appended to bypass Raft consensus.
//
// With verified, the server proves the postcondition: remove-node succeeds
// only once the node is absent and no unapplied ConfChange would add it, so
// its exit status is the only signal. A status read could report a node
// absent while its learner addition is still pending, and that addition could
// commit after the pod is deleted. Without verified, an older server returns
// an error for an absent node, so the legacy status checks remain.
func removeNodeWithExec(ctx context.Context, cfg *rest.Config, clientset kubernetes.Interface,
	namespace, pod0, container, serverAddr, tlsMode string, nodeID int32, force, verified bool,
	exec ledgerctlExec,
) error {
	logger := log.FromContext(ctx)
	if verified {
		args, err := ledgerctlCommand(serverAddr, tlsMode, ledgerctlInvocation{
			Args:   removeNodeArgs(nodeID, force),
			Scopes: []string{"ledger:WriteCluster"},
		})
		if err != nil {
			return err
		}
		logger.Info("removing Raft node before scale-down",
			"nodeID", nodeID,
			"force", force,
			"verifiedRemoval", true,
		)
		if _, err := exec(ctx, cfg, clientset, namespace, pod0, container, args); err != nil {
			return fmt.Errorf("removing node %d (force=%v): %w", nodeID, force, err)
		}
		logger.Info("Raft node removal verified",
			"nodeID", nodeID,
			"force", force,
		)

		return nil
	}

	present, err := raftNodePresent(
		ctx, cfg, clientset,
		namespace, pod0, container, serverAddr, tlsMode, nodeID, force,
		exec,
	)
	if err != nil {
		return fmt.Errorf("checking Raft membership before removing node %d: %w", nodeID, err)
	}

	if !present {
		logger.Info("Raft node already absent before scale-down removal; postcondition satisfied",
			"nodeID", nodeID,
			"force", force,
		)

		return nil
	}

	args, err := ledgerctlCommand(serverAddr, tlsMode, ledgerctlInvocation{
		Args:   removeNodeArgs(nodeID, force),
		Scopes: []string{"ledger:WriteCluster"},
	})
	if err != nil {
		return err
	}

	logger.Info("removing Raft node before scale-down",
		"nodeID", nodeID,
		"force", force,
	)

	_, err = exec(ctx, cfg, clientset, namespace, pod0, container, args)
	if err != nil {
		// The RPC can fail after ConfChangeRemoveNode has committed (for
		// example while its tombstone is still waiting on Pebble). Verify the
		// actual membership postcondition rather than matching CLI text, which
		// may be intentionally sanitized by the gRPC server.
		stillPresent, statusErr := raftNodePresent(
			ctx, cfg, clientset,
			namespace, pod0, container, serverAddr, tlsMode, nodeID, force,
			exec,
		)
		if statusErr != nil {
			return fmt.Errorf(
				"removing node %d (force=%v): %w; membership verification after failure also failed: %w",
				nodeID, force, err, statusErr,
			)
		}

		if !stillPresent {
			logger.Info("Raft node absent after remove-node error; committed postcondition satisfied",
				"nodeID", nodeID,
				"force", force,
				"removeError", err.Error(),
			)

			return nil
		}

		return fmt.Errorf("removing node %d (force=%v): %w", nodeID, force, err)
	}

	logger.Info("successfully removed Raft node",
		"nodeID", nodeID,
		"force", force,
	)

	return nil
}

func removeNodeArgs(nodeID int32, force bool) []string {
	args := []string{"cluster", "remove-node", strconv.Itoa(int(nodeID))}
	if force {
		args = append(args, "--force")
	}

	return args
}

// raftNodePresent reports whether nodeID is in the current Raft membership.
// Normal removal uses leader routing. Force removal explicitly queries node 1,
// which raftScaleDown has already made the pod-0 leader, so the check remains a
// local raw Raft status read and never depends on a quorum-backed route during
// quorum-loss recovery. The leader-state check below still fails closed if
// leadership changes before removal.
func raftNodePresent(ctx context.Context, cfg *rest.Config, clientset kubernetes.Interface,
	namespace, pod0, container, serverAddr, tlsMode string, nodeID int32, force bool,
	exec ledgerctlExec,
) (bool, error) {
	statusArgs := []string{"cluster", "status"}
	if force {
		statusArgs = append(statusArgs, "--node-id", strconv.Itoa(int(scaleDownLeaderNodeID)))
	}
	statusArgs = append(statusArgs, "--json")
	args, err := ledgerctlCommand(serverAddr, tlsMode, ledgerctlInvocation{
		Args:   statusArgs,
		Scopes: []string{"ledger:ReadCluster"},
	})
	if err != nil {
		return false, err
	}
	result, err := exec(ctx, cfg, clientset, namespace, pod0, container, args)
	if err != nil {
		return false, fmt.Errorf("executing ledgerctl cluster status: %w", err)
	}
	if result == nil {
		return false, errors.New("executing ledgerctl cluster status returned no result")
	}

	var state struct {
		State string `json:"state"`
		Nodes []struct {
			ID uint32 `json:"id"`
		} `json:"nodes"`
	}
	if err := json.Unmarshal([]byte(result.Stdout), &state); err != nil {
		return false, fmt.Errorf("decoding ledgerctl cluster status JSON: %w", err)
	}
	if !strings.EqualFold(state.State, "leader") {
		return false, fmt.Errorf("cluster status was served by a non-leader node (state %q)", state.State)
	}

	for _, member := range state.Nodes {
		if int64(member.ID) == int64(nodeID) {
			return true, nil
		}
	}

	return false, nil
}

// ledgerctlCommand builds a shell command that runs ledgerctl with a short-lived
// JWT signed by the operator Credentials seed. The command is wrapped in
// sh -c so that the environment is expanded inside the pod.
//
// serverAddr is the host:port the client should dial. For in-pod execs the
// caller must pass a DNS name that the server certificate is issued for (the
// pod's own headless DNS, not 127.0.0.1 — server certs typically only cover
// service/headless SANs).
//
// tlsMode must reflect what the target pod's gRPC server is actually running
// (TLS_MODE env on the running container); when "required" or "optional" the
// CA cert mounted in the pod is used for server verification, otherwise the
// connection is plaintext.
//
// The token claims only the scopes the caller declares for the operation,
// so it stays valid against Pods whose signing-key allowlist predates scopes
// that this operator adds to its Credentials. Missing scopes and scopes not
// granted by the operator Credentials are rejected before execution.
func ledgerctlCommand(serverAddr, tlsMode string, invocation ledgerctlInvocation) ([]string, error) {
	if len(invocation.Args) == 0 || len(invocation.Scopes) == 0 {
		return nil, errors.New("ledgerctl invocation requires arguments and explicit token scopes")
	}
	for _, scope := range invocation.Scopes {
		if !slices.Contains(operatorCredentialScopes, scope) {
			return nil, fmt.Errorf("token scope %q is not granted by operator Credentials", scope)
		}
	}
	args, scopes := invocation.Args, invocation.Scopes

	// Wrap each caller-supplied arg in single quotes so shell metacharacters
	// surfaced from CRD fields (e.g. mirror-aws-iam-region, mirror-dsn) or
	// Kubernetes Secrets (e.g. operator-built DSN carrying a passwordFrom
	// value) cannot be interpreted by /bin/sh -- defense-in-depth even when
	// the producer already URL-encodes the value. serverAddr and the
	// TLS-flag fragment stay unquoted because they contain intentional
	// shell-expanded variables ($POD_NAME, $POD_NAMESPACE, $GRPC_PORT,
	// $TLS_CA_CERT_FILE);
	// both are produced by trusted internal helpers, never from user input.
	//
	// A "--" terminator ends flag parsing: every later arg is positional, which
	// is how callers pass a user-supplied value that may start with "-" (a
	// ledger name such as "-orders" or "--help"). The connection flags must
	// therefore be inserted before the terminator, not appended after it.
	head, tail := args, []string(nil)
	if i := slices.Index(args, "--"); i >= 0 {
		head, tail = args[:i], args[i:]
	}

	cmd := otelExecPrologue + fmt.Sprintf(`if [ -n "${OPERATOR_SIGNING_KEY:-}" ]; then OPERATOR_AUTH_TOKEN="$(./ledgerctl auth generate-token --signing-key "$OPERATOR_SIGNING_KEY" --key-id "$OPERATOR_SIGNING_KEY_ID" --subject ledger-operator --scopes %s --expiration 5m)"; fi; `, strings.Join(scopes, ",")) + fmt.Sprintf(`./ledgerctl %s --server "%s" %s --auth-token "${OPERATOR_AUTH_TOKEN:-}"`,
		shellQuoteJoin(head), serverAddr, ledgerctlTLSFlag(tlsMode))
	if len(tail) > 0 {
		cmd += " " + shellQuoteJoin(tail)
	}

	return []string{"/bin/sh", "-c", cmd}, nil
}

// shellQuoteJoin single-quotes each arg and joins them with spaces.
func shellQuoteJoin(args []string) string {
	quoted := make([]string, len(args))
	for i, arg := range args {
		quoted[i] = shellSingleQuote(arg)
	}

	return strings.Join(quoted, " ")
}

// otelExecPrologue bridges the pod's go-libs OTEL_* env to the names ledgerctl
// (a standard OTEL SDK consumer) actually reads, so an in-pod exec exports
// traces correctly when a collector is configured and pays no cost when one is
// not.
//
// The pod carries go-libs' OTEL_* env — OTEL_TRACES_EXPORTER=otlp plus the
// endpoint/insecure/mode under the go-libs names OTEL_TRACES_EXPORTER_OTLP_*
// — but ledgerctl reads the OTEL-SDK-standard OTEL_EXPORTER_OTLP_ENDPOINT /
// OTEL_EXPORTER_OTLP_PROTOCOL, which the pod never sets. With the exporter
// selected but no standard endpoint resolvable, ledgerctl builds an OTLP
// exporter against the SDK default localhost:4317, and its deferred span flush
// blocks for the full 5s shutdown timeout on every invocation.
//
// So, when a traces endpoint is configured:
//   - expose it under the standard name, adding the http/https scheme the SDK
//     requires (derived from the go-libs insecure flag — a bare host:port makes
//     the SDK attempt TLS against a plaintext collector and hang the same 5s);
//   - translate the go-libs OTLP mode (grpc|http) to the standard
//     OTEL_EXPORTER_OTLP_PROTOCOL, so an HTTP collector isn't hit with the
//     default gRPC exporter (which would flush-fail and hang).
//
// The SDK is disabled entirely (flush becomes a no-op) when either traces are
// turned off at the Cluster level — go-libs injects OTEL_TRACES=false, a flag
// ledgerctl does not itself honor, so a stale/configured endpoint would
// otherwise still be exported — or no endpoint is configured at all. The
// go-libs var names are the ones this same operator injects in
// appendMonitoringEnvVars, so both ends stay in sync.
//
// ledgerctl now falls back to these go-libs names itself when no standard
// endpoint is set. The prologue stays because the operator also execs into
// pods that still run an older ledgerctl during an upgrade. The standard names
// it exports take precedence in both versions, so the two never disagree.
//
// A configured-but-unreachable collector can still spend up to the 5s flush
// budget on exit; ledgerExecTimeout is sized above that so it never surfaces as
// a spurious "context deadline exceeded".
const otelExecPrologue = `if [ "${OTEL_TRACES:-}" = "false" ] || [ -z "${OTEL_TRACES_EXPORTER_OTLP_ENDPOINT:-}" ]; then ` +
	`export OTEL_SDK_DISABLED=true; else ` +
	`case "$OTEL_TRACES_EXPORTER_OTLP_ENDPOINT" in ` +
	`http://*|https://*) export OTEL_EXPORTER_OTLP_ENDPOINT="$OTEL_TRACES_EXPORTER_OTLP_ENDPOINT" ;; ` +
	`*) if [ "${OTEL_TRACES_EXPORTER_OTLP_INSECURE:-}" = "true" ]; then ` +
	`export OTEL_EXPORTER_OTLP_ENDPOINT="http://$OTEL_TRACES_EXPORTER_OTLP_ENDPOINT"; else ` +
	`export OTEL_EXPORTER_OTLP_ENDPOINT="https://$OTEL_TRACES_EXPORTER_OTLP_ENDPOINT"; fi ;; ` +
	`esac; ` +
	`if [ -n "${OTEL_TRACES_EXPORTER_OTLP_MODE:-}" ]; then ` +
	`export OTEL_EXPORTER_OTLP_PROTOCOL="$OTEL_TRACES_EXPORTER_OTLP_MODE"; fi; fi; ` //nolint:dupword // closes two nested shell `if` blocks, not a duplicated word

// shellSingleQuote returns s wrapped in single quotes safe for /bin/sh -c.
// A single quote inside the string is encoded as `'\”` (close, escaped
// literal, reopen), the canonical POSIX-safe escape.
func shellSingleQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// podSelfServerAddr is the host:port a ledger container should dial to reach
// its own gRPC listener via a name covered by the TLS cert. Using the pod's
// headless DNS (rather than 127.0.0.1) avoids SAN mismatches when TLS is on,
// because operator-issued certs typically cover the headless SANs only.
//
// The returned string contains shell variables ($POD_NAME, $POD_NAMESPACE)
// that the runtime container is expected to have via the downward API.
func podSelfServerAddr(headlessSvc string, grpcPort int32) string {
	return fmt.Sprintf("$POD_NAME.%s.$POD_NAMESPACE.svc.cluster.local:%d", headlessSvc, grpcPort)
}

// ledgerctlTLSFlag returns the TLS-related ledgerctl flag matching the gRPC
// server's TLS_MODE. A required/optional server needs a TLS client; anything
// else (disabled, unknown, bootstrap) must use --insecure to avoid sending a
// TLS ClientHello to a plaintext listener — or vice versa, hitting a TLS
// listener with HTTP/2 in clear, which surfaces as "error reading server
// preface" / "connection reset by peer".
func ledgerctlTLSFlag(tlsMode string) string {
	if tlsMode == tlsModeRequired || tlsMode == tlsModeOptional {
		return `--tls-ca-cert "$TLS_CA_CERT_FILE"`
	}

	return "--insecure"
}

// isPodCrashed returns true if the pod is permanently unreachable: not found,
// in Failed phase, or has a container in CrashLoopBackOff/Error/OOMKilled state.
// Pending and Running pods without a crash indicator are considered alive
// (they may recover).
func isPodCrashed(ctx context.Context, clientset kubernetes.Interface, namespace, podName string) bool {
	pod, err := clientset.CoreV1().Pods(namespace).Get(ctx, podName, metav1.GetOptions{})
	if err != nil {
		// Pod not found → already deleted or never scheduled.
		if kerrors.IsNotFound(err) {
			return true
		}
		// API error: treat as alive (don't force-remove on transient failure).
		return false
	}

	if pod.Status.Phase == corev1.PodFailed {
		return true
	}

	// Check container statuses for crash indicators.
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.State.Waiting != nil {
			reason := cs.State.Waiting.Reason
			if reason == "CrashLoopBackOff" || reason == "Error" || reason == "ErrImagePull" || reason == "ImagePullBackOff" {
				return true
			}
		}
		if cs.State.Terminated != nil {
			reason := cs.State.Terminated.Reason
			if reason == "OOMKilled" || reason == "Error" || cs.State.Terminated.ExitCode != 0 {
				return true
			}
		}
	}

	return false
}

// isAlreadyLeader checks whether the error output indicates the target is already
// the leader (transfer-leader is a no-op).
func isAlreadyLeader(stderr string) bool {
	lower := strings.ToLower(stderr)

	return strings.Contains(lower, "already the leader") ||
		strings.Contains(lower, "already leader")
}
