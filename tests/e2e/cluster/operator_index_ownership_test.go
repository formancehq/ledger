//go:build e2e

package cluster

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/formancehq/go-libs/v5/pkg/testing/testservice"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	cmdserver "github.com/formancehq/ledger/v3/cmd/server"
	"github.com/formancehq/ledger/v3/internal/proto/clusterpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/pkg/actions"
	"github.com/formancehq/ledger/v3/pkg/grpcprotocol"
	"github.com/formancehq/ledger/v3/pkg/testserver"
)

// TestOperatorIndexOwnership runs index ownership and mirror-promotion controller
// tests against a real Ledger node and ledgerctl executable. The subprocess
// bridges the independent Go modules without introducing a module dependency.
func TestOperatorIndexOwnership(t *testing.T) {
	t.Parallel()
	runOperatorOwnership(t, "", "^TestLedger(IndexOwnershipReal(StatusInterruption|External|Lost|Recreated|InitialBatch)|PromotionReal)")
}

func TestOperatorAuditIndexFields(t *testing.T) {
	t.Parallel()
	for _, field := range []string{"timestamp", "idempotency_key"} {
		t.Run(field, func(t *testing.T) {
			t.Parallel()
			pattern := "^TestLedgerIndexOwnershipReal(InitialBatch|StatusInterruption)$"
			if field == "idempotency_key" {
				pattern = "^TestLedgerIndexOwnershipRealUnavailableAudit$"
			}
			runOperatorOwnership(t, field, pattern)
		})
	}
}

func runOperatorOwnership(t *testing.T, disabledField, pattern string) {
	t.Helper()
	root, err := filepath.Abs("../../..")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Join(root, "build"), 0o755))
	buildDir, err := os.MkdirTemp(filepath.Join(root, "build"), "operator-index-test-")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(buildDir)) })
	cli := filepath.Join(buildDir, "ledgerctl")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	goTool, err := exec.LookPath("go")
	require.NoError(t, err)
	build := exec.CommandContext(ctx, goTool, "build", "-o", cli, "./cmd/ledgerctl")
	build.Dir = root
	output, err := build.CombinedOutput()
	require.NoError(t, err, "%s", output)

	lease := testserver.AllocateNodeLease()
	ports := lease.Ports()
	instruments := testserver.DefaultTestInstruments(testserver.TestNodeConfig{
		NodeID: 1, ClusterID: "operator-index-test", Ports: ports,
		WalDir: t.TempDir(), DataDir: t.TempDir(), Output: io.Discard,
	})
	instruments = append(instruments, testserver.WithBootstrap())
	if disabledField != "" {
		instruments = append(instruments, testservice.InstrumentationFunc(func(_ context.Context, cfg *testservice.RunConfiguration) error {
			cfg.AppendArgs("--disable-audit-index-fields", disabledField)
			return nil
		}))
	}
	server := lease.NewService(cmdserver.NewRunCommandWithBindings, testservice.WithInstruments(instruments...))
	require.NoError(t, server.Start(ctx))
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer stopCancel()
		require.NoError(t, server.Stop(stopCtx))
	})
	endpoint := fmt.Sprintf("localhost:%d", ports.GRPC())
	conn, err := grpc.NewClient(endpoint, grpcprotocol.ClientOption(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	cluster := clusterpb.NewClusterServiceClient(conn)
	require.Eventually(t, func() bool {
		state, err := cluster.GetClusterState(ctx, &clusterpb.GetClusterStateRequest{})
		return err == nil && state.GetLeader() != 0
	}, 10*time.Second, 10*time.Millisecond)

	if disabledField == "timestamp" {
		stream, err := servicepb.NewBucketServiceClient(conn).ListAuditEntries(ctx, &servicepb.ListAuditEntriesRequest{
			Options: &commonpb.ListOptions{Filter: &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Audit{Audit: &commonpb.AuditCondition{
				Field:     commonpb.AuditField_AUDIT_FIELD_TIMESTAMP,
				Condition: &commonpb.AuditCondition_UintCond{UintCond: &commonpb.UintCondition{}},
			}}}},
		})
		require.NoError(t, err)
		_, err = stream.Recv()
		require.Equal(t, codes.FailedPrecondition, status.Code(err))
		info := actions.ExtractGRPCErrorInfo(err)
		require.NotNil(t, info)
		require.Equal(t, "AUDIT_DISABLED", info.GetReason())
	}

	tests := exec.CommandContext(ctx, goTool, "test", "-race", "./internal/controller", "-run", pattern, "-count=1", "-v")
	tests.Dir = filepath.Join(root, "misc/operator")
	tests.Env = append(os.Environ(), "LEDGER_INDEX_TEST_SERVER="+endpoint, "LEDGERCTL_BINARY="+cli)
	output, err = tests.CombinedOutput()
	t.Logf("%s", output)
	require.NoError(t, err)
}
