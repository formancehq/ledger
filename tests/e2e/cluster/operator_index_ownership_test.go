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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/formancehq/go-libs/v5/pkg/testing/testservice"

	cmdserver "github.com/formancehq/ledger/v3/cmd/server"
	"github.com/formancehq/ledger/v3/internal/domain/indexes"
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
	instruments = append(instruments, testserver.WithBootstrap(), testserver.WithExperimentalStoreCheck())
	server := lease.NewService(cmdserver.NewRunCommandWithBindings, testservice.WithInstruments(instruments...))
	require.NoError(t, server.Start(ctx))
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer stopCancel()
		require.NoError(t, server.Stop(stopCtx))
	})
	endpoint := fmt.Sprintf("localhost:%d", ports.GRPC())
	source := newMockV2Server()
	t.Cleanup(source.Close)
	source.addLog(newV2TransactionLogWithMetadata(1, 0, "world", "alice", "100", "USD", nil))
	conn, err := grpc.NewClient(endpoint, grpcprotocol.ClientOption(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	cluster := clusterpb.NewClusterServiceClient(conn)
	require.Eventually(t, func() bool {
		state, err := cluster.GetClusterState(ctx, &clusterpb.GetClusterStateRequest{})
		return err == nil && state.GetLeader() != 0
	}, 10*time.Second, 10*time.Millisecond)

	// Audit filters are optional and independent of operator ownership.
	bucket := servicepb.NewBucketServiceClient(conn)
	stream, err := bucket.ListIndexes(ctx, &servicepb.ListIndexesRequest{Scope: servicepb.ListIndexesRequest_SCOPE_BUCKET})
	require.NoError(t, err)
	_, err = stream.Recv()
	require.ErrorIs(t, err, io.EOF, "a fresh bucket has no audit index registrations")

	filter := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Audit{Audit: &commonpb.AuditCondition{
		Field:     commonpb.AuditField_AUDIT_FIELD_IDEMPOTENCY_KEY,
		Condition: &commonpb.AuditCondition_StringPrefix{StringPrefix: "bucket-index-e2e"},
	}}}
	request := &servicepb.ListAuditEntriesRequest{Options: &commonpb.ListOptions{Filter: filter}}
	audit, err := bucket.ListAuditEntries(ctx, request)
	require.NoError(t, err)
	_, err = audit.Recv()
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.Equal(t, "INDEX_NOT_FOUND", actions.ExtractGRPCErrorInfo(err).GetReason())

	// Prove operator recovery while the bucket has no audit secondary indexes.
	tests := exec.CommandContext(ctx, goTool, "test", "-race", "./internal/controller", "-run", "^TestLedger(IndexOwnershipReal|PromotionReal)", "-count=1", "-v")
	tests.Dir = filepath.Join(root, "misc/operator")
	tests.Env = append(os.Environ(), "LEDGER_INDEX_TEST_SERVER="+endpoint, "LEDGERCTL_BINARY="+cli, "LEDGER_PROMOTION_TEST_SOURCE="+source.URL())
	output, err = tests.CombinedOutput()
	t.Logf("%s", output)
	require.NoError(t, err)

	create := exec.CommandContext(ctx, cli, "indexes", "create", "--type", "audit:idempotency_key", "--idempotency-key", "bucket-index-e2e", "--server", endpoint, "--insecure")
	output, err = create.CombinedOutput()
	require.NoError(t, err, "%s", output)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		entry, err := bucket.GetIndexEntryStatus(ctx, &servicepb.GetIndexEntryStatusRequest{
			Id: indexes.AuditID(commonpb.AuditField_AUDIT_FIELD_IDEMPOTENCY_KEY),
		})
		if !assert.NoError(c, err) {
			return
		}
		status := entry.GetAuditStatus()
		assert.Equal(c, entry.GetIndex().GetCreatedAt().GetData(), status.GetCreatedAt().GetData())
		assert.NotZero(c, status.GetAppliedIndex())
	}, 10*time.Second, 20*time.Millisecond)
	audit, err = bucket.ListAuditEntries(ctx, request)
	require.NoError(t, err)
	entry, err := audit.Recv()
	require.NoError(t, err)
	require.Equal(t, "bucket-index-e2e", entry.GetIdempotency().GetKey())

	drop := exec.CommandContext(ctx, cli, "indexes", "drop", "--type", "audit:idempotency_key", "--server", endpoint, "--insecure")
	output, err = drop.CombinedOutput()
	require.NoError(t, err, "%s", output)
	audit, err = bucket.ListAuditEntries(ctx, request)
	require.NoError(t, err)
	_, err = audit.Recv()
	require.Equal(t, "INDEX_NOT_FOUND", actions.ExtractGRPCErrorInfo(err).GetReason())
	primary, err := bucket.GetAuditEntry(ctx, &servicepb.GetAuditEntryRequest{Sequence: entry.GetSequence()})
	require.NoError(t, err)
	require.Equal(t, "bucket-index-e2e", primary.GetIdempotency().GetKey())
	check, err := actions.CollectCheckStoreEvents(ctx, bucket)
	require.NoError(t, err)
	require.Empty(t, check.Errors)
}
