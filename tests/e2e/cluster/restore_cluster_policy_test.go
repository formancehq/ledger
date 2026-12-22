//go:build e2e && s3

package cluster

import (
	"bytes"
	"context"
	"os"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"
	"github.com/formancehq/go-libs/v5/pkg/testing/testservice"
	cmdserver "github.com/formancehq/ledger/v3/cmd/server"
	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/clusterpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/restorepb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/pkg/actions"
	"github.com/formancehq/ledger/v3/pkg/testserver"
	"github.com/formancehq/ledger/v3/tests/e2e/testutil"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Native policy is operational state: the second checkpoint must include
// a later revision independently of the business audit chain.
var _ = Describe("Restore replicated cluster policy", Ordered, func() {
	const (
		s3Bucket        = "restore-cluster-policy"
		clusterID       = "clusterpolicy-cluster"
		seedLedger      = "policy-seed-ledger"
		deltaLedger     = "policy-delta-ledger"
		deletedKVLedger = "policy-deleted-kv-ledger"
		kvKey           = "checkpoint-value"

		// postCheckpointRevision is committed after the first backup and
		// must be copied from the second checkpoint files.
		postCheckpointRevision  = uint64(2)
		postCheckpointLimit     = uint64(5)
		postCheckpointBloomKeys = uint64(20_000)
		postCheckpointKVLimit   = 8
	)

	postCheckpointValue := []byte{0, 0xff, 1}
	putKV := func(ledger string, value []byte) *servicepb.Request {
		return &servicepb.Request{Type: &servicepb.Request_PutKv{PutKv: &servicepb.PutKVRequest{
			Ledger: ledger, Key: kvKey, Value: value,
		}}}
	}

	// One logical node returns across phases, so every phase reuses the same
	// allocated ports (see restore_metadata_type_test.go).
	lease := testserver.AllocateNodeLease()
	ports := lease.Ports()

	var (
		ctx            context.Context
		restoreWalDir  string
		restoreDataDir string
		minioEndpoint  string
		sourceWalDir   string
		sourceDataDir  string
	)

	storage := func() *commonpb.BackupStorage {
		return testutil.S3BackupStorage(&commonpb.S3StorageConfig{
			Bucket:   s3Bucket,
			Region:   restoreS3Region,
			Endpoint: minioEndpoint,
		})
	}

	waitForClusterPolicy := func(client servicepb.BucketServiceClient, revision, limit, bloomKeys uint64) {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			response, err := client.Discovery(ctx, &servicepb.DiscoveryRequest{})
			g.Expect(err).To(Succeed())
			g.Expect(response.GetClusterPolicy().GetRevision()).To(Equal(revision))
			g.Expect(response.GetClusterPolicy().GetQueryCheckpointLimit()).To(Equal(limit))
			g.Expect(response.GetClusterPolicy().GetBloomVolumes().GetExpectedKeys()).To(Equal(bloomKeys))
		}).Within(15 * time.Second).ProbeEvery(200 * time.Millisecond).Should(Succeed())
	}

	BeforeAll(func() {
		ctx = logging.TestingContext()

		container, err := testcontainers.Run(context.Background(), testutil.MinIOImage,
			testcontainers.WithEnv(map[string]string{
				"MINIO_ROOT_USER":     restoreMinioAccessKey,
				"MINIO_ROOT_PASSWORD": restoreMinioSecretKey,
			}),
			testcontainers.WithCmd("server", "/data"),
			testcontainers.WithExposedPorts("9000/tcp"),
			testcontainers.WithWaitStrategy(
				wait.ForHTTP("/minio/health/live").WithPort("9000/tcp").WithStartupTimeout(30*time.Second),
			),
		)
		Expect(err).To(Succeed())
		DeferCleanup(func() { _ = container.Terminate(context.Background()) })

		minioEndpoint, err = container.Endpoint(context.Background(), "http")
		Expect(err).To(Succeed())

		cfg, err := awsconfig.LoadDefaultConfig(context.Background(),
			awsconfig.WithRegion(restoreS3Region),
			awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(
				restoreMinioAccessKey, restoreMinioSecretKey, "",
			)),
		)
		Expect(err).To(Succeed())

		s3Client := s3.NewFromConfig(cfg, func(o *s3.Options) {
			o.BaseEndpoint = aws.String(minioEndpoint)
			o.UsePathStyle = true
		})
		_, err = s3Client.CreateBucket(context.Background(), &s3.CreateBucketInput{Bucket: aws.String(s3Bucket)})
		Expect(err).To(Succeed())

		GinkgoT().Setenv("AWS_ACCESS_KEY_ID", restoreMinioAccessKey)
		GinkgoT().Setenv("AWS_SECRET_ACCESS_KEY", restoreMinioSecretKey)

		restoreWalDir, err = os.MkdirTemp("", "clusterpolicy-restore-wal-*")
		Expect(err).To(Succeed())
		restoreDataDir, err = os.MkdirTemp("", "clusterpolicy-restore-data-*")
		Expect(err).To(Succeed())
		sourceWalDir, err = os.MkdirTemp("", "clusterpolicy-source-wal-*")
		Expect(err).To(Succeed())
		sourceDataDir, err = os.MkdirTemp("", "clusterpolicy-source-data-*")
		Expect(err).To(Succeed())
	})

	Describe("Phase 1: post-checkpoint policy revision before the later backup", Ordered, func() {
		var (
			sourceServer  *testservice.Service
			client        servicepb.BucketServiceClient
			clusterClient clusterpb.ClusterServiceClient
			grpcConn      *grpc.ClientConn
		)

		startSource := func(revision, limit, bloomKeys uint64, kvLimit int) {
			instruments := testserver.DefaultTestInstruments(testserver.TestNodeConfig{
				NodeID:    1,
				ClusterID: clusterID,
				Ports:     ports,
				WalDir:    sourceWalDir,
				DataDir:   sourceDataDir,
				Debug:     testutil.Debug,
				Output:    GinkgoWriter,
			})
			instruments = append(instruments,
				testserver.WithBootstrap(),
				testserver.WithClusterPolicyRevision(revision),
				testserver.WithQueryCheckpointLimit(limit),
				withBloomVolumesExpectedKeys(bloomKeys),
				testservice.InstrumentationFunc(func(_ context.Context, cfg *testservice.RunConfiguration) error {
					cfg.AppendArgs("--kv-max-value-bytes", strconv.Itoa(kvLimit))
					return nil
				}),
			)

			sourceServer = lease.NewService(cmdserver.NewRunCommandWithBindings, testservice.WithInstruments(instruments...))
			Expect(sourceServer.Start(ctx)).To(Succeed())
		}

		BeforeAll(func() {
			startSource(1, 10, 0, domain.DefaultKVValueBytes)

			var err error
			client, clusterClient, grpcConn, err = testutil.NewGRPCClient(ports.GRPC())
			Expect(err).To(Succeed())

			Eventually(func(g Gomega) bool {
				state, err := clusterClient.GetClusterState(ctx, &clusterpb.GetClusterStateRequest{})
				g.Expect(err).To(Succeed())
				return state.Leader != 0
			}).Within(10 * time.Second).ProbeEvery(100 * time.Millisecond).Should(BeTrue())

			waitForClusterPolicy(client, 1, 10, 0)

			_, err = client.Apply(ctx, servicepb.UnsignedApplyRequest("",
				actions.CreateLedgerAction(deletedKVLedger, nil),
				putKV(deletedKVLedger, []byte("first checkpoint")),
			))
			Expect(err).To(Succeed())

			// Take the first checkpoint before the later policy revision exists.
			var backupResp *clusterpb.BackupResponse
			Eventually(func() error {
				var err error
				backupResp, err = clusterClient.Backup(ctx, &clusterpb.BackupRequest{Storage: storage()})
				return err
			}).Within(10 * time.Second).ProbeEvery(100 * time.Millisecond).Should(Succeed())
			Expect(backupResp.GetTotalFiles()).To(BeNumerically(">", 0))
		})

		AfterAll(func() {
			_ = grpcConn.Close()
			stopCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			Expect(sourceServer.Stop(stopCtx)).To(Succeed())
			_ = os.RemoveAll(sourceWalDir)
			_ = os.RemoveAll(sourceDataDir)
		})

		It("bumps the policy and writes business data after the checkpoint", func() {
			// Restart with a higher desired revision. The leader-side reconciler
			// submits the internal policy command, keeping it out of Apply while
			// still producing a policy change for the later checkpoint.
			stopCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			Expect(sourceServer.Stop(stopCtx)).To(Succeed())
			cancel()
			startSource(postCheckpointRevision, postCheckpointLimit, postCheckpointBloomKeys, postCheckpointKVLimit)
			Eventually(func(g Gomega) bool {
				state, err := clusterClient.GetClusterState(ctx, &clusterpb.GetClusterStateRequest{})
				g.Expect(err).To(Succeed())
				return state.Leader != 0
			}).Within(10 * time.Second).ProbeEvery(100 * time.Millisecond).Should(BeTrue())

			waitForClusterPolicy(client, postCheckpointRevision, postCheckpointLimit, postCheckpointBloomKeys)

			// A business write proves the gate is open (policy committed) and puts
			// a post-checkpoint ledger in the later backup, so a missing checkpoint
			// update surfaces as a missing ledger rather than passing silently.
			_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("",
				actions.CreateLedgerAction(deltaLedger, nil),
				putKV(deltaLedger, postCheckpointValue),
				actions.DeleteLedgerAction(deletedKVLedger),
			))
			Expect(err).To(Succeed())
		})

		It("publishes the later checkpoint", func() {
			incResp, err := clusterClient.Backup(ctx, &clusterpb.BackupRequest{Storage: storage()})
			Expect(err).To(Succeed())
			Expect(incResp.GetTotalFiles()).To(BeNumerically(">", 0))
		})
	})

	Describe("Phase 2: restore", Ordered, func() {
		var (
			restoreClient restorepb.RestoreServiceClient
			grpcConn      *grpc.ClientConn
			server        *testservice.Service
		)

		BeforeAll(func() {
			server = lease.NewService(cmdserver.NewRunCommandWithBindings,
				testservice.WithInstruments(
					testservice.DebugInstrumentation(testutil.Debug),
					testservice.OutputInstrumentation(GinkgoWriter),
					testserver.WithNodeID(1),
					testserver.WithClusterID(clusterID),
					testserver.WithHTTPPort(ports.HTTP()),
					testserver.WithWalDir(restoreWalDir),
					testserver.WithDataDir(restoreDataDir),
					testserver.WithRaftPort(ports.Raft()),
					testserver.WithGRPCPort(ports.GRPC()),
					testserver.WithRestore(),
				),
			)
			Expect(server.Start(ctx)).To(Succeed())

			var err error
			restoreClient, grpcConn, err = newRestoreGRPCClient(ports.GRPC())
			Expect(err).To(Succeed())
		})

		AfterAll(func() {
			_ = grpcConn.Close()
			stopCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			Expect(server.Stop(stopCtx)).To(Succeed())
		})

		It("downloads and finalizes the backup", func() {
			startResp, err := restoreClient.StartDownloadBackup(ctx, &restorepb.StartDownloadBackupRequest{Storage: storage()})
			Expect(err).To(Succeed())

			Eventually(func() restorepb.DownloadState {
				resp, statusErr := restoreClient.GetDownloadStatus(ctx, &restorepb.GetDownloadStatusRequest{JobId: startResp.GetJobId()})
				Expect(statusErr).To(Succeed())
				return resp.GetState()
			}, 2*time.Minute, 500*time.Millisecond).Should(Equal(restorepb.DownloadState_DOWNLOAD_STATE_SUCCEEDED))

			_, err = restoreClient.FinalizeRestore(ctx, &restorepb.FinalizeRestoreRequest{})
			Expect(err).To(Succeed())
		})
	})

	Describe("Phase 3: verify the restored policy", Ordered, func() {
		var (
			client        servicepb.BucketServiceClient
			clusterClient clusterpb.ClusterServiceClient
			grpcConn      *grpc.ClientConn
			server        *testservice.Service
		)

		BeforeAll(func() {
			instruments := testserver.DefaultTestInstruments(testserver.TestNodeConfig{
				NodeID:    1,
				ClusterID: clusterID,
				Ports:     ports,
				WalDir:    restoreWalDir,
				DataDir:   restoreDataDir,
				Debug:     testutil.Debug,
				Output:    GinkgoWriter,
			})
			instruments = append(instruments,
				testserver.WithBootstrap(),
				testserver.WithExperimentalStoreCheck(),
				withBloomVolumesExpectedKeys(0),
			)

			server = lease.NewService(cmdserver.NewRunCommandWithBindings, testservice.WithInstruments(instruments...))
			Expect(server.Start(ctx)).To(Succeed())

			var err error
			client, clusterClient, grpcConn, err = testutil.NewGRPCClient(ports.GRPC())
			Expect(err).To(Succeed())

			Eventually(func(g Gomega) bool {
				state, err := clusterClient.GetClusterState(ctx, &clusterpb.GetClusterStateRequest{})
				g.Expect(err).To(Succeed())
				return state.Leader != 0
			}).Within(10 * time.Second).ProbeEvery(100 * time.Millisecond).Should(BeTrue())
		})

		AfterAll(func() {
			_ = grpcConn.Close()
			stopCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			Expect(server.Stop(stopCtx)).To(Succeed())
			_ = os.RemoveAll(restoreWalDir)
			_ = os.RemoveAll(restoreDataDir)
		})

		It("restored the post-checkpoint ledger", func() {
			_, err := client.GetLedger(ctx, &servicepb.GetLedgerRequest{Ledger: deltaLedger})
			Expect(err).To(Succeed(), "the post-checkpoint ledger must be restored from the later checkpoint")
		})

		It("restored the post-checkpoint operational policy", func() {
			waitForClusterPolicy(client, postCheckpointRevision, postCheckpointLimit, postCheckpointBloomKeys)
		})

		It("restores KV and enforces the post-checkpoint value limit", func() {
			got, err := client.GetKV(ctx, &servicepb.GetKVRequest{Ledger: deltaLedger, Key: kvKey})
			Expect(err).To(Succeed())
			Expect(got.GetValue()).To(Equal(postCheckpointValue))
			_, err = client.GetKV(ctx, &servicepb.GetKVRequest{Ledger: deletedKVLedger, Key: kvKey})
			Expect(status.Code(err)).To(Equal(codes.NotFound))

			discovery, err := client.Discovery(ctx, &servicepb.DiscoveryRequest{})
			Expect(err).To(Succeed())
			Expect(discovery.GetClusterPolicy().GetKvMaxValueBytes()).To(Equal(uint64(postCheckpointKVLimit)))

			_, err = client.Apply(ctx, servicepb.UnsignedApplyRequest("",
				putKV(deltaLedger, bytes.Repeat([]byte{1}, postCheckpointKVLimit+1)),
			))
			Expect(status.Code(err)).To(Equal(codes.InvalidArgument))
			info := actions.ExtractGRPCErrorInfo(err)
			Expect(info).NotTo(BeNil())
			Expect(info.GetReason()).To(Equal(domain.ErrReasonValidation))
			Expect(status.Convert(err).Message()).To(Equal("kv limit exceeded"))

			got, err = client.GetKV(ctx, &servicepb.GetKVRequest{Ledger: deltaLedger, Key: kvKey})
			Expect(err).To(Succeed())
			Expect(got.GetValue()).To(Equal(postCheckpointValue))
		})

		It("preserves business integrity independently of policy", func() {
			result, err := actions.CollectCheckStoreEvents(ctx, client)
			Expect(err).To(Succeed())
			Expect(result.Errors).To(BeEmpty())
		})

		It("opens the write gate — the restored policy reconciled", func() {
			// The admission gate only lets business writes through once a policy
			// is committed; a succeeding write is direct evidence the restored
			// node carries the reconstructed policy.
			Eventually(func(g Gomega) {
				_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("", actions.CreateLedgerAction(seedLedger, nil)))
				g.Expect(err).To(Succeed())
			}).Within(15 * time.Second).ProbeEvery(200 * time.Millisecond).Should(Succeed())
		})
	})
})
