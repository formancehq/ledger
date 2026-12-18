//go:build e2e && s3

package cluster

import (
	"context"
	"math/big"
	"os"
	"path/filepath"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"
	"github.com/formancehq/go-libs/v5/pkg/testing/testservice"
	cmdserver "github.com/formancehq/ledger/v3/cmd/server"
	"github.com/formancehq/ledger/v3/internal/proto/clusterpb"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/restorepb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/internal/query"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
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
	"google.golang.org/protobuf/proto"
)

// This suite pins the dropped-index loss the model test surfaced
// (singleton_driver_model: remove-field-type dropped-index mismatch): after a
// backup/restore cycle, a removeFieldType on an indexed field reports nothing
// dropped even though the CreateIndex committed before the backup. The live
// FSM persists index registry rows in the main store. The second checkpoint
// must capture CreateIndex, DropIndex, the removal cascade, and retype version
// bumps in those rows.
//
// Per the checkpoint-restore contract, the registry lifecycle spans the
// checkpoint boundary: rows seeded BEFORE the first checkpoint are then
// retyped and cascade-deleted before the later checkpoint, while another row
// is created between checkpoints. The restored store must
// hold the complete logical rows the source held — verified field by field
// and by a clean CheckStore pass.
var _ = Describe("Restore index registry", Ordered, func() {
	const (
		ledgerName  = "idxreg-ledger"
		emptyLedger = "idxreg-empty-ledger"
		s3Bucket    = "restore-index-registry"
		clusterID   = "idxreg-cluster"

		// retypedKey's index is seeded before the first checkpoint and then
		// version-bumped; removedKey's index is later cascade-deleted;
		// deltaKey's index only exists in the later checkpoint.
		retypedKey = "k0"
		removedKey = "k1"
		deltaKey   = "k2"

		// historyKey is populated before the first checkpoint and indexed later,
		// so its index must take the NON_EMPTY backfill path. emptyKey
		// is indexed while emptyLedger still has only CONTROL logs, so it must
		// take the EMPTY fast path and then receive later writes live.
		historyKey         = "history"
		emptyKey           = "live"
		ownedCheckpointKey = "owned-before"
		ownedDeltaKey      = "owned-after"
		creationPrefix     = "ledger-operator/index/restore-cr/"
		purgedAddress      = "purge:account"
		bulkLedger         = "restore-audit-bulk"
		bulkKey            = "restore-audit-bulk"
	)

	// One logical node stops and returns across the three phases, so every
	// phase reuses the same allocated ports (cf. restore_metadata_type_test).
	lease := testserver.AllocateNodeLease()
	ports := lease.Ports()

	var (
		ctx            context.Context
		restoreWalDir  string
		restoreDataDir string
		minioEndpoint  string

		// sourceRows carries the source node's complete registry rows (keyed
		// by metadata field key) from Phase 1 into the Phase 3 comparison.
		sourceRows        map[string]*commonpb.Index
		sourceVersions    map[string]uint32
		sourceBulkLogs    []*commonpb.Log
		bulkAuditSequence uint64
	)

	metaIndexID := func(key string) *commonpb.IndexID {
		return &commonpb.IndexID{
			Kind: &commonpb.IndexID_Metadata{
				Metadata: &commonpb.MetadataIndexID{
					Target: commonpb.TargetType_TARGET_TYPE_ACCOUNT,
					Key:    key,
				},
			},
		}
	}

	// registryRow returns the (ACCOUNT, key) metadata index row from the
	// ledger's registry, or nil when absent.
	registryRow := func(client servicepb.BucketServiceClient, ledger, key string) *commonpb.Index {
		st, err := client.GetIndexStatus(ctx, &servicepb.GetIndexStatusRequest{Ledger: ledger})
		Expect(err).To(Succeed(), "GetIndexStatus")

		for _, e := range st.GetIndexes() {
			meta := e.GetIndex().GetId().GetMetadata()
			if e.GetLedger() == ledger && meta.GetTarget() == commonpb.TargetType_TARGET_TYPE_ACCOUNT && meta.GetKey() == key {
				return e.GetIndex()
			}
		}

		return nil
	}

	createAttributed := func(client servicepb.BucketServiceClient, key string) {
		_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("",
			actions.SetMetadataFieldTypeAction(ledgerName, commonpb.TargetType_TARGET_TYPE_ACCOUNT, key, commonpb.MetadataType_METADATA_TYPE_STRING)))
		Expect(err).To(Succeed())
		// Store the owner in the registry and its audited creation.
		create := actions.CreateAccountMetadataIndexAction(ledgerName, key)
		create.GetCreateIndex().ControllerId = "restore-cr"
		_, err = client.Apply(ctx, servicepb.UnsignedApplyRequest(creationPrefix+key,
			create))
		Expect(err).To(Succeed())
	}

	storage := func() *commonpb.BackupStorage {
		return testutil.S3BackupStorage(&commonpb.S3StorageConfig{
			Bucket:   s3Bucket,
			Region:   restoreS3Region,
			Endpoint: minioEndpoint,
		})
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

		restoreWalDir, err = os.MkdirTemp("", "idxreg-restore-wal-*")
		Expect(err).To(Succeed())
		restoreDataDir, err = os.MkdirTemp("", "idxreg-restore-data-*")
		Expect(err).To(Succeed())
	})

	Describe("Phase 1: registry lifecycle across the checkpoint boundary", Ordered, func() {
		var (
			sourceServer  *testservice.Service
			client        servicepb.BucketServiceClient
			clusterClient clusterpb.ClusterServiceClient
			grpcConn      *grpc.ClientConn
		)

		BeforeAll(func() {
			instruments := testserver.DefaultTestInstruments(testserver.TestNodeConfig{
				NodeID:    1,
				ClusterID: clusterID,
				Ports:     ports,
				WalDir:    GinkgoT().TempDir(),
				DataDir:   GinkgoT().TempDir(),
				Debug:     testutil.Debug,
				Output:    GinkgoWriter,
			})
			instruments = append(instruments, testserver.WithBootstrap(), testserver.WithExperimentalStoreCheck())

			sourceServer = lease.NewService(cmdserver.NewRunCommandWithBindings, testservice.WithInstruments(instruments...))
			Expect(sourceServer.Start(ctx)).To(Succeed())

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
			Expect(sourceServer.Stop(stopCtx)).To(Succeed())
		})

		It("seeds registry rows and checkpoints them", func() {
			_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("",
				actions.CreateLedgerAction(ledgerName, nil),
				actions.CreateLedgerAction(emptyLedger, nil),
				actions.SetMetadataFieldTypeAction(ledgerName, commonpb.TargetType_TARGET_TYPE_ACCOUNT, retypedKey, commonpb.MetadataType_METADATA_TYPE_INT64),
				actions.SetMetadataFieldTypeAction(ledgerName, commonpb.TargetType_TARGET_TYPE_ACCOUNT, removedKey, commonpb.MetadataType_METADATA_TYPE_INT64),
				actions.SetMetadataFieldTypeAction(ledgerName, commonpb.TargetType_TARGET_TYPE_ACCOUNT, historyKey, commonpb.MetadataType_METADATA_TYPE_STRING),
				actions.SetMetadataFieldTypeAction(emptyLedger, commonpb.TargetType_TARGET_TYPE_ACCOUNT, emptyKey, commonpb.MetadataType_METADATA_TYPE_STRING),
				actions.SaveAccountMetadataAction(ledgerName, "historical", map[string]string{historyKey: "before-checkpoint"}),
				&servicepb.Request{
					Type: &servicepb.Request_CreateIndex{
						CreateIndex: &servicepb.CreateIndexRequest{Ledger: ledgerName, Id: metaIndexID(retypedKey)},
					},
				},
				&servicepb.Request{
					Type: &servicepb.Request_CreateIndex{
						CreateIndex: &servicepb.CreateIndexRequest{Ledger: ledgerName, Id: metaIndexID(removedKey)},
					},
				},
			))
			Expect(err).To(Succeed())

			createAttributed(client, ownedCheckpointKey)
			_, err = client.Apply(ctx, servicepb.UnsignedApplyRequest("",
				actions.CreateAccountAssetIndexAction(ledgerName),
				actions.CreateTransactionAction(ledgerName, []*commonpb.Posting{
					actions.NewPosting("world", purgedAddress, big.NewInt(100), "USD"),
				}, nil, nil),
				actions.CreateTransactionAction(ledgerName, []*commonpb.Posting{
					actions.NewPosting(purgedAddress, "world", big.NewInt(100), "USD"),
				}, nil, nil),
				actions.SaveAccountMetadataAction(ledgerName, purgedAddress, map[string]string{historyKey: "purge-me"}),
			))
			Expect(err).To(Succeed())
			account, err := actions.GetAccount(ctx, client, ledgerName, purgedAddress)
			Expect(err).To(Succeed())
			Expect(account.GetMetadata()[historyKey].GetStringValue()).To(Equal("purge-me"))
			Expect(account.FindVolume("USD", "").GetInput().DecimalString()).To(Equal("100"))
			Expect(account.FindVolume("USD", "").GetBalance().DecimalString()).To(Equal("0"))

			// The full checkpoint carries both rows; everything after this
			// backup reaches the restored store through the later checkpoint.
			backupResp, err := clusterClient.Backup(ctx, &clusterpb.BackupRequest{Storage: storage()})
			Expect(err).To(Succeed())
			Expect(backupResp.GetTotalFiles()).To(BeNumerically(">", 0))
		})

		It("mutates the registry before the later checkpoint", func() {
			_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("",
				actions.CreateAuditIndexAction(commonpb.AuditField_AUDIT_FIELD_IDEMPOTENCY_KEY),
				actions.CreateAuditIndexAction(commonpb.AuditField_AUDIT_FIELD_OUTCOME)))
			Expect(err).To(Succeed())
			createAttributed(client, ownedDeltaKey)
			// Retype: the later checkpoint must include a version bump on the row.
			_, err = client.Apply(ctx, servicepb.UnsignedApplyRequest("",
				actions.SetMetadataFieldTypeAction(ledgerName, commonpb.TargetType_TARGET_TYPE_ACCOUNT, retypedKey, commonpb.MetadataType_METADATA_TYPE_UINT64),
			))
			Expect(err).To(Succeed())

			// Delta-created row.
			_, err = client.Apply(ctx, servicepb.UnsignedApplyRequest("",
				actions.SetMetadataFieldTypeAction(ledgerName, commonpb.TargetType_TARGET_TYPE_ACCOUNT, deltaKey, commonpb.MetadataType_METADATA_TYPE_INT64),
				&servicepb.Request{
					Type: &servicepb.Request_CreateIndex{
						CreateIndex: &servicepb.CreateIndexRequest{Ledger: ledgerName, Id: metaIndexID(deltaKey)},
					},
				},
			))
			Expect(err).To(Succeed())

			// Registering a type leaves existing accounts untouched. A later
			// metadata-only CONTROL log purges the zero-balance account whose
			// prior metadata write will be replayed by the history backfill.
			_, err = client.Apply(ctx, servicepb.UnsignedApplyRequest("",
				actions.AddEphemeralAccountTypeAction(ledgerName, "purge", "purge:{id}")))
			Expect(err).To(Succeed())
			account, err := actions.GetAccount(ctx, client, ledgerName, purgedAddress)
			Expect(err).To(Succeed())
			Expect(account.GetMetadata()[historyKey].GetStringValue()).To(Equal("purge-me"))
			_, err = client.Apply(ctx, servicepb.UnsignedApplyRequest("",
				actions.SaveAccountMetadataAction(ledgerName, purgedAddress, map[string]string{historyKey: "purge-me"})))
			Expect(err).To(Succeed())
			_, err = actions.GetAccount(ctx, client, ledgerName, purgedAddress)
			Expect(status.Code(err)).To(Equal(codes.NotFound))

			// Both indexes are created after the first checkpoint. ledgerName already
			// contains the pre-checkpoint metadata write, so historyKey must
			// backfill it. emptyLedger has no HISTORY log yet, so emptyKey becomes
			// live without a backfill and must index the following write normally.
			_, err = client.Apply(ctx, servicepb.UnsignedApplyRequest("",
				actions.CreateAccountMetadataIndexAction(ledgerName, historyKey),
				actions.CreateAccountMetadataIndexAction(emptyLedger, emptyKey),
			))
			Expect(err).To(Succeed())
			Expect(actions.WaitForMetadataIndexReady(ctx, client, ledgerName, commonpb.TargetType_TARGET_TYPE_ACCOUNT, historyKey)).To(Succeed())
			Expect(actions.WaitForMetadataIndexReady(ctx, client, emptyLedger, commonpb.TargetType_TARGET_TYPE_ACCOUNT, emptyKey)).To(Succeed())

			_, err = client.Apply(ctx, servicepb.UnsignedApplyRequest("",
				actions.SaveAccountMetadataAction(emptyLedger, "first-live", map[string]string{emptyKey: "after-index"}),
			))
			Expect(err).To(Succeed())

			// Cascade-delete a checkpoint row; the live side must report the
			// drop (the model finding's premise).
			resp, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("",
				actions.RemoveMetadataFieldTypeAction(ledgerName, commonpb.TargetType_TARGET_TYPE_ACCOUNT, removedKey),
			))
			Expect(err).To(Succeed())

			var removed *commonpb.RemovedMetadataFieldTypeLog
			for _, lg := range resp.GetLogs() {
				if rm := lg.GetPayload().GetApply().GetLog().GetData().GetRemovedMetadataFieldType(); rm != nil {
					removed = rm
				}
			}
			Expect(removed).ToNot(BeNil())
			Expect(removed.GetDroppedIndex()).ToNot(BeNil(), "live premise: the removal must drop the checkpoint-seeded index")
		})

		It("audits rejected duplicate creations before the later checkpoint without resetting registry rows", func() {
			for _, key := range []string{retypedKey, deltaKey} {
				before := registryRow(client, ledgerName, key)
				Expect(before).NotTo(BeNil())
				_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("idxreg-duplicate-"+key,
					actions.CreateAccountMetadataIndexAction(ledgerName, key)))
				Expect(status.Code(err)).To(Equal(codes.AlreadyExists))
				Expect(actions.ExtractGRPCErrorInfo(err)).NotTo(BeNil())
				Expect(actions.ExtractGRPCErrorInfo(err).Reason).To(Equal("INDEX_ALREADY_EXISTS"))
				Expect(proto.Equal(registryRow(client, ledgerName, key), before)).To(BeTrue())
			}
			result, err := actions.CollectCheckStoreEvents(ctx, client)
			Expect(err).To(Succeed())
			Expect(result.Errors).To(BeEmpty())
		})

		It("commits a multi-log proposal with a transient volume before the later checkpoint", func() {
			_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("", actions.CreateLedgerAction(bulkLedger, nil)))
			Expect(err).To(Succeed())
			_, err = client.Apply(ctx, servicepb.UnsignedApplyRequest("",
				actions.AddAccountTypeWithPersistenceAction(bulkLedger, "clearing", "clearing:{id}", commonpb.AccountTypePersistence_ACCOUNT_TYPE_TRANSIENT),
				actions.AddAccountTypeWithPersistenceAction(bulkLedger, "wallet", "wallet:{id}", commonpb.AccountTypePersistence_ACCOUNT_TYPE_NORMAL),
			))
			Expect(err).To(Succeed())

			response, err := client.Apply(ctx, servicepb.UnsignedApplyRequest(bulkKey,
				actions.CreateTransactionAction(bulkLedger, []*commonpb.Posting{
					actions.NewPosting("world", "clearing:1", big.NewInt(15), "USD"),
				}, nil, nil),
				actions.CreateTransactionAction(bulkLedger, []*commonpb.Posting{
					actions.NewPosting("clearing:1", "wallet:1", big.NewInt(15), "USD"),
				}, nil, nil),
			))
			Expect(err).To(Succeed())
			Expect(response.GetLogs()).To(HaveLen(2))
			for _, log := range response.GetLogs() {
				stored, err := actions.GetLog(ctx, client, log.GetSequence())
				Expect(err).To(Succeed())
				Expect(stored.GetPayload().GetApply().GetLog().GetDate().GetData()).To(BeNumerically(">", 0))
				sourceBulkLogs = append(sourceBulkLogs, stored)
			}
			entries, err := actions.ListAuditEntries(ctx, client, false)
			Expect(err).To(Succeed())
			for _, entry := range entries {
				if entry.GetIdempotency().GetKey() == bulkKey {
					bulkAuditSequence = entry.GetSequence()
					Expect(entry.GetSuccess().GetMinLogSequence()).To(Equal(sourceBulkLogs[0].GetSequence()))
					Expect(entry.GetSuccess().GetMaxLogSequence()).To(Equal(sourceBulkLogs[1].GetSequence()))
				}
			}
			Expect(bulkAuditSequence).To(BeNumerically(">", 0))
		})

		It("publishes the later checkpoint and captures the source registry", func() {
			incResp, err := clusterClient.Backup(ctx, &clusterpb.BackupRequest{Storage: storage()})
			Expect(err).To(Succeed())
			Expect(incResp.GetTotalFiles()).To(BeNumerically(">", 0))
			Expect(incResp.GetTotalFiles()).To(BeNumerically(">", 0), "later checkpoint must include the failed duplicate creations")

			sourceRows = map[string]*commonpb.Index{
				retypedKey:         registryRow(client, ledgerName, retypedKey),
				removedKey:         registryRow(client, ledgerName, removedKey),
				deltaKey:           registryRow(client, ledgerName, deltaKey),
				ownedCheckpointKey: registryRow(client, ledgerName, ownedCheckpointKey),
				ownedDeltaKey:      registryRow(client, ledgerName, ownedDeltaKey),
			}
			historyVersion, err := actions.MetadataIndexCurrentVersion(ctx, client, ledgerName, commonpb.TargetType_TARGET_TYPE_ACCOUNT, historyKey)
			Expect(err).To(Succeed())
			emptyVersion, err := actions.MetadataIndexCurrentVersion(ctx, client, emptyLedger, commonpb.TargetType_TARGET_TYPE_ACCOUNT, emptyKey)
			Expect(err).To(Succeed())
			sourceVersions = map[string]uint32{
				historyKey: historyVersion,
				emptyKey:   emptyVersion,
			}

			// Source premises: the comparison below is only meaningful if the
			// live node holds the expected end state.
			Expect(sourceRows[retypedKey]).ToNot(BeNil())
			Expect(sourceRows[retypedKey].GetForwardEncodingVersion()).To(Equal(uint32(2)), "the retype must have bumped the checkpoint row")
			Expect(sourceRows[removedKey]).To(BeNil(), "the cascade must have deleted the checkpoint row")
			Expect(sourceRows[deltaKey]).ToNot(BeNil())
			Expect(sourceRows[deltaKey].GetForwardEncodingVersion()).To(Equal(uint32(1)))
			Expect(sourceRows[ownedCheckpointKey].GetControllerId()).To(Equal("restore-cr"))
			Expect(sourceRows[ownedDeltaKey].GetControllerId()).To(Equal("restore-cr"))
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

		It("preserves each log and the transient effects in the restored second checkpoint", func() {
			checkpoint, err := dal.OpenReadOnly(filepath.Join(restoreDataDir, "checkpoints", "0"), logging.Testing())
			Expect(err).To(Succeed())
			DeferCleanup(checkpoint.Close)
			handle, err := checkpoint.NewReadHandle()
			Expect(err).To(Succeed())
			DeferCleanup(handle.Close)

			record, err := query.ReadAuditRecord(ctx, handle, bulkAuditSequence)
			Expect(err).To(Succeed())
			volumes := record.GetEffects().GetTransientVolumes()
			Expect(volumes).To(HaveLen(1))
			Expect(volumes[bulkLedger].GetVolumes()).To(HaveLen(1))
			volume := volumes[bulkLedger].GetVolumes()[0]
			Expect(volume.GetAccount()).To(Equal("clearing:1"))
			Expect(volume.GetAsset()).To(Equal("USD"))

			reader := query.NewAuditLogReader(handle)
			DeferCleanup(reader.Close)
			logs, err := reader.Read(ctx, record)
			Expect(err).To(Succeed(), "the restored logs and transient effects must match the audit digest")
			Expect(logs).To(HaveLen(len(sourceBulkLogs)))
			for i, log := range logs {
				Expect(proto.Equal(log, sourceBulkLogs[i])).To(BeTrue(), "restored log %d differs from its source value", log.GetSequence())
			}
		})
	})

	Describe("Phase 3: verify the restored registry", Ordered, func() {
		var (
			client   servicepb.BucketServiceClient
			grpcConn *grpc.ClientConn
			server   *testservice.Service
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
			instruments = append(instruments, testserver.WithBootstrap(), testserver.WithExperimentalStoreCheck())

			server = lease.NewService(cmdserver.NewRunCommandWithBindings, testservice.WithInstruments(instruments...))
			Expect(server.Start(ctx)).To(Succeed())

			var clusterClient clusterpb.ClusterServiceClient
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

		It("restores the complete registry rows", func() {
			// expectSameRow compares the full logical row, not just presence:
			// identity, scope, forward-encoding version, build status and
			// creation date must all survive the later checkpoint.
			expectSameRow := func(key string) {
				source := sourceRows[key]
				restored := registryRow(client, ledgerName, key)
				Expect(restored).ToNot(BeNil(), "row for %q missing after restore", key)
				Expect(restored.GetId().GetMetadata().GetKey()).To(Equal(source.GetId().GetMetadata().GetKey()))
				Expect(restored.GetId().GetMetadata().GetTarget()).To(Equal(source.GetId().GetMetadata().GetTarget()))
				Expect(restored.GetLedger()).To(Equal(source.GetLedger()), "%q: ledger", key)
				Expect(restored.GetForwardEncodingVersion()).To(Equal(source.GetForwardEncodingVersion()), "%q: forward_encoding_version", key)
				Expect(restored.GetCreatedAt().GetData()).To(Equal(source.GetCreatedAt().GetData()), "%q: created_at", key)
				Expect(restored.GetControllerId()).To(Equal(source.GetControllerId()), "%q: controller_id", key)
			}

			expectSameRow(retypedKey)
			expectSameRow(deltaKey)
			expectSameRow(ownedCheckpointKey)
			expectSameRow(ownedDeltaKey)

			Expect(registryRow(client, ledgerName, removedKey)).To(BeNil(), "the cascade-deleted checkpoint row must not resurrect")
		})

		It("reconstructs EMPTY and NON_EMPTY index readiness from the later checkpoint", func() {
			// The restored node owns a fresh readstore. Replaying the checkpoint
			// later checkpoint must reproduce the source's history fold:
			// historyKey backfills a pre-checkpoint row, while emptyKey is promoted
			// on an empty ledger and indexes the later write live.
			Expect(actions.WaitForMetadataIndexReady(ctx, client, ledgerName, commonpb.TargetType_TARGET_TYPE_ACCOUNT, historyKey)).To(Succeed())
			Expect(actions.WaitForMetadataIndexReady(ctx, client, emptyLedger, commonpb.TargetType_TARGET_TYPE_ACCOUNT, emptyKey)).To(Succeed())

			historyVersion, err := actions.MetadataIndexCurrentVersion(ctx, client, ledgerName, commonpb.TargetType_TARGET_TYPE_ACCOUNT, historyKey)
			Expect(err).To(Succeed())
			Expect(historyVersion).To(Equal(sourceVersions[historyKey]))
			emptyVersion, err := actions.MetadataIndexCurrentVersion(ctx, client, emptyLedger, commonpb.TargetType_TARGET_TYPE_ACCOUNT, emptyKey)
			Expect(err).To(Succeed())
			Expect(emptyVersion).To(Equal(sourceVersions[emptyKey]))

			historical, err := actions.ListAccountsFiltered(ctx, client, ledgerName, 0, "", actions.StringMetadataFilter(historyKey, "before-checkpoint"))
			Expect(err).To(Succeed())
			Expect(historical).To(HaveLen(1))
			Expect(historical[0].GetAddress()).To(Equal("historical"), "the restored NON_EMPTY index must contain its pre-index row")

			live, err := actions.ListAccountsFiltered(ctx, client, emptyLedger, 0, "", actions.StringMetadataFilter(emptyKey, "after-index"))
			Expect(err).To(Succeed())
			Expect(live).To(HaveLen(1))
			Expect(live[0].GetAddress()).To(Equal("first-live"), "the restored EMPTY fast-path index must contain later live writes")
		})

		It("restores a terminal purge and rebuilds account membership before re-funding", func() {
			_, err := actions.GetAccount(ctx, client, ledgerName, purgedAddress)
			Expect(status.Code(err)).To(Equal(codes.NotFound))
			Expect(actions.WaitForMetadataIndexReady(ctx, client, ledgerName, commonpb.TargetType_TARGET_TYPE_ACCOUNT, historyKey)).To(Succeed())
			Expect(actions.WaitForAccountAssetIndexReady(ctx, client, ledgerName)).To(Succeed())
			hasUSD := &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_AccountHasAsset{
				AccountHasAsset: &commonpb.AccountHasAssetCondition{AssetBase: "USD"},
			}}
			for _, filter := range []*commonpb.QueryFilter{
				actions.AddressExactFilter(purgedAddress),
				actions.StringMetadataFilter(historyKey, "purge-me"),
				actions.AndFilter(actions.AddressExactFilter(purgedAddress), hasUSD),
			} {
				accounts, err := actions.ListAccountsFiltered(ctx, client, ledgerName, 10, "", filter)
				Expect(err).To(Succeed())
				Expect(accounts).To(BeEmpty())
			}
			for _, id := range []uint64{1, 2} {
				tx, err := actions.GetTransaction(ctx, client, ledgerName, id)
				Expect(err).To(Succeed())
				Expect(tx.GetTransaction().GetId()).To(Equal(id))
			}
			result, err := actions.CollectCheckStoreEvents(ctx, client)
			Expect(err).To(Succeed())
			Expect(result.Errors).To(BeEmpty())

			_, err = client.Apply(ctx, servicepb.UnsignedApplyRequest("",
				actions.CreateTransactionAction(ledgerName, []*commonpb.Posting{
					actions.NewPosting("world", purgedAddress, big.NewInt(25), "USD"),
				}, nil, nil)))
			Expect(err).To(Succeed())
			account, err := actions.GetAccount(ctx, client, ledgerName, purgedAddress)
			Expect(err).To(Succeed())
			Expect(account.GetMetadata()).To(BeEmpty())
			Expect(account.FindVolume("USD", "").GetInput().DecimalString()).To(Equal("25"))
			Expect(account.FindVolume("USD", "").GetOutput().DecimalString()).To(Equal("0"))
		})

		It("passes CheckStore on the restored store", func() {
			result, err := actions.CollectCheckStoreEvents(ctx, client)
			Expect(err).To(Succeed())
			Expect(result.Errors).To(BeEmpty(), "CheckStore errors on the restored store: %v", result.Errors)
		})

		It("preserves registry ownership and audited creation in the later checkpoint", func() {
			entries, err := actions.ListAuditEntries(ctx, client, false)
			Expect(err).To(Succeed())
			for _, key := range []string{ownedCheckpointKey, ownedDeltaKey} {
				row := registryRow(client, ledgerName, key)
				Expect(row).NotTo(BeNil())
				Expect(row.GetControllerId()).To(Equal("restore-cr"))
				found := 0
				for _, entry := range entries {
					if entry.GetIdempotency().GetKey() != creationPrefix+key {
						continue
					}
					found++
					full, err := client.GetAuditEntry(ctx, &servicepb.GetAuditEntryRequest{Sequence: entry.GetSequence()})
					Expect(err).To(Succeed())
					Expect(full.GetSuccess()).NotTo(BeNil())
					Expect(full.GetOrderCount()).To(Equal(uint32(1)))
					Expect(full.GetItems()).To(HaveLen(1))
					Expect(full.GetTimestamp().GetData()).To(Equal(row.GetCreatedAt().GetData()))
					item := full.GetItems()[0]
					Expect(item.GetLogSequence()).To(BeNumerically(">", 0))
					Expect(item.GetLogSequence()).To(Equal(full.GetSuccess().GetMinLogSequence()))
					Expect(item.GetLogSequence()).To(Equal(full.GetSuccess().GetMaxLogSequence()))
					Expect(item.GetOrderIndex()).To(BeZero())
					log, err := actions.GetLog(ctx, client, item.GetLogSequence())
					Expect(err).To(Succeed())
					apply := log.GetPayload().GetApply()
					Expect(apply.GetLedgerName()).To(Equal(ledgerName))
					create := apply.GetLog().GetData().GetCreateIndex()
					Expect(proto.Equal(create.GetId(), row.GetId())).To(BeTrue())
					Expect(create.GetControllerId()).To(Equal(row.GetControllerId()))
				}
				Expect(found).To(Equal(1), "attributed creation must survive restore: %s", key)
				// The idempotency-key secondary index must also be rebuilt after restore:
				// the creation entry must be reachable via a prefix filter, not just a full scan.
				indexed, idxErr := actions.ListAuditEntriesWithRequest(ctx, client, &servicepb.ListAuditEntriesRequest{
					Options: &commonpb.ListOptions{
						Filter: &commonpb.QueryFilter{Filter: &commonpb.QueryFilter_Audit{
							Audit: &commonpb.AuditCondition{
								Field:     commonpb.AuditField_AUDIT_FIELD_IDEMPOTENCY_KEY,
								Condition: &commonpb.AuditCondition_StringPrefix{StringPrefix: creationPrefix + key},
							},
						}},
					},
				})
				Expect(idxErr).To(Succeed())
				Expect(indexed).To(HaveLen(1), "idempotency-key index must resolve creation after restore: %s", key)
				Expect(indexed[0].GetIdempotency().GetKey()).To(Equal(creationPrefix + key))
				_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("",
					&servicepb.Request{Type: &servicepb.Request_DropIndex{DropIndex: &servicepb.DropIndexRequest{Ledger: ledgerName, Id: row.GetId()}}}))
				Expect(err).To(Succeed())
				Expect(registryRow(client, ledgerName, key)).To(BeNil())
			}
			result, err := actions.CollectCheckStoreEvents(ctx, client)
			Expect(err).To(Succeed())
			Expect(result.Errors).To(BeEmpty())
		})

		It("retains duplicate failure audits and rejects fresh creates after restore", func() {
			entries, err := actions.ListAuditEntries(ctx, client, true)
			Expect(err).To(Succeed())
			for _, key := range []string{retypedKey, deltaKey} {
				found := 0
				for _, entry := range entries {
					if entry.GetIdempotency().GetKey() == "idxreg-duplicate-"+key {
						found++
						Expect(entry.GetFailure().GetReason()).To(Equal(commonpb.ErrorReason_ERROR_REASON_INDEX_ALREADY_EXISTS))
						full, err := client.GetAuditEntry(ctx, &servicepb.GetAuditEntryRequest{Sequence: entry.GetSequence()})
						Expect(err).To(Succeed())
						Expect(full.GetItems()).To(HaveLen(1))
						Expect(full.GetItems()[0].GetLogSequence()).To(BeZero())
					}
				}
				Expect(found).To(Equal(1), "failed duplicate audit for %s must survive the checkpoint", key)
				_, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("idxreg-restored-duplicate-"+key,
					actions.CreateAccountMetadataIndexAction(ledgerName, key)))
				Expect(status.Code(err)).To(Equal(codes.AlreadyExists))
				Expect(actions.ExtractGRPCErrorInfo(err)).NotTo(BeNil())
				Expect(actions.ExtractGRPCErrorInfo(err).Reason).To(Equal("INDEX_ALREADY_EXISTS"))
				Expect(proto.Equal(registryRow(client, ledgerName, key), sourceRows[key])).To(BeTrue())
			}
			result, err := actions.CollectCheckStoreEvents(ctx, client)
			Expect(err).To(Succeed())
			Expect(result.Errors).To(BeEmpty())
		})

		It("drops the retyped index when its field is removed", func() {
			resp, err := client.Apply(ctx, servicepb.UnsignedApplyRequest("",
				actions.RemoveMetadataFieldTypeAction(ledgerName, commonpb.TargetType_TARGET_TYPE_ACCOUNT, retypedKey),
			))
			Expect(err).To(Succeed())

			var removed *commonpb.RemovedMetadataFieldTypeLog
			for _, lg := range resp.GetLogs() {
				if rm := lg.GetPayload().GetApply().GetLog().GetData().GetRemovedMetadataFieldType(); rm != nil {
					removed = rm
				}
			}

			Expect(removed).ToNot(BeNil(), "removal log missing from response: %v", resp.GetLogs())
			Expect(removed.GetDroppedIndex()).ToNot(BeNil(),
				"field removal reported nothing dropped — the registry lost the index across the restore")
		})
	})
})
