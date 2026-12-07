package state

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func destA() *raftcmdpb.BackupDestination {
	return &raftcmdpb.BackupDestination{
		BucketId: "ledger-a",
		Target: &raftcmdpb.BackupDestination_S3{
			S3: &raftcmdpb.S3BackupTarget{
				Bucket: "ledger-backups",
				Region: "eu-west-1",
			},
		},
	}
}

func destB() *raftcmdpb.BackupDestination {
	return &raftcmdpb.BackupDestination{
		BucketId: "ledger-b",
		Target: &raftcmdpb.BackupDestination_S3{
			S3: &raftcmdpb.S3BackupTarget{
				Bucket: "ledger-backups",
				Region: "eu-west-1",
			},
		},
	}
}

func TestBackupJobTypedCredentialsAreClonedAndActiveOnly(t *testing.T) {
	t.Parallel()
	for _, terminal := range []string{"complete", "fail"} {
		t.Run(terminal, func(t *testing.T) {
			t.Parallel()
			jobs := NewBackupJobsState()
			credentials := &raftcmdpb.BackupCredentials{Provider: &raftcmdpb.BackupCredentials_Azure{
				Azure: &raftcmdpb.AzureBackupCredentials{AccountKey: "synthetic-key"},
			}}
			dst := &raftcmdpb.BackupDestination{BucketId: "ledger-a", Target: &raftcmdpb.BackupDestination_Azure{
				Azure: &raftcmdpb.AzureBackupTarget{AccountName: "account", Container: "container"},
			}}
			job, _, err := jobs.Start(nil, 100, raftcmdpb.BackupKind_BACKUP_KIND_FULL, &raftcmdpb.BackupOrderStart{
				JobId: 42, Destination: dst, ExecutorNodeId: 2, Credentials: credentials,
			})
			require.NoError(t, err)
			credentials.GetAzure().AccountKey = "changed-after-apply"
			require.Equal(t, "synthetic-key", job.GetCredentials().GetAzure().GetAccountKey())
			if terminal == "complete" {
				job, err = jobs.Complete(nil, 101, &raftcmdpb.BackupOrderComplete{JobId: 42}, 0)
			} else {
				job, err = jobs.Fail(nil, 101, &raftcmdpb.BackupOrderFail{JobId: 42}, 0)
			}
			require.NoError(t, err)
			require.Nil(t, job.GetCredentials())
			require.Nil(t, jobs.ActiveByDestination(dst))
		})
	}
}

func TestCanonicalDestinationKey_Determinism(t *testing.T) {
	t.Parallel()

	require.Equal(t, CanonicalDestinationKey(destA()), CanonicalDestinationKey(destA()),
		"same destination must produce identical keys")
	require.NotEqual(t, CanonicalDestinationKey(destA()), CanonicalDestinationKey(destB()),
		"different destinations must produce different keys")
	require.Len(t, CanonicalDestinationKey(destA()), 32, "sha256 digest is 32 bytes")
}

// TestCanonicalDestinationKey_S3AWSEndpointVariantsFold guards the
// AWS-endpoint canonicalisation: every spelling of an AWS S3 endpoint
// — empty, global, regional, accelerated, dual-stack, FIPS, with or
// without trailing slash — points at the same global bucket namespace
// (AWS bucket names are globally unique). All forms must hash to the
// same destination_key so a caller switching between "leave blank"
// and "type the full URL" still shares the FSM mutex.
func TestCanonicalDestinationKey_S3AWSEndpointVariantsFold(t *testing.T) {
	t.Parallel()

	mk := func(endpoint string) *raftcmdpb.BackupDestination {
		return &raftcmdpb.BackupDestination{
			BucketId: "b",
			Target: &raftcmdpb.BackupDestination_S3{
				S3: &raftcmdpb.S3BackupTarget{
					Bucket:   "ledger-backups",
					Endpoint: endpoint,
				},
			},
		}
	}

	awsForms := []string{
		"",
		"https://s3.amazonaws.com",
		"https://s3.amazonaws.com/",
		"https://s3.us-east-1.amazonaws.com",
		"https://s3.eu-west-3.amazonaws.com/",
		"https://s3-accelerate.amazonaws.com",
		"https://s3.dualstack.us-east-1.amazonaws.com",
		"https://s3-fips.us-east-1.amazonaws.com",
		"http://s3.amazonaws.com",
	}

	base := CanonicalDestinationKey(mk(awsForms[0]))
	for _, form := range awsForms[1:] {
		require.Equal(t, base, CanonicalDestinationKey(mk(form)),
			"AWS S3 endpoint variant %q must fold to the same key", form)
	}

	// MinIO / non-AWS endpoint must NOT collapse with AWS — the
	// endpoint really does select the namespace there.
	require.NotEqual(t, base, CanonicalDestinationKey(mk("http://minio:9000")),
		"non-AWS endpoint must keep its own destination slot")
}

// TestCanonicalDestinationKey_S3RegionIgnored guards the deliberate
// choice to exclude s3_region from the destination key. Two callers
// that differ only on region target the same physical bucket — AWS
// bucket names are globally unique, and on MinIO/S3-compatible setups
// region is pure SDK metadata. Hashing region would let those callers
// bypass the FSM destination mutex while racing the same manifest.
func TestCanonicalDestinationKey_S3RegionIgnored(t *testing.T) {
	t.Parallel()

	mk := func(region string) *raftcmdpb.BackupDestination {
		return &raftcmdpb.BackupDestination{
			BucketId: "b",
			Target: &raftcmdpb.BackupDestination_S3{
				S3: &raftcmdpb.S3BackupTarget{
					Bucket:   "ledger-backups",
					Region:   region,
					Endpoint: "http://minio:9000",
				},
			},
		}
	}

	require.Equal(t,
		CanonicalDestinationKey(mk("us-east-1")),
		CanonicalDestinationKey(mk("eu-west-1")),
		"region must not affect the destination key")
	require.Equal(t,
		CanonicalDestinationKey(mk("us-east-1")),
		CanonicalDestinationKey(mk("")),
		"empty region must hash same as any explicit region")
}

// TestCanonicalDestinationKey_S3EndpointTrailingSlash guards against
// the same trailing-slash divergence on the S3 path: MinIO and S3
// clients treat `http://minio:9000` and `http://minio:9000/` as the
// same endpoint, so the FSM destination key must too.
func TestCanonicalDestinationKey_S3EndpointTrailingSlash(t *testing.T) {
	t.Parallel()

	mk := func(endpoint string) *raftcmdpb.BackupDestination {
		return &raftcmdpb.BackupDestination{
			BucketId: "b",
			Target: &raftcmdpb.BackupDestination_S3{
				S3: &raftcmdpb.S3BackupTarget{
					Bucket:   "ledger-backups",
					Region:   "us-east-1",
					Endpoint: endpoint,
				},
			},
		}
	}

	require.Equal(t,
		CanonicalDestinationKey(mk("http://minio:9000")),
		CanonicalDestinationKey(mk("http://minio:9000/")),
		"trailing slash must not split the destination slot")
}

// TestStart_ClonesDestination guards against the pooled-pointer
// aliasing bug. start.GetDestination() comes from a vtprotobuf-pooled
// Proposal that is reset/reused after apply; without a clone, mutating
// the source after Start returns would corrupt the FSM's view of the
// active job (and any history record we later write).
func TestStart_ClonesDestination(t *testing.T) {
	t.Parallel()

	s := NewBackupJobsState()
	src := destA()

	job, _, err := s.Start(nil, 100, raftcmdpb.BackupKind_BACKUP_KIND_FULL, &raftcmdpb.BackupOrderStart{
		JobId: 42, Destination: src,
	})
	require.NoError(t, err)
	require.Equal(t, src.GetBucketId(), job.GetDestination().GetBucketId())

	// Mutate the source under the FSM. A pointer-aliased Destination
	// would surface "tampered" downstream; a cloned Destination keeps
	// the original BucketId.
	src.BucketId = "tampered"
	src.GetS3().Bucket = "tampered"

	stored := s.ActiveByDestination(destA())
	require.NotNil(t, stored, "the original destination must still be addressable")
	require.NotEqual(t, "tampered", stored.GetDestination().GetBucketId())
	require.NotEqual(t, "tampered", stored.GetDestination().GetS3().GetBucket())
}

func TestStart_RetainsRemoteExecutionMode(t *testing.T) {
	t.Parallel()
	jobs := NewBackupJobsState()
	remote, ok, err := jobs.Start(nil, 100, raftcmdpb.BackupKind_BACKUP_KIND_FULL, &raftcmdpb.BackupOrderStart{
		JobId: 42, Destination: destA(), ExecutorNodeId: 7, RemoteExecution: true,
	})
	require.NoError(t, err)
	require.True(t, ok)
	require.True(t, remote.GetRemoteExecution())
	require.True(t, jobs.ActiveByDestination(destA()).GetRemoteExecution())
}

// TestCanonicalDestinationKey_AzureEndpointForms guards against the
// drift between three spellings of the same Azure default endpoint —
// empty, default URL with trailing slash, default URL without trailing
// slash. All three resolve to the same container at runtime and must
// hash to the same destination_key, otherwise the FSM mutex would not
// catch concurrent writes to the same physical storage.
func TestCanonicalDestinationKey_AzureEndpointForms(t *testing.T) {
	t.Parallel()

	mk := func(endpoint string) *raftcmdpb.BackupDestination {
		return &raftcmdpb.BackupDestination{
			BucketId: "b",
			Target: &raftcmdpb.BackupDestination_Azure{
				Azure: &raftcmdpb.AzureBackupTarget{
					AccountName: "acct",
					Container:   "backups",
					Endpoint:    endpoint,
				},
			},
		}
	}

	empty := CanonicalDestinationKey(mk(""))
	withSlash := CanonicalDestinationKey(mk("https://acct.blob.core.windows.net/"))
	noSlash := CanonicalDestinationKey(mk("https://acct.blob.core.windows.net"))

	require.Equal(t, empty, withSlash, "empty and default-with-slash must hash identically")
	require.Equal(t, empty, noSlash, "empty and default-without-slash must hash identically")
}

func TestCanonicalDestinationKey_FieldSensitivity(t *testing.T) {
	t.Parallel()

	// Each NAMESPACE-determining field flip must yield a different key.
	// Region is excluded — see TestCanonicalDestinationKey_S3RegionIgnored.
	base := destA()
	s3Base := base.GetS3()
	mutated := []*raftcmdpb.BackupDestination{
		// Switching the oneof case must flip the key — Azure with empty
		// fields must NOT collide with an empty-fields S3 destination.
		{BucketId: base.GetBucketId(), Target: &raftcmdpb.BackupDestination_Azure{Azure: &raftcmdpb.AzureBackupTarget{}}},
		{BucketId: "other", Target: &raftcmdpb.BackupDestination_S3{S3: s3Base}},
		{BucketId: base.GetBucketId(), Target: &raftcmdpb.BackupDestination_S3{S3: &raftcmdpb.S3BackupTarget{Bucket: "other", Region: s3Base.GetRegion()}}},
		{BucketId: base.GetBucketId(), Target: &raftcmdpb.BackupDestination_S3{S3: &raftcmdpb.S3BackupTarget{Bucket: s3Base.GetBucket(), Region: s3Base.GetRegion(), Endpoint: "https://minio.local"}}},
	}

	baseKey := CanonicalDestinationKey(base)
	for _, m := range mutated {
		require.NotEqual(t, baseKey, CanonicalDestinationKey(m),
			"mutated field must change the destination key: %+v", m)
	}
}

// TestCanonicalDestinationKey_BasePathIgnored guards the deliberate
// choice to exclude base_path from the destination key: the inner
// backup runners ignore it (it is reserved for future use), so two
// callers with the same bucket but different base_paths must contend
// for the same FSM slot. Otherwise mutual exclusion would be bypassed
// by passing distinct base_path values for the same actual manifest.
func TestCanonicalDestinationKey_BasePathIgnored(t *testing.T) {
	t.Parallel()

	a := destA()
	a.BasePath = "/one"

	b := destA()
	b.BasePath = "/two"

	require.Equal(t, CanonicalDestinationKey(a), CanonicalDestinationKey(b),
		"base_path must not affect the destination key")
}

func TestBackupJobsState_StartRejectsBusyDestination(t *testing.T) {
	t.Parallel()

	s := NewBackupJobsState()

	first := &raftcmdpb.BackupOrderStart{
		JobId:          1,
		Destination:    destA(),
		ExecutorNodeId: 7,
	}
	_, ok, err := s.Start(nil, 1000, raftcmdpb.BackupKind_BACKUP_KIND_FULL, first)
	require.NoError(t, err)
	require.True(t, ok)

	second := &raftcmdpb.BackupOrderStart{
		JobId:          2,
		Destination:    destA(),
		ExecutorNodeId: 7,
	}
	_, ok, err = s.Start(nil, 1100, raftcmdpb.BackupKind_BACKUP_KIND_FULL, second)
	require.ErrorIs(t, err, ErrBackupInProgress)
	require.False(t, ok)
}

// TestBackupJobsState_StartRejectsDuplicateJobID exercises the
// invariant that job_id is unique across all active destinations:
// without it, findActiveByJobID has two candidates, the choice depends
// on Go map iteration order, and nodes diverge for the same applied
// entry. ErrBackupJobIDCollision is the defensive reply when the
// orchestrator's RNG (or any future non-random source) hands out a
// duplicate.
func TestBackupJobsState_StartRejectsDuplicateJobID(t *testing.T) {
	t.Parallel()

	s := NewBackupJobsState()

	_, ok, err := s.Start(nil, 1000, raftcmdpb.BackupKind_BACKUP_KIND_FULL, &raftcmdpb.BackupOrderStart{
		JobId: 42, Destination: destA(),
	})
	require.NoError(t, err)
	require.True(t, ok)

	_, ok, err = s.Start(nil, 1100, raftcmdpb.BackupKind_BACKUP_KIND_FULL, &raftcmdpb.BackupOrderStart{
		JobId: 42, Destination: destB(),
	})
	require.ErrorIs(t, err, ErrBackupJobIDCollision)
	require.False(t, ok)
}

func TestBackupJobsState_DifferentDestinationsRunInParallel(t *testing.T) {
	t.Parallel()

	s := NewBackupJobsState()

	_, ok, err := s.Start(nil, 1000, raftcmdpb.BackupKind_BACKUP_KIND_FULL, &raftcmdpb.BackupOrderStart{
		JobId: 1, Destination: destA(), ExecutorNodeId: 7,
	})
	require.NoError(t, err)
	require.True(t, ok)

	_, ok, err = s.Start(nil, 1010, raftcmdpb.BackupKind_BACKUP_KIND_FULL, &raftcmdpb.BackupOrderStart{
		JobId: 2, Destination: destB(), ExecutorNodeId: 7,
	})
	require.NoError(t, err, "two destinations must run in parallel")
	require.True(t, ok)

	snap := s.Snapshot()
	require.Len(t, snap, 2)
}

func TestBackupJobsState_FullAndIncrementalShareDestinationSlot(t *testing.T) {
	t.Parallel()

	// A full and an incremental backup pointing at the same destination
	// still contend on the same slot — same on-S3 manifest, same lock.
	s := NewBackupJobsState()

	_, _, err := s.Start(nil, 1000, raftcmdpb.BackupKind_BACKUP_KIND_FULL, &raftcmdpb.BackupOrderStart{
		JobId: 1, Destination: destA(),
	})
	require.NoError(t, err)

	_, ok, err := s.Start(nil, 1100, raftcmdpb.BackupKind_BACKUP_KIND_INCREMENTAL, &raftcmdpb.BackupOrderStart{
		JobId: 2, Destination: destA(),
	})
	require.ErrorIs(t, err, ErrBackupInProgress)
	require.False(t, ok)
}

func TestBackupJobsState_CompleteCarriesFinalCounters(t *testing.T) {
	t.Parallel()

	// Complete is the only path that records the upload totals on the
	// history record — Progress orders were removed when liveness moved
	// to the leader-local registry.
	s := NewBackupJobsState()
	_, _, err := s.Start(nil, 1000, raftcmdpb.BackupKind_BACKUP_KIND_FULL, &raftcmdpb.BackupOrderStart{
		JobId: 42, Destination: destA(),
	})
	require.NoError(t, err)

	completed, err := s.Complete(nil, 2000, &raftcmdpb.BackupOrderComplete{
		JobId:             42,
		LastLogSequence:   12345,
		LastAuditSequence: 6789,
		FilesUploaded:     17,
		SegmentsUploaded:  3,
		TotalFiles:        30,
		SstFiles:          20,
		SstFilesUploaded:  12,
		TotalBytes:        5000,
		BytesUploaded:     2000,
		SstBytes:          4000,
		SstBytesUploaded:  1500,
	}, 0)
	require.NoError(t, err)
	require.Equal(t, uint64(17), completed.GetFilesUploaded())
	require.Equal(t, uint64(3), completed.GetSegmentsUploaded())
	require.Equal(t, uint64(12), completed.GetSstFilesUploaded())
	require.Equal(t, int64(1500), completed.GetSstBytesUploaded())
}

func TestBackupJobsState_CompleteFreesDestinationSlot(t *testing.T) {
	t.Parallel()

	s := NewBackupJobsState()
	_, _, err := s.Start(nil, 1000, raftcmdpb.BackupKind_BACKUP_KIND_FULL, &raftcmdpb.BackupOrderStart{
		JobId: 42, Destination: destA(),
	})
	require.NoError(t, err)

	completed, err := s.Complete(nil, 2000, &raftcmdpb.BackupOrderComplete{
		JobId:             42,
		LastLogSequence:   12345,
		LastAuditSequence: 6789,
	}, 0)
	require.NoError(t, err)
	require.Equal(t, raftcmdpb.BackupJobStatus_BACKUP_JOB_STATUS_COMPLETE, completed.GetStatus())
	require.Equal(t, uint64(2000), completed.GetCompletedAtAppliedIndex())
	require.Empty(t, s.Snapshot(), "active map must be empty after Complete")

	// A new Start for the same destination is allowed.
	_, ok, err := s.Start(nil, 2100, raftcmdpb.BackupKind_BACKUP_KIND_FULL, &raftcmdpb.BackupOrderStart{
		JobId: 43, Destination: destA(),
	})
	require.NoError(t, err)
	require.True(t, ok, "destination slot must be free after Complete")
}

func TestBackupJobsState_PublicationIntentPersistsAndFencesFailure(t *testing.T) {
	t.Parallel()
	store := newTempDalStore(t)
	s := NewBackupJobsState()
	batch := store.OpenWriteSession()
	_, _, err := s.Start(batch, 100, raftcmdpb.BackupKind_BACKUP_KIND_FULL, &raftcmdpb.BackupOrderStart{JobId: 42, Destination: destA(), ExecutorNodeId: 7})
	require.NoError(t, err)
	intent := &raftcmdpb.BackupPublicationIntent{JobId: 42, ManifestJson: []byte(`{"checkpoint":{"files":{"000010.sst":{"size":3,"key":"a/data/000010.sst.hash"}}}}`), StoreIncarnation: "incarnation"}
	require.NoError(t, s.PublishIntent(batch, intent))
	require.NoError(t, batch.Commit())

	s.Reset()
	reader, err := store.NewDirectReadHandle()
	require.NoError(t, err)
	require.NoError(t, s.RestoreFromStore(reader))
	require.NoError(t, reader.Close())
	require.Equal(t, intent.GetStoreIncarnation(), s.ActiveByDestination(destA()).GetPublicationIntent().GetStoreIncarnation())

	_, err = s.Fail(nil, 101, &raftcmdpb.BackupOrderFail{JobId: 42, Message: "orphan"}, 0)
	require.ErrorIs(t, err, ErrBackupPublicationMustBeFenced)
	require.NotNil(t, s.ActiveByDestination(destA()))
	batch = store.OpenWriteSession()
	_, err = s.Complete(batch, 102, &raftcmdpb.BackupOrderComplete{JobId: 42, ManifestVersion: "etag-1"}, 0)
	require.NoError(t, err)
	require.NoError(t, batch.Commit())
	s.Reset()
	reader, err = store.NewDirectReadHandle()
	require.NoError(t, err)
	historyBytes, closer, err := reader.Get(backupJobHistoryKey(102, CanonicalDestinationKey(destA())))
	require.NoError(t, err)
	var history raftcmdpb.BackupJob
	require.NoError(t, history.UnmarshalVT(historyBytes))
	require.NoError(t, closer.Close())
	require.Nil(t, history.GetPublicationIntent(), "terminal history must not duplicate every SST hash")
	require.NoError(t, s.RestoreFromStore(reader))
	require.NoError(t, reader.Close())
	require.Equal(t, uint64(7), s.PublishedByDestination(destA()).GetExecutorNodeId())
	require.Equal(t, "etag-1", s.PublishedByDestination(destA()).GetManifestVersion())
	require.Equal(t, "incarnation", s.PublishedByNode(7).GetStoreIncarnation())
	require.Nil(t, s.PublishedByNode(8), "another node's SST numbers are unrelated")
}

func TestBackupJobsState_PublishedReferenceStaysBounded(t *testing.T) {
	t.Parallel()
	s := NewBackupJobsState()
	_, _, err := s.Start(nil, 100, raftcmdpb.BackupKind_BACKUP_KIND_FULL, &raftcmdpb.BackupOrderStart{JobId: 42, Destination: destA(), ExecutorNodeId: 7})
	require.NoError(t, err)
	intent := &raftcmdpb.BackupPublicationIntent{JobId: 42, PreparedManifestKey: "a/remote-jobs/manifest-hash.json", PreparedManifestSha256: make([]byte, 32), PreparedManifestSize: 70 << 20, StoreIncarnation: "incarnation"}
	require.NoError(t, s.PublishIntent(nil, intent))
	_, err = s.Complete(nil, 101, &raftcmdpb.BackupOrderComplete{JobId: 42, ManifestVersion: "etag-1"}, 0)
	require.NoError(t, err)
	record := s.PublishedByDestination(destA())
	require.Empty(t, record.GetManifestJson())
	require.Equal(t, intent.GetPreparedManifestKey(), record.GetPreparedManifestKey())
	require.Equal(t, intent.GetPreparedManifestSha256(), record.GetPreparedManifestSha256())
	require.Equal(t, intent.GetPreparedManifestSize(), record.GetPreparedManifestSize())
}

func TestBackupJobsState_FencedFailureUpdatesDestinationWithoutNodeHashInventory(t *testing.T) {
	t.Parallel()
	s := NewBackupJobsState()
	_, _, err := s.Start(nil, 100, raftcmdpb.BackupKind_BACKUP_KIND_FULL, &raftcmdpb.BackupOrderStart{JobId: 42, Destination: destA(), ExecutorNodeId: 7})
	require.NoError(t, err)
	require.NoError(t, s.PublishIntent(nil, &raftcmdpb.BackupPublicationIntent{JobId: 42, ManifestJson: []byte(`{"checkpoint":{}}`), StoreIncarnation: "node-7"}))
	const fencedManifest = `{"executorNodeId":3,"checkpoint":{}}`
	fail := &raftcmdpb.BackupOrderFail{JobId: 42, FencedManifestJson: []byte(fencedManifest), FencedManifestVersion: "etag-fence"}
	_, err = s.Fail(nil, 101, fail, 0)
	require.NoError(t, err)
	for i := range fail.GetFencedManifestJson() {
		fail.FencedManifestJson[i] = 'x'
	}
	require.Nil(t, s.ActiveByDestination(destA()))
	require.Equal(t, uint64(3), s.PublishedByDestination(destA()).GetExecutorNodeId())
	require.Equal(t, "etag-fence", s.PublishedByDestination(destA()).GetManifestVersion())
	require.Equal(t, fencedManifest, string(s.PublishedByDestination(destA()).GetManifestJson()))
	require.Nil(t, s.PublishedByNode(7), "aborted checkpoint must not become node inventory")
}

func TestBackupJobsState_FencedFailureWithoutManifestRequiresBootstrap(t *testing.T) {
	t.Parallel()
	s := NewBackupJobsState()
	_, _, err := s.Start(nil, 100, raftcmdpb.BackupKind_BACKUP_KIND_FULL, &raftcmdpb.BackupOrderStart{JobId: 42, Destination: destA(), ExecutorNodeId: 7})
	require.NoError(t, err)
	require.NoError(t, s.PublishIntent(nil, &raftcmdpb.BackupPublicationIntent{JobId: 42, ManifestJson: []byte(`{"checkpoint":{}}`), StoreIncarnation: "node-7"}))
	_, err = s.Fail(nil, 101, &raftcmdpb.BackupOrderFail{JobId: 42, FencedManifestVersion: "etag-fence"}, 0)
	require.NoError(t, err)
	require.Nil(t, s.ActiveByDestination(destA()))
	require.Equal(t, "etag-fence", s.PublishedByDestination(destA()).GetManifestVersion())
	require.Empty(t, s.PublishedByDestination(destA()).GetManifestJson(), "next backup reloads the fenced manifest from object storage")
	require.Nil(t, s.PublishedByNode(7))
}

func TestBackupJobsState_FailFreesDestinationSlot(t *testing.T) {
	t.Parallel()

	s := NewBackupJobsState()
	_, _, err := s.Start(nil, 1000, raftcmdpb.BackupKind_BACKUP_KIND_FULL, &raftcmdpb.BackupOrderStart{
		JobId: 42, Destination: destA(),
	})
	require.NoError(t, err)

	failed, err := s.Fail(nil, 2000, &raftcmdpb.BackupOrderFail{
		JobId:   42,
		Message: "s3 upload timed out",
	}, 0)
	require.NoError(t, err)
	require.Equal(t, raftcmdpb.BackupJobStatus_BACKUP_JOB_STATUS_FAILED, failed.GetStatus())
	require.Equal(t, "s3 upload timed out", failed.GetFailureMessage())
	require.Empty(t, s.Snapshot())
}

func TestBackupJobsState_RestoreFromStore(t *testing.T) {
	t.Parallel()

	// Spin up a Pebble store, write two active jobs via the apply path,
	// reset the in-memory state, restore — the map must come back with
	// the same entries.
	store := newTempDalStore(t)

	s := NewBackupJobsState()

	batch := store.OpenWriteSession()
	defer func() { _ = batch.Cancel() }()

	_, _, err := s.Start(batch, 100, raftcmdpb.BackupKind_BACKUP_KIND_FULL, &raftcmdpb.BackupOrderStart{
		JobId: 1, Destination: destA(), ExecutorNodeId: 7,
	})
	require.NoError(t, err)

	_, _, err = s.Start(batch, 110, raftcmdpb.BackupKind_BACKUP_KIND_INCREMENTAL, &raftcmdpb.BackupOrderStart{
		JobId: 2, Destination: destB(), ExecutorNodeId: 7,
	})
	require.NoError(t, err)

	require.NoError(t, batch.Commit())

	s.Reset()
	require.Empty(t, s.Snapshot())

	reader, err := store.NewDirectReadHandle()
	require.NoError(t, err)

	err = s.RestoreFromStore(reader)
	_ = reader.Close()
	require.NoError(t, err)

	restored := s.Snapshot()
	require.Len(t, restored, 2)

	// Look up by destination to assert content survived round-trip.
	rA := s.ActiveByDestination(destA())
	require.NotNil(t, rA)
	require.Equal(t, uint64(1), rA.GetJobId())
	require.Equal(t, raftcmdpb.BackupKind_BACKUP_KIND_FULL, rA.GetKind())

	rB := s.ActiveByDestination(destB())
	require.NotNil(t, rB)
	require.Equal(t, uint64(2), rB.GetJobId())
	require.Equal(t, raftcmdpb.BackupKind_BACKUP_KIND_INCREMENTAL, rB.GetKind())
}

func TestBackupJobsState_RestoreSkipsCompletedJobs(t *testing.T) {
	t.Parallel()

	// Active jobs disappear when Complete commits — RestoreFromStore
	// must not bring them back from the history zone.
	store := newTempDalStore(t)

	s := NewBackupJobsState()
	batch := store.OpenWriteSession()
	defer func() { _ = batch.Cancel() }()

	_, _, err := s.Start(batch, 100, raftcmdpb.BackupKind_BACKUP_KIND_FULL, &raftcmdpb.BackupOrderStart{
		JobId: 1, Destination: destA(),
	})
	require.NoError(t, err)

	_, err = s.Complete(batch, 200, &raftcmdpb.BackupOrderComplete{JobId: 1}, 0)
	require.NoError(t, err)

	require.NoError(t, batch.Commit())

	s.Reset()
	reader, err := store.NewDirectReadHandle()
	require.NoError(t, err)

	err = s.RestoreFromStore(reader)
	_ = reader.Close()
	require.NoError(t, err)
	require.Empty(t, s.Snapshot(), "completed jobs must NOT come back as active on restore")
}

// TestBackupJobsState_HistoryKeyTieBreaker guards against two terminal
// jobs sharing a CompletedAtAppliedIndex (a single proposal can carry
// both a BackupOrder and an IncrementalBackupOrder, so the FSM may
// terminate two jobs under the same applied index). The destination
// key suffix on the history key keeps both rows distinct in Pebble.
func TestBackupJobsState_HistoryKeyTieBreaker(t *testing.T) {
	t.Parallel()

	store := newTempDalStore(t)

	s := NewBackupJobsState()
	batch := store.OpenWriteSession()
	defer func() { _ = batch.Cancel() }()

	_, _, err := s.Start(batch, 100, raftcmdpb.BackupKind_BACKUP_KIND_FULL, &raftcmdpb.BackupOrderStart{
		JobId: 1, Destination: destA(),
	})
	require.NoError(t, err)

	_, _, err = s.Start(batch, 110, raftcmdpb.BackupKind_BACKUP_KIND_INCREMENTAL, &raftcmdpb.BackupOrderStart{
		JobId: 2, Destination: destB(),
	})
	require.NoError(t, err)

	// Both jobs Complete under the same raftIndex — the proto-level
	// shape that motivates the tie-breaker.
	_, err = s.Complete(batch, 300, &raftcmdpb.BackupOrderComplete{JobId: 1}, 0)
	require.NoError(t, err)
	_, err = s.Complete(batch, 300, &raftcmdpb.BackupOrderComplete{JobId: 2}, 0)
	require.NoError(t, err)

	require.NoError(t, batch.Commit())

	reader, err := store.NewDirectReadHandle()
	require.NoError(t, err)
	defer func() { _ = reader.Close() }()

	keyA := backupJobHistoryKey(300, CanonicalDestinationKey(destA()))
	keyB := backupJobHistoryKey(300, CanonicalDestinationKey(destB()))
	require.NotEqual(t, keyA, keyB, "history keys must differ when destinations differ")

	for _, key := range [][]byte{keyA, keyB} {
		_, closer, err := reader.Get(key)
		require.NoError(t, err, "history row must survive at %x", key)
		_ = closer.Close()
	}
}

// newTempDalStore returns a Pebble store rooted at t.TempDir, closed on
// test cleanup. Used by the restore tests above.
func newTempDalStore(t *testing.T) *dal.Store {
	t.Helper()

	ctx := logging.TestingContext()
	logger := logging.FromContext(ctx)
	meter := noop.NewMeterProvider().Meter("test")

	store, err := dal.NewStore(t.TempDir(), logger, meter, dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })

	return store
}

func TestBackupHistoryLimitSurvivesRecoveryAndPolicyDecrease(t *testing.T) {
	t.Parallel()
	store := newTempDalStore(t)
	jobs := NewBackupJobsState()
	for id := uint64(1); id <= 3; id++ {
		batch := store.OpenWriteSession()
		_, _, err := jobs.Start(batch, id*10, raftcmdpb.BackupKind_BACKUP_KIND_FULL,
			&raftcmdpb.BackupOrderStart{JobId: id, Destination: destA()})
		require.NoError(t, err)
		_, err = jobs.Fail(batch, id*10+1, &raftcmdpb.BackupOrderFail{JobId: id, Message: "executor failed"}, 2)
		require.NoError(t, err)
		require.NoError(t, batch.Commit())
	}
	reader, err := store.NewDirectReadHandle()
	require.NoError(t, err)
	_, closer, err := reader.Get(backupJobHistoryKey(11, CanonicalDestinationKey(destA())))
	require.Error(t, err, "oldest history entry must be pruned")
	if closer != nil {
		require.NoError(t, closer.Close())
	}
	jobs.Reset()
	require.NoError(t, jobs.RestoreFromStore(reader))
	require.NoError(t, reader.Close())
	require.Len(t, jobs.historyKeys, 2)

	batch := store.OpenWriteSession()
	require.NoError(t, jobs.PruneHistory(batch, 1))
	require.NoError(t, batch.Commit())
	require.Len(t, jobs.historyKeys, 1)
	reader, err = store.NewDirectReadHandle()
	require.NoError(t, err)
	_, closer, err = reader.Get(backupJobHistoryKey(21, CanonicalDestinationKey(destA())))
	require.Error(t, err, "policy decrease must remove the next-oldest entry")
	if closer != nil {
		require.NoError(t, closer.Close())
	}
	value, closer, err := reader.Get(backupJobHistoryKey(31, CanonicalDestinationKey(destA())))
	require.NoError(t, err)
	var latest raftcmdpb.BackupJob
	require.NoError(t, latest.UnmarshalVT(value))
	require.Equal(t, "executor failed", latest.GetFailureMessage())
	require.NoError(t, closer.Close())
	require.NoError(t, reader.Close())
}
