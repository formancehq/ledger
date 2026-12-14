package backup

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"
	"go.uber.org/mock/gomock"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/backup"
	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/commands"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

// testDestination returns a small valid BackupDestination used across
// the orchestrator unit tests.
func testDestination() *raftcmdpb.BackupDestination {
	return &raftcmdpb.BackupDestination{
		BucketId: "bucket-test",
		Target: &raftcmdpb.BackupDestination_S3{
			S3: &raftcmdpb.S3BackupTarget{
				Bucket: "ledger-backups",
				Region: "eu-west-1",
			},
		},
	}
}

// proposalCapture records every proposal sent to a mock Proposer so
// individual tests can assert on the order's Op type and payload.
type proposalCapture struct {
	mu        sync.Mutex
	proposals []*raftcmdpb.Proposal
}

func (c *proposalCapture) record(p *raftcmdpb.Proposal) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.proposals = append(c.proposals, p)
}

func (c *proposalCapture) all() []*raftcmdpb.Proposal {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]*raftcmdpb.Proposal, len(c.proposals))
	copy(out, c.proposals)

	return out
}

// recordingProposer returns a mock Proposer that captures every
// proposal it sees and returns the supplied applyErr (nil = happy
// path, sentinel = simulated FSM business rejection).
func recordingProposer(t *testing.T, capture *proposalCapture, applyErr error) *MockProposer {
	t.Helper()
	ctrl := gomock.NewController(t)

	prop := NewMockProposer(ctrl)
	prop.EXPECT().Propose(gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(
		func(_ context.Context, cmd *raftcmdpb.Proposal) error {
			capture.record(cmd)

			return applyErr
		},
	)

	return prop
}

// erroringProposer returns a Proposer that always fails with the given
// error. Used to exercise the orchestrator's error-propagation paths.
func erroringProposer(t *testing.T, err error) *MockProposer {
	t.Helper()
	ctrl := gomock.NewController(t)

	prop := NewMockProposer(ctrl)
	prop.EXPECT().Propose(gomock.Any(), gomock.Any()).AnyTimes().Return(err)

	return prop
}

// extractFullOrder pulls the first TechnicalUpdate carrying a
// BackupOrder out of the proposal. The orchestrator wraps every
// full-backup order in a TechnicalUpdate, so tests must traverse the
// envelope rather than read a top-level field.
func extractFullOrder(p *raftcmdpb.Proposal) *raftcmdpb.BackupOrder {
	for _, tu := range p.GetBatch().GetTechnicalUpdates() {
		if k, ok := tu.GetKind().(*raftcmdpb.TechnicalUpdate_BackupOrder); ok {
			return k.BackupOrder
		}
	}

	return nil
}

func newOrchestrator(prop Proposer, store *dal.Store) *Orchestrator {
	o := NewOrchestrator(prop, store, logging.Testing(), 1, NewExecutorRegistry(), state.NewBackupJobsState(), nil)
	o.OnLeadershipChange(true)

	return o
}

func TestRunFull_KeepsDestinationReservedUntilStartOutcomeAfterCallerCancellation(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		testRunFullCancellation(t)
	})
}

func testRunFullCancellation(t *testing.T) {
	t.Helper()
	entered := make(chan struct{})
	release := make(chan struct{})
	proposer := NewMockProposer(gomock.NewController(t))
	firstStart := proposer.EXPECT().Propose(gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, cmd *raftcmdpb.Proposal) error {
			require.Equal(t, []uint32{uint32(capabilities.BackupDestinationAlias)}, cmd.GetRequiredCapabilities())
			close(entered)
			<-release
			require.NoError(t, ctx.Err(), "Start must outlive caller cancellation")

			return state.ErrBackupInProgress
		},
	)
	proposer.EXPECT().Propose(gomock.Any(), gomock.Any()).After(firstStart.Call).Return(state.ErrBackupJobIDCollision)
	o := newOrchestrator(proposer, nil)
	first := testDestination()
	first.GetS3().Endpoint = "http://localhost:9000"
	storageController := gomock.NewController(t)
	storage := &destinationStorage{MockStorage: NewMockStorage(storageController), conditional: NewMockConditionalManifestStorage(storageController)}
	storage.conditional.EXPECT().GetVersionedFile(gomock.Any(), gomock.Any()).Return(nil, "", backup.ErrFileNotFound).AnyTimes()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := o.RunFull(ctx, first, storage, nil)
		done <- err
	}()
	<-entered
	cancel()
	synctest.Wait()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	default:
		t.Error("RunFull must return before the pending Start is resolved")
	}
	alias := first.CloneVT()
	alias.GetS3().Endpoint = "HTTP://LOCALHOST:9000"
	_, err := o.RunFull(t.Context(), alias, storage, nil)
	require.ErrorIs(t, err, state.ErrBackupInProgress)
	close(release)
	synctest.Wait()
	_, err = o.RunFull(t.Context(), alias, storage, nil)
	require.ErrorIs(t, err, state.ErrBackupJobIDCollision, "a known rejection releases the local reservation")
}

func TestRunFull_RetainsUncertainStartReservationUntilNewLeaderGeneration(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		proposer := NewMockProposer(gomock.NewController(t))
		firstStart := proposer.EXPECT().Propose(gomock.Any(), gomock.Any()).DoAndReturn(
			func(ctx context.Context, _ *raftcmdpb.Proposal) error {
				<-ctx.Done()

				return ctx.Err()
			},
		)
		proposer.EXPECT().Propose(gomock.Any(), gomock.Any()).After(firstStart.Call).Return(state.ErrBackupJobIDCollision)
		o := newOrchestrator(proposer, nil)
		first := testDestination()
		first.GetS3().Endpoint = "http://localhost:9000"
		alias := first.CloneVT()
		alias.GetS3().Endpoint = "HTTP://LOCALHOST:9000"
		ctrl := gomock.NewController(t)
		storage := &destinationStorage{MockStorage: NewMockStorage(ctrl), conditional: NewMockConditionalManifestStorage(ctrl)}
		storage.conditional.EXPECT().GetVersionedFile(gomock.Any(), gomock.Any()).Return(nil, "", backup.ErrFileNotFound).Times(2)

		_, err := o.RunFull(t.Context(), first, storage, nil)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		_, err = o.RunFull(t.Context(), alias, storage, nil)
		require.ErrorIs(t, err, state.ErrBackupInProgress, "an ambiguous timeout must not free the destination")

		o.OnLeadershipChange(false)
		o.OnLeadershipChange(true)
		synctest.Wait()
		_, err = o.RunFull(t.Context(), alias, storage, nil)
		require.ErrorIs(t, err, state.ErrBackupJobIDCollision, "new leader admission rescans after readiness")
	})
}

func TestRunFull_FailsStartAppliedAfterCallerCancellationWithoutUploading(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		proposer := NewMockProposer(gomock.NewController(t))
		o := newOrchestrator(proposer, nil)
		dst := testDestination()
		ctrl := gomock.NewController(t)
		storage := &destinationStorage{MockStorage: NewMockStorage(ctrl), conditional: NewMockConditionalManifestStorage(ctrl)}
		storage.conditional.EXPECT().GetVersionedFile(gomock.Any(), gomock.Any()).Return(nil, "", backup.ErrFileNotFound).Times(1)
		entered, applied := make(chan struct{}), make(chan struct{})
		var jobID uint64
		firstStart := proposer.EXPECT().Propose(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, cmd *raftcmdpb.Proposal) error {
				jobID = extractFullOrder(cmd).GetStart().GetJobId()
				close(entered)
				<-applied

				return nil
			},
		)
		proposer.EXPECT().Propose(gomock.Any(), gomock.Any()).After(firstStart.Call).DoAndReturn(
			func(ctx context.Context, cmd *raftcmdpb.Proposal) error {
				fail := extractFullOrder(cmd).GetFail()
				require.Equal(t, jobID, fail.GetJobId())
				require.Equal(t, context.Canceled.Error(), fail.GetMessage())
				require.NoError(t, ctx.Err())

				return nil
			},
		)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() {
			_, err := o.RunFull(ctx, dst, storage, nil)
			done <- err
		}()
		<-entered
		cancel()
		synctest.Wait()
		select {
		case err := <-done:
			require.ErrorIs(t, err, context.Canceled)
		default:
			t.Error("RunFull must return before apply")
		}
		close(applied)
		synctest.Wait()
		require.Empty(t, o.destinations)
	})
}

func TestRunFull_DoesNotReuseReadinessAcrossLeadershipGeneration(t *testing.T) {
	t.Parallel()
	proposer := NewMockProposer(gomock.NewController(t))
	proposer.EXPECT().Propose(gomock.Any(), gomock.Any()).Times(1).DoAndReturn(
		func(ctx context.Context, _ *raftcmdpb.Proposal) error {
			return ctx.Err()
		},
	)
	o := newOrchestrator(proposer, nil)
	ctrl := gomock.NewController(t)
	storage := &destinationStorage{MockStorage: NewMockStorage(ctrl), conditional: NewMockConditionalManifestStorage(ctrl)}
	storage.conditional.EXPECT().GetVersionedFile(gomock.Any(), gomock.Any()).Times(1).DoAndReturn(
		func(context.Context, string) (io.ReadCloser, string, error) {
			o.OnLeadershipChange(false)
			o.OnLeadershipChange(true)

			return nil, "", backup.ErrFileNotFound
		},
	)

	_, err := o.RunFull(t.Context(), testDestination(), storage, nil)
	require.ErrorIs(t, err, context.Canceled, "Start must remain bound to the generation whose readiness was checked")
}

func TestLeadershipCancellationDoesNotWaitForDestinationAdmission(t *testing.T) {
	t.Parallel()
	o := newOrchestrator(nil, nil)
	o.destinationMu.Lock()
	defer o.destinationMu.Unlock()
	done := make(chan struct{})
	go func() {
		o.OnLeadershipChange(false)
		close(done)
	}()
	require.Eventually(t, func() bool {
		select {
		case <-done:
			return true
		default:
			return false
		}
	}, time.Second, time.Millisecond, "leadership callback waited for destination admission")
}

func TestActiveDestinationScanCostShape(t *testing.T) {
	t.Parallel()
	for _, count := range []int{0, 10, 100} {
		matches := []int{-1}
		if count > 0 {
			matches = append(matches, 0, count/2, count-1)
		}
		for _, match := range matches {
			t.Run(fmt.Sprintf("jobs-%d-match-%d", count, match), func(t *testing.T) {
				destinations := make([]*raftcmdpb.BackupDestination, count)
				for i := range destinations {
					destinations[i] = &raftcmdpb.BackupDestination{BucketId: fmt.Sprintf("job-%d", i)}
				}
				calls := 0
				found := activeDestinationMatches(destinations, fmt.Sprintf("job-%d", match), func(dst *raftcmdpb.BackupDestination) string {
					calls++

					return dst.GetBucketId()
				})
				require.Equal(t, match >= 0, found)
				want := count
				if match >= 0 {
					want = match + 1
				}
				require.Equal(t, want, calls, "identity work must stop at the first match")
			})
		}
	}
}

func TestProposalBuilders_Full(t *testing.T) {
	t.Parallel()

	dst := testDestination()

	p := commands.NewTechnicalCommand()
	fullStart(7, dst, 42)(p)
	require.NotNil(t, extractFullOrder(p))
	start := extractFullOrder(p).GetStart()
	require.NotNil(t, start)
	require.Equal(t, []uint32{uint32(capabilities.BackupDestinationAlias)}, p.GetRequiredCapabilities())
	require.Equal(t, uint64(7), start.GetJobId())
	require.Equal(t, uint64(42), start.GetExecutorNodeId())
	require.Equal(t, dst.GetBucketId(), start.GetDestination().GetBucketId())

	p = commands.NewTechnicalCommand()
	fullComplete(7, &backup.Result{
		LastLogSequence:   1_000,
		LastAuditSequence: 500,
		LastAppliedIndex:  7_500,
		FilesUploaded:     12,
	})(p)
	complete := extractFullOrder(p).GetComplete()
	require.NotNil(t, complete)
	require.Equal(t, uint64(7), complete.GetJobId())
	require.Equal(t, uint64(1_000), complete.GetLastLogSequence())
	require.Equal(t, uint64(500), complete.GetLastAuditSequence())
	require.Equal(t, uint64(7_500), complete.GetLastAppliedIndex())
	require.Equal(t, uint64(12), complete.GetFilesUploaded())
	require.Empty(t, p.GetRequiredCapabilities())

	p = commands.NewTechnicalCommand()
	fullFail(7, "boom")(p)
	fail := extractFullOrder(p).GetFail()
	require.NotNil(t, fail)
	require.Equal(t, uint64(7), fail.GetJobId())
	require.Equal(t, "boom", fail.GetMessage())
}

func TestLocalFullBackupStartDeclaresDestinationAliasCapability(t *testing.T) {
	t.Parallel()
	capture := &proposalCapture{}
	o := newOrchestrator(recordingProposer(t, capture, state.ErrBackupInProgress), nil)
	_, err := o.runFullOnce(t.Context(), testDestination(), nil, nil, nil, "", o.nodeID, nil)
	require.ErrorIs(t, err, state.ErrBackupInProgress)
	require.Len(t, capture.all(), 1)
	require.Equal(t, []uint32{uint32(capabilities.BackupDestinationAlias)}, capture.all()[0].GetRequiredCapabilities())
}

func TestProposeAndWait(t *testing.T) {
	t.Parallel()

	t.Run("happy path", func(t *testing.T) {
		t.Parallel()

		capture := &proposalCapture{}
		prop := recordingProposer(t, capture, nil)
		o := newOrchestrator(prop, nil)

		err := o.proposeAndWait(context.Background(), fullStart(7, testDestination(), 1))
		require.NoError(t, err)
		require.Len(t, capture.all(), 1, "Propose must be called exactly once")
	})

	t.Run("propose transport error surfaces", func(t *testing.T) {
		t.Parallel()

		errBoom := errors.New("transport-level propose error")
		prop := erroringProposer(t, errBoom)
		o := newOrchestrator(prop, nil)

		err := o.proposeAndWait(context.Background(), fullStart(7, testDestination(), 1))
		require.ErrorIs(t, err, errBoom)
	})

	t.Run("apply error surfaces", func(t *testing.T) {
		t.Parallel()

		capture := &proposalCapture{}
		prop := recordingProposer(t, capture, state.ErrBackupInProgress)
		o := newOrchestrator(prop, nil)

		err := o.proposeAndWait(context.Background(), fullStart(7, testDestination(), 1))
		require.ErrorIs(t, err, state.ErrBackupInProgress)
	})
}

// TestOrchestrator_LeadershipChangeCancelsRunCtx pins flemzord's
// fencing concern: when leadership transfers mid-backup, the old
// leader's runCtx must cancel so the S3 upload aborts. Without this,
// the new leader's cleanup loop frees the destination slot while the
// old executor keeps writing, opening a two-writer race.
//
// We do not run a real backup here — RunFull is mostly upstream of
// the leaderCtx hook anyway. The test instead asserts the contract
// directly: runContext returns a child ctx of leaderCtx, and
// OnLeadershipChange(false) cancels the ctx within the watcher
// goroutine's window.
func TestOrchestrator_LeadershipChangeCancelsRunCtx(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		o := newOrchestrator(nil, nil)
		o.OnLeadershipChange(true)

		runCtx, cancel, _ := o.runContext(context.Background())
		defer cancel()
		require.NoError(t, runCtx.Err(), "runCtx must be live while we are leader")

		o.OnLeadershipChange(false)

		// Wait returns once the watcher goroutine has observed leaderCtx.
		synctest.Wait()
		require.ErrorIs(t, runCtx.Err(), context.Canceled, "runCtx must cancel when leadership is lost")
	})
}

// TestOrchestrator_NonLeaderRunCtxStartsCancelled pins the
// constructor's documented contract: before OnLeadershipChange(true)
// runs at boot, RunFull must short-circuit
// immediately rather than start a backup that nothing will Complete.
func TestOrchestrator_NonLeaderRunCtxStartsCancelled(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		// Construct the orchestrator directly (not via newOrchestrator,
		// which would call OnLeadershipChange(true)) so leaderCtx is the
		// constructor's already-cancelled context.
		o := NewOrchestrator(nil, nil, logging.Testing(), 1, NewExecutorRegistry(), state.NewBackupJobsState(), nil)

		runCtx, cancel, _ := o.runContext(context.Background())
		defer cancel()

		synctest.Wait()
		require.ErrorIs(t, runCtx.Err(), context.Canceled,
			"runCtx must be cancelled when the orchestrator has not seen leadership")
	})
}

// TestExecutorRegistry covers the in-memory liveness API the cleanup
// loop consults. The tryRegister contract is load-bearing for the
// crypto/rand jobID-collision case: only the first registrar owns the
// liveness marker, so a subsequent caller (whose Start the FSM will
// reject) must NOT pull the entry out on its way back.
func TestExecutorRegistry(t *testing.T) {
	t.Parallel()

	r := NewExecutorRegistry()
	job := &raftcmdpb.BackupJob{JobId: 42}
	require.False(t, r.IsAliveJob(job))
	require.True(t, r.tryRegister(42), "first registrar must win")
	require.True(t, r.IsAliveJob(job))

	require.False(t, r.tryRegister(42), "second registrar must observe the existing entry")
	require.True(t, r.IsAliveJob(job), "loser's no-op call leaves the marker intact")

	r.deregister(42)
	require.False(t, r.IsAliveJob(job))

	// Re-registration after deregister works — the slot is fully free.
	require.True(t, r.tryRegister(42))
	r.deregister(42)
}

// TestProposeTerminal exercises the propose-and-log path used after an
// upload failure. The function logs on propose error but never panics.
func TestProposeTerminal(t *testing.T) {
	t.Parallel()

	t.Run("ok", func(t *testing.T) {
		t.Parallel()
		capture := &proposalCapture{}
		prop := recordingProposer(t, capture, nil)
		o := newOrchestrator(prop, nil)
		o.proposeTerminal(fullFail(7, "boom"), 7, "fail")
		require.Len(t, capture.all(), 1)
	})

	t.Run("propose error is logged", func(t *testing.T) {
		t.Parallel()
		prop := erroringProposer(t, errors.New("down"))
		o := newOrchestrator(prop, nil)
		o.proposeTerminal(fullFail(7, "boom"), 7, "fail") // must not panic
	})
}

// stubStorage is the minimal backup.Storage implementation the
// orchestrator integration tests need. It serves the manifest body
// from `manifest` (nil → ErrFileNotFound) and records every PutFile
// key so tests can assert on the upload sequence. ListFiles returns
// nil so the inner runner's orphan-pruning branch becomes a no-op.
type stubStorage struct {
	manifest []byte

	mu      sync.Mutex
	putKeys []string
}

func (s *stubStorage) PutFile(_ context.Context, key string, data io.Reader, _ int64) error {
	_, _ = io.Copy(io.Discard, data)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.putKeys = append(s.putKeys, key)

	return nil
}

func (s *stubStorage) GetFile(_ context.Context, _ string) (io.ReadCloser, error) {
	if s.manifest == nil {
		return nil, backup.ErrFileNotFound
	}

	return io.NopCloser(bytes.NewReader(s.manifest)), nil
}

func (s *stubStorage) DeleteFile(_ context.Context, _ string) error            { return nil }
func (s *stubStorage) ListFiles(_ context.Context, _ string) ([]string, error) { return nil, nil }

func newTempStore(t *testing.T) *dal.Store {
	t.Helper()
	ctx := logging.TestingContext()
	store, err := dal.NewStore(t.TempDir(), logging.FromContext(ctx), noop.NewMeterProvider().Meter("test"), dal.DefaultConfig())
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	// The backup runner starts only after the cluster has committed its
	// audit key; this fixture represents an initialized empty cluster.
	batch := store.OpenWriteSession()
	require.NoError(t, batch.SetBytes([]byte{dal.ZoneGlobal, dal.SubGlobAuditKey}, []byte("0123456789abcdef0123456789abcdef")))
	require.NoError(t, batch.Commit())

	return store
}

// TestRunFull_HappyPath exercises the full checkpoint orchestration:
// Start lands with the destination, Complete uses the same job ID,
// and the executor leaves the registry after publication.
func TestRunFull_HappyPath(t *testing.T) {
	t.Parallel()

	const bucketID = "bucket-full"

	store := newTempStore(t)
	storage := &stubStorage{}

	capture := &proposalCapture{}
	prop := recordingProposer(t, capture, nil)

	o := newOrchestrator(prop, store)
	dst := &raftcmdpb.BackupDestination{BucketId: bucketID}

	res, err := o.RunFull(context.Background(), dst, storage, nil)
	require.NoError(t, err, "first full backup against an empty store must succeed")
	require.NotNil(t, res)

	all := capture.all()
	require.Len(t, all, 2, "Start + Complete; no Progress proposals anymore")

	start := extractFullOrder(all[0]).GetStart()
	require.NotNil(t, start)
	require.Equal(t, bucketID, start.GetDestination().GetBucketId())

	require.NotNil(t, extractFullOrder(all[1]).GetComplete(), "last proposal must be Complete")
	require.Equal(t, start.GetJobId(), extractFullOrder(all[1]).GetComplete().GetJobId())
	require.Positive(t, res.FilesUploaded)
	require.Equal(t, uint64(res.FilesUploaded), extractFullOrder(all[1]).GetComplete().GetFilesUploaded())
	require.Equal(t, res.TotalBytes, extractFullOrder(all[1]).GetComplete().GetTotalBytes())
	require.Empty(t, all[1].GetRequiredCapabilities())

	// Manifest landed.
	storage.mu.Lock()
	wroteManifest := slices.Contains(storage.putKeys, backup.ManifestKey(bucketID))
	storage.mu.Unlock()
	require.True(t, wroteManifest)

	// Registry deregistered post-Complete.
	require.False(t, o.Registry().IsAliveJob(&raftcmdpb.BackupJob{JobId: start.GetJobId()}))
}

// TestRunFull_StartRejectionShortCircuits checks destination contention.
func TestRunFull_StartRejectionShortCircuits(t *testing.T) {
	t.Parallel()

	capture := &proposalCapture{}
	prop := recordingProposer(t, capture, state.ErrBackupInProgress)

	o := newOrchestrator(prop, newTempStore(t))
	dst := &raftcmdpb.BackupDestination{BucketId: "busy-full"}
	storage := &stubStorage{}

	_, err := o.RunFull(context.Background(), dst, storage, nil)
	require.ErrorIs(t, err, state.ErrBackupInProgress)
	require.Len(t, capture.all(), 1)
}
