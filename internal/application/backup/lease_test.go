package backup

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func TestExecutorRegistryRemoteLeaseGenerationAndExpiry(t *testing.T) {
	t.Parallel()
	now := time.Unix(100, 0)
	r := NewExecutorRegistry()
	r.now = func() time.Time { return now }
	token := ExecutorLease{JobID: 7, StartIndex: 42, ExecutorNode: 2}
	stale := ExecutorLease{JobID: 7, StartIndex: 41, ExecutorNode: 2}
	job := &raftcmdpb.BackupJob{JobId: token.JobID, StartedAtAppliedIndex: token.StartIndex, ExecutorNodeId: token.ExecutorNode}

	require.True(t, r.tryRegister(token.JobID))
	require.True(t, r.PromoteRemote(token, 10*time.Second))
	require.False(t, r.PromoteRemote(token, 10*time.Second))
	require.True(t, r.IsAliveJob(job))
	require.False(t, r.RenewRemote(stale, 10*time.Second))
	r.RevokeRemote(stale)
	require.True(t, r.IsAliveJob(job))

	now = now.Add(9 * time.Second)
	require.True(t, r.RenewRemote(token, 10*time.Second))
	now = now.Add(10 * time.Second)
	require.False(t, r.IsAliveJob(job))
	require.False(t, r.RenewRemote(token, 10*time.Second))
	r.RevokeRemote(token)
	require.False(t, r.IsAliveJob(job))
}

func TestExecutorRegistryCoordinatorOwnsCompletedRemoteJob(t *testing.T) {
	t.Parallel()
	now := time.Unix(100, 0)
	r := NewExecutorRegistry()
	r.now = func() time.Time { return now }
	token := ExecutorLease{JobID: 7, StartIndex: 42, ExecutorNode: 2}
	job := &raftcmdpb.BackupJob{JobId: token.JobID, StartedAtAppliedIndex: token.StartIndex, ExecutorNodeId: token.ExecutorNode}
	require.True(t, r.tryRegister(token.JobID))
	require.True(t, r.PromoteRemote(token, 10*time.Second))
	require.False(t, r.TakeOverRemote(ExecutorLease{JobID: 7, StartIndex: 41, ExecutorNode: 2}))
	require.True(t, r.TakeOverRemote(token))
	now = now.Add(time.Hour)
	require.True(t, r.IsAliveJob(job), "coordinator remains live after follower heartbeat expires")
	r.RevokeRemote(token)
	require.True(t, r.IsAliveJob(job))
	r.deregister(token.JobID)
	require.False(t, r.IsAliveJob(job))
}

func TestExecutorRegistryRemoteLeaseClearedOnLeadershipChange(t *testing.T) {
	t.Parallel()
	r := NewExecutorRegistry()
	o := NewOrchestrator(nil, nil, logging.Testing(), 1, r, nil, nil)
	o.OnLeadershipChange(true)
	token := ExecutorLease{JobID: 7, StartIndex: 42, ExecutorNode: 2}
	job := &raftcmdpb.BackupJob{JobId: token.JobID, StartedAtAppliedIndex: token.StartIndex, ExecutorNodeId: token.ExecutorNode}
	require.True(t, r.tryRegister(token.JobID))
	require.True(t, r.PromoteRemote(token, time.Hour))
	require.True(t, r.IsAliveJob(job))
	o.OnLeadershipChange(false)
	require.False(t, r.IsAliveJob(job))
	require.False(t, r.RenewRemote(token, time.Hour))
}

func TestCleanupKeepsLiveRemoteExecutor(t *testing.T) {
	t.Parallel()
	r := NewExecutorRegistry()
	require.True(t, r.tryRegister(7))
	require.True(t, r.PromoteRemote(ExecutorLease{JobID: 7, StartIndex: 42, ExecutorNode: 2}, time.Hour))
	ctrl := gomock.NewController(t)
	provider := NewMockStaleProvider(ctrl)
	job := runningJob(7, raftcmdpb.BackupKind_BACKUP_KIND_FULL)
	job.StartedAtAppliedIndex = 42
	job.ExecutorNodeId = 2
	expectForEachActive(provider, job)
	leader := NewMockLeaderProbe(ctrl)
	leader.EXPECT().IsLeader().Return(true)
	proposer := NewMockProposer(ctrl)
	NewCleanup(provider, proposer, leader, r, logging.Testing()).tick(context.Background())
}

func TestCleanupFailsJobWithStaleRemoteGeneration(t *testing.T) {
	t.Parallel()
	r := NewExecutorRegistry()
	require.True(t, r.tryRegister(7))
	require.True(t, r.PromoteRemote(ExecutorLease{JobID: 7, StartIndex: 41, ExecutorNode: 2}, time.Hour))
	ctrl := gomock.NewController(t)
	provider := NewMockStaleProvider(ctrl)
	job := runningJob(7, raftcmdpb.BackupKind_BACKUP_KIND_FULL)
	job.StartedAtAppliedIndex = 42
	job.ExecutorNodeId = 2
	expectForEachActive(provider, job)
	leader := NewMockLeaderProbe(ctrl)
	leader.EXPECT().IsLeader().Return(true)
	proposer := NewMockProposer(ctrl)
	proposer.EXPECT().Propose(gomock.Any(), gomock.Any()).Return(nil)
	NewCleanup(provider, proposer, leader, r, logging.Testing()).tick(context.Background())
}
