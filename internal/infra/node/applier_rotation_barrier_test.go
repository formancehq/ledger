package node

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/infra/bloom"
	"github.com/formancehq/ledger/v3/internal/infra/cache"
	"github.com/formancehq/ledger/v3/internal/infra/state"
	"github.com/formancehq/ledger/v3/internal/pkg/commands"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func TestFindApplyBoundarySplitsBeforeRotation(t *testing.T) {
	t.Parallel()
	entries := make([]*raftpb.Entry, 5)
	for i := range entries {
		entries[i], _ = makeCreateLedgerEntry(t, uint64(i+1), "ledger-"+string(rune('a'+i)))
	}
	decoded, err := state.DecodeEntries(entries)
	require.NoError(t, err)
	defer state.ReleaseDecodedEntries(decoded)

	require.Equal(t, 2, findApplyBoundaryDecoded(decoded, 2))
	require.Equal(t, 2, findApplyBoundaryDecoded(decoded[2:], 2))
	require.Equal(t, 1, findApplyBoundaryDecoded(decoded[4:], 2))
}

func rotationPolicyProposal(revision, threshold uint64) *raftcmdpb.Proposal {
	policy := &commonpb.ClusterPolicy{
		Revision:                    revision,
		QueryCheckpointLimit:        1,
		MetadataMaxEntriesPerEntity: domain.DefaultMetadataMaxEntriesPerEntity,
		MetadataMaxKeyBytes:         domain.DefaultMetadataMaxKeyBytes,
		MetadataMaxValueBytes:       domain.DefaultMetadataMaxValueBytes,
		MetadataMaxEntityBytes:      domain.DefaultMetadataMaxEntityBytes,
		MetadataMaxCommandBytes:     domain.DefaultMetadataMaxCommandBytes,
	}
	policy.SetTechnicalConfig(&commonpb.ClusterConfig{RotationThreshold: threshold})
	proposal := commands.NewCommand()
	proposal.CallerSnapshot = commands.SystemCallerSnapshot(commands.ComponentClusterPolicy)
	proposal.Payload = &raftcmdpb.Proposal_SetClusterPolicy{SetClusterPolicy: &raftcmdpb.SetClusterPolicyProposal{Policy: policy}}

	return proposal
}

func TestFindApplyBoundaryRechecksThresholdAfterConfig(t *testing.T) {
	t.Parallel()
	decoded := []state.DecodedEntry{
		{Entry: &raftpb.Entry{Index: new(uint64(1))}},
		{
			Entry:    &raftpb.Entry{Index: new(uint64(2))},
			Proposal: rotationPolicyProposal(2, 2),
		},
		{Entry: &raftpb.Entry{Index: new(uint64(3))}},
	}
	require.Equal(t, 1, findApplyBoundaryDecoded(decoded, 1000))
	require.Equal(t, 1, findApplyBoundaryDecoded(decoded[1:], 1000))
	require.Equal(t, 1, findApplyBoundaryDecoded(decoded[2:], 2))
}

func TestFindApplyBoundaryIsolatesConfigWithUnchangedThreshold(t *testing.T) {
	t.Parallel()
	decoded := []state.DecodedEntry{
		{Entry: &raftpb.Entry{Index: new(uint64(1))}},
		{
			Entry:    &raftpb.Entry{Index: new(uint64(2))},
			Proposal: rotationPolicyProposal(2, 1000),
		},
		{Entry: &raftpb.Entry{Index: new(uint64(3))}},
	}

	require.Equal(t, 1, findApplyBoundaryDecoded(decoded, 1000))
	require.Equal(t, 1, findApplyBoundaryDecoded(decoded[1:], 1000))
}

func TestFindApplyBoundaryIsolatesTechnicalConfig(t *testing.T) {
	t.Parallel()
	policyEntry := func(threshold uint64, present bool) state.DecodedEntry {
		return state.DecodedEntry{Entry: &raftpb.Entry{Index: new(uint64(2))}, Proposal: &raftcmdpb.Proposal{
			Payload: &raftcmdpb.Proposal_SetClusterPolicy{SetClusterPolicy: &raftcmdpb.SetClusterPolicyProposal{
				Policy: &commonpb.ClusterPolicy{TechnicalConfigPresent: present, RotationThreshold: threshold},
			}},
		}}
	}
	for _, tc := range []struct {
		name  string
		entry state.DecodedEntry
		want  int
	}{
		{"changed threshold", policyEntry(2, true), 1},
		{"unchanged threshold", policyEntry(1000, true), 1},
		{"preactivation", policyEntry(2, false), 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			decoded := []state.DecodedEntry{{Entry: &raftpb.Entry{Index: new(uint64(1))}}, tc.entry, {Entry: &raftpb.Entry{Index: new(uint64(3))}}}
			require.Equal(t, tc.want, findApplyBoundaryDecoded(decoded, 1000))
			if tc.want == 1 {
				require.Equal(t, 1, findApplyBoundaryDecoded(decoded[1:], 1000))
			}
		})
	}
}

func TestRotationWaitsForPreviousCommit(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		ctx := logging.TestingContext()
		setup := newTestApplierSetup(t)
		setup.fsm.Registry.Cache.SetGenerationThreshold(2)

		entries := make([]*raftpb.Entry, 3)
		for i := range entries {
			entries[i], _ = makeCreateLedgerEntry(t, uint64(i+1), "rotation-ledger-"+string(rune('a'+i)))
		}
		decoded, err := state.DecodeEntries(entries)
		require.NoError(t, err)
		result := make(chan error, 1)
		go func() {
			result <- setup.applier.applyDecodedEntriesToFSM(ctx, setup.stop, setup.confState, nil, decoded)
		}()

		var previous commitWork
		select {
		case previous = <-setup.applier.commitCh:
		case <-time.After(5 * time.Second):
			t.Fatal("pre-rotation batch was not prepared")
		}
		// Let the applier run as far as it can while the previous commit is
		// withheld; a forbidden early rotation would have happened by now.
		synctest.Wait()
		require.Zero(t, setup.fsm.Registry.Cache.CurrentGeneration())
		require.False(t, listLedgerContains(setup.store, "rotation-ledger-a"))

		// The rotating entry is in the same Raft apply work item. It must not
		// prepare (and rotate the cache) until the preceding batch is durable.
		require.NoError(t, setup.fsm.CommitPreparedBatch(ctx, previous.prepared))
		previous.done <- nil

		var rotating commitWork
		select {
		case rotating = <-setup.applier.commitCh:
		case <-time.After(5 * time.Second):
			t.Fatal("rotating batch was not prepared after the previous commit")
		}
		require.True(t, listLedgerContains(setup.store, "rotation-ledger-a"))
		require.Equal(t, uint64(1), setup.fsm.Registry.Cache.CurrentGeneration())
		require.NoError(t, setup.fsm.CommitPreparedBatch(ctx, rotating.prepared))
		rotating.done <- nil
		require.NoError(t, <-result)
		require.NoError(t, setup.applier.waitPendingCommit(ctx))
	})
}

// TestRotationPreloadReadsCommittedValue checks the original stale-seed
// symptom. The write at index 3 is in the cache while its Pebble commit is
// withheld. At index 5, rotation moves it out of Gen0. For a proposal at
// index 9, CheckCache then requires a Pebble seed; that seed must contain the
// index-3 value. The read below is the cache-verdict + store-read path used
// by plan.Builder (which cannot be imported by node tests without a cycle).
func TestRotationPreloadReadsCommittedValue(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		ctx := logging.TestingContext()
		setup := newTestApplierSetup(t)
		setup.fsm.Registry.Cache.SetGenerationThreshold(4)
		ledgerName := "pre-rotation-ledger"
		ledgerKey := domain.LedgerKey{Name: ledgerName}
		ledgerID, _ := attributes.MakeKey(ledgerKey.Bytes())
		create, _ := makeCreateLedgerEntry(t, 3, ledgerName)
		entries := []*raftpb.Entry{
			{Index: new(uint64(1)), Type: new(raftpb.EntryNormal)},
			{Index: new(uint64(2)), Type: new(raftpb.EntryNormal)},
			create,
			{Index: new(uint64(4)), Type: new(raftpb.EntryNormal)},
			{Index: new(uint64(5)), Type: new(raftpb.EntryNormal)},
		}
		decoded, err := state.DecodeEntries(entries)
		require.NoError(t, err)
		result := make(chan error, 1)
		go func() {
			result <- setup.applier.applyDecodedEntriesToFSM(ctx, setup.stop, setup.confState, nil, decoded)
		}()

		readSeed := func() (cache.CacheStatus, *commonpb.LedgerInfo, error) {
			status := setup.fsm.Registry.Cache.Ledgers.CheckCache(9, ledgerID)
			handle, err := setup.store.NewReadHandle()
			if err != nil {
				return status, nil, err
			}
			defer func() { _ = handle.Close() }()
			seed, err := setup.fsm.Registry.Attrs.Ledger.Get(handle, ledgerKey.Bytes())

			return status, seed, err
		}

		var previous commitWork
		select {
		case previous = <-setup.applier.commitCh:
		case <-time.After(5 * time.Second):
			t.Fatal("pre-rotation batch was not prepared")
		}
		// Let the applier run as far as it can, so a forbidden early rotation
		// has happened by now. Keep draining its commit work even if this
		// assertion fails, so the test cannot hang.
		synctest.Wait()
		rotationWaited := assert.Zero(t, setup.fsm.Registry.Cache.CurrentGeneration())
		status, seed, seedErr := readSeed()
		observedRotation := !rotationWaited

		serviceCommit := func(work commitWork) {
			if !observedRotation && setup.fsm.Registry.Cache.CurrentGeneration() != 0 {
				status, seed, seedErr = readSeed()
				observedRotation = true
			}
			err := setup.fsm.CommitPreparedBatch(ctx, work.prepared)
			work.done <- err
			require.NoError(t, err)
		}
		serviceCommit(previous)

		// The apply loop can submit more than one batch before returning. Service
		// every submission, including on the regression path, before asserting.
		var applyErr error
		deadline := time.After(5 * time.Second)
		applyDone := false
		for !applyDone {
			select {
			case work := <-setup.applier.commitCh:
				serviceCommit(work)
			case applyErr = <-result:
				applyDone = true
			case <-deadline:
				t.Fatal("applier did not finish after draining commit work")
			}
		}
		// result is sent only after the applier has queued its final commit. Both
		// channels may be ready in the select above, so drain the buffered work
		// before waiting on the final commit's completion.
	drainQueued:
		for {
			select {
			case work := <-setup.applier.commitCh:
				serviceCommit(work)
			default:
				break drainQueued
			}
		}
		require.NoError(t, applyErr)
		require.NoError(t, setup.applier.waitPendingCommit(ctx))
		require.True(t, observedRotation, "the test must observe a cache rotation")
		require.Equal(t, cache.CacheMiss, status, "index 9 cannot use this Gen1-only ledger")
		require.NoError(t, seedErr, "the required preload seed must already be durable")
		require.NotNil(t, seed)
		require.Equal(t, ledgerName, seed.GetName())
	})
}

type replayRotationNotifier struct {
	onLogsCommitted func()
}

func (n *replayRotationNotifier) NotifyLogsCommitted(uint64) {
	if n.onLogsCommitted != nil {
		n.onLogsCommitted()
	}
}

func (*replayRotationNotifier) NotifyConfigChanged() {}

// TestReplayRotationCommitsBeforeEviction exercises the synchronous WAL/spool
// replay path. A checkpoint-only split would prepare the whole slice, rotate
// at index 5, and commit once at index 7. The notification after each commit
// observes that indexes 1-4 are durable while the cache is still in Gen0.
func TestReplayRotationCommitsBeforeEviction(t *testing.T) {
	t.Parallel()
	ctx := logging.TestingContext()
	notifier := &replayRotationNotifier{}
	setup := newTestApplierSetupWithNotifier(t, make(LocalResponses, 1), notifier)
	setup.fsm.Registry.Cache.SetGenerationThreshold(4)

	type commitObservation struct {
		persistedIndex uint64
		generation     uint64
		firstPersisted bool
		lastPersisted  bool
	}
	var commits []commitObservation
	notifier.onLogsCommitted = func() {
		commits = append(commits, commitObservation{
			persistedIndex: setup.fsm.LastPersistedIndex(),
			generation:     setup.fsm.Registry.Cache.CurrentGeneration(),
			firstPersisted: listLedgerContains(setup.store, "replay-ledger-a"),
			lastPersisted:  listLedgerContains(setup.store, "replay-ledger-g"),
		})
	}

	entries := make([]*raftpb.Entry, 7)
	for i := range entries {
		entries[i], _ = makeCreateLedgerEntry(t, uint64(i+1), "replay-ledger-"+string(rune('a'+i)))
	}
	require.NoError(t, setup.applier.applyReplayEntries(ctx, entries))
	require.Equal(t, []commitObservation{
		{persistedIndex: 4, generation: 0, firstPersisted: true, lastPersisted: false},
		{persistedIndex: 7, generation: 1, firstPersisted: true, lastPersisted: true},
	}, commits)
	require.True(t, listLedgerContains(setup.store, "replay-ledger-g"), "the entire replay tail must apply")
}

func TestRotationDoesNotPrepareAfterFailedCommit(t *testing.T) {
	t.Parallel()
	ctx := logging.TestingContext()
	setup := newTestApplierSetup(t)
	setup.fsm.Registry.Cache.SetGenerationThreshold(2)
	setup.fsm.Registry.Cache.SetCurrentGeneration(0)
	previousError := errors.New("previous Pebble commit failed")
	done := make(chan error, 1)
	done <- previousError
	setup.applier.pending = &pendingCommit{done: done}
	entry, _ := makeCreateLedgerEntry(t, 3, "must-not-rotate")
	decoded, err := state.DecodeEntries([]*raftpb.Entry{entry})
	require.NoError(t, err)

	err = setup.applier.applyDecodedEntriesToFSM(ctx, setup.stop, setup.confState, nil, decoded)
	require.ErrorIs(t, err, previousError)
	require.Equal(t, uint64(0), setup.fsm.Registry.Cache.CurrentGeneration())
}

func TestThresholdResetDoesNotPrepareAfterFailedCommit(t *testing.T) {
	t.Parallel()
	ctx := logging.TestingContext()
	setup := newTestApplierSetup(t)
	previousError := errors.New("previous Pebble commit failed")
	done := make(chan error, 1)
	done <- previousError
	setup.applier.pending = &pendingCommit{done: done}

	proposal := rotationPolicyProposal(2, 2)
	data, err := proposal.MarshalVT()
	require.NoError(t, err)
	decoded, err := state.DecodeEntries([]*raftpb.Entry{{
		Index: new(uint64(2)), Type: new(raftpb.EntryNormal), Data: data,
	}})
	require.NoError(t, err)

	epoch := setup.fsm.Registry.Cache.Epoch()
	err = setup.applier.applyDecodedEntriesToFSM(ctx, setup.stop, setup.confState, nil, decoded)
	require.ErrorIs(t, err, previousError)
	require.Equal(t, epoch, setup.fsm.Registry.Cache.Epoch())
	require.Equal(t, uint64(1000), setup.fsm.Registry.Cache.GenerationThreshold())
}

func TestPolicyThresholdResetDoesNotPrepareAfterFailedCommit(t *testing.T) {
	t.Parallel()
	ctx := logging.TestingContext()
	setup := newTestApplierSetup(t)
	previousError := errors.New("previous Pebble commit failed")
	done := make(chan error, 1)
	done <- previousError
	setup.applier.pending = &pendingCommit{done: done}

	oldConfig := &commonpb.ClusterConfig{RotationThreshold: 1000}
	oldPolicy := &commonpb.ClusterPolicy{
		Revision: 1, QueryCheckpointLimit: 1,
		MetadataMaxEntriesPerEntity: domain.DefaultMetadataMaxEntriesPerEntity,
		MetadataMaxKeyBytes:         domain.DefaultMetadataMaxKeyBytes,
		MetadataMaxValueBytes:       domain.DefaultMetadataMaxValueBytes,
		MetadataMaxEntityBytes:      domain.DefaultMetadataMaxEntityBytes,
		MetadataMaxCommandBytes:     domain.DefaultMetadataMaxCommandBytes,
	}
	oldPolicy.SetTechnicalConfig(oldConfig)
	setup.fsm.State.UpdateClusterPolicy(oldPolicy)
	setup.fsm.State.UpdateClusterConfig(oldConfig)
	newPolicy := oldPolicy.CloneVT()
	newPolicy.Revision = 2
	newPolicy.RotationThreshold = 2
	proposal := commands.NewCommand()
	proposal.CallerSnapshot = commands.SystemCallerSnapshot(commands.ComponentClusterPolicy)
	proposal.Payload = &raftcmdpb.Proposal_SetClusterPolicy{SetClusterPolicy: &raftcmdpb.SetClusterPolicyProposal{
		Policy: newPolicy,
	}}
	data, err := proposal.MarshalVT()
	require.NoError(t, err)
	decoded, err := state.DecodeEntries([]*raftpb.Entry{{
		Index: new(uint64(1)), Type: new(raftpb.EntryNormal), Data: data,
	}})
	require.NoError(t, err)

	epoch := setup.fsm.Registry.Cache.Epoch()
	err = setup.applier.applyDecodedEntriesToFSM(ctx, setup.stop, setup.confState, nil, decoded)
	require.ErrorIs(t, err, previousError)
	require.Len(t, setup.applier.commitCh, 0, "policy batch must not be prepared after the preceding commit fails")
	require.Equal(t, epoch, setup.fsm.Registry.Cache.Epoch())
	require.Equal(t, uint64(1000), setup.fsm.Registry.Cache.GenerationThreshold())
}

func TestThresholdResetWaitsForPreviousCommit(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		ctx := logging.TestingContext()
		setup := newTestApplierSetup(t)
		entry, _ := makeCreateLedgerEntry(t, 1, "before-reset")
		proposal := rotationPolicyProposal(2, 2)
		data, err := proposal.MarshalVT()
		require.NoError(t, err)
		configEntry := &raftpb.Entry{Index: new(uint64(2)), Term: new(uint64(1)), Type: new(raftpb.EntryNormal), Data: data}
		decoded, err := state.DecodeEntries([]*raftpb.Entry{entry, configEntry})
		require.NoError(t, err)

		epoch := setup.fsm.Registry.Cache.Epoch()
		result := make(chan error, 1)
		go func() {
			result <- setup.applier.applyDecodedEntriesToFSM(ctx, setup.stop, setup.confState, nil, decoded)
		}()

		var previous commitWork
		select {
		case previous = <-setup.applier.commitCh:
		case <-time.After(5 * time.Second):
			t.Fatal("pre-reset batch was not prepared")
		}
		// The config entry cannot reset the threshold while the previous
		// commit is withheld, however far the applier runs.
		synctest.Wait()
		require.Equal(t, epoch, setup.fsm.Registry.Cache.Epoch())
		require.NoError(t, setup.fsm.CommitPreparedBatch(ctx, previous.prepared))
		previous.done <- nil

		var configCommit commitWork
		select {
		case configCommit = <-setup.applier.commitCh:
		case <-time.After(5 * time.Second):
			t.Fatal("config batch was not prepared after the previous commit")
		}
		require.True(t, listLedgerContains(setup.store, "before-reset"))
		require.Equal(t, epoch+1, setup.fsm.Registry.Cache.Epoch())
		require.Equal(t, uint64(2), setup.fsm.Registry.Cache.GenerationThreshold())
		require.NoError(t, setup.fsm.CommitPreparedBatch(ctx, configCommit.prepared))
		configCommit.done <- nil
		require.NoError(t, <-result)
		require.NoError(t, setup.applier.waitPendingCommit(ctx))
	})
}

func TestPolicyThresholdResetWaitsForPreviousCommit(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx := logging.TestingContext()
		setup := newTestApplierSetup(t)
		oldConfig := &commonpb.ClusterConfig{RotationThreshold: 1000}
		oldPolicy := &commonpb.ClusterPolicy{
			Revision: 1, QueryCheckpointLimit: 1,
			MetadataMaxEntriesPerEntity: domain.DefaultMetadataMaxEntriesPerEntity,
			MetadataMaxKeyBytes:         domain.DefaultMetadataMaxKeyBytes,
			MetadataMaxValueBytes:       domain.DefaultMetadataMaxValueBytes,
			MetadataMaxEntityBytes:      domain.DefaultMetadataMaxEntityBytes,
			MetadataMaxCommandBytes:     domain.DefaultMetadataMaxCommandBytes,
		}
		oldPolicy.SetTechnicalConfig(oldConfig)
		setup.fsm.State.UpdateClusterPolicy(oldPolicy)
		setup.fsm.State.UpdateClusterConfig(oldConfig)

		entry, _ := makeCreateLedgerEntry(t, 1, "before-policy-reset")
		newPolicy := oldPolicy.CloneVT()
		newPolicy.Revision = 2
		newPolicy.RotationThreshold = 2
		proposal := commands.NewCommand()
		proposal.CallerSnapshot = commands.SystemCallerSnapshot(commands.ComponentClusterPolicy)
		proposal.Payload = &raftcmdpb.Proposal_SetClusterPolicy{SetClusterPolicy: &raftcmdpb.SetClusterPolicyProposal{
			Policy: newPolicy,
		}}
		data, err := proposal.MarshalVT()
		require.NoError(t, err)
		configEntry := &raftpb.Entry{Index: new(uint64(2)), Term: new(uint64(1)), Type: new(raftpb.EntryNormal), Data: data}
		decoded, err := state.DecodeEntries([]*raftpb.Entry{entry, configEntry})
		require.NoError(t, err)

		epoch := setup.fsm.Registry.Cache.Epoch()
		result := make(chan error, 1)
		go func() {
			result <- setup.applier.applyDecodedEntriesToFSM(ctx, setup.stop, setup.confState, nil, decoded)
		}()
		var previous commitWork
		select {
		case previous = <-setup.applier.commitCh:
		case <-time.After(5 * time.Second):
			t.Fatal("pre-reset batch was not prepared")
		}
		synctest.Wait()
		require.Equal(t, epoch, setup.fsm.Registry.Cache.Epoch())
		require.NoError(t, setup.fsm.CommitPreparedBatch(ctx, previous.prepared))
		previous.done <- nil

		var policyCommit commitWork
		select {
		case policyCommit = <-setup.applier.commitCh:
		case <-time.After(5 * time.Second):
			t.Fatal("policy batch was not prepared after previous commit")
		}
		require.True(t, listLedgerContains(setup.store, "before-policy-reset"))
		require.Equal(t, epoch+1, setup.fsm.Registry.Cache.Epoch())
		require.Equal(t, uint64(2), setup.fsm.Registry.Cache.GenerationThreshold())
		require.NoError(t, setup.fsm.CommitPreparedBatch(ctx, policyCommit.prepared))
		policyCommit.done <- nil
		require.NoError(t, <-result)
		require.NoError(t, setup.applier.waitPendingCommit(ctx))
	})
}

// TestBloomRebuildWaitsForPreviousCommit covers a policy that resizes a Bloom
// filter and keeps the rotation threshold. The rebuild refills the filter from
// a Pebble scan, so a write whose commit is still pending when it starts would
// be missing from the new filter.
func TestBloomRebuildWaitsForPreviousCommit(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		// sameWorkItem delivers the write and the policy in one Raft apply batch.
		sameWorkItem bool
	}{
		{"same apply work item", true},
		{"pipelined apply work items", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				ctx := logging.TestingContext()
				setup := newTestApplierSetup(t)
				bloomConfig := func(expectedKeys uint64) *commonpb.ClusterConfig {
					return &commonpb.ClusterConfig{
						RotationThreshold: 1000,
						BloomVolumes:      &commonpb.BloomTypeConfig{ExpectedKeys: expectedKeys, FpRate: 0.01},
					}
				}
				oldConfig := bloomConfig(1000)
				setup.fsm.BloomFilters = bloom.NewFilterSet(oldConfig, noop.NewMeterProvider().Meter("test"))
				setup.fsm.BloomFilters.SetReady(true)
				setup.fsm.State.UpdateClusterConfig(oldConfig)

				entry, _ := makeCreateLedgerEntry(t, 1, "before-bloom-resize")
				proposal := rotationPolicyProposal(2, 1000)
				proposal.GetSetClusterPolicy().GetPolicy().SetTechnicalConfig(bloomConfig(2000))
				data, err := proposal.MarshalVT()
				require.NoError(t, err)
				configEntry := &raftpb.Entry{Index: new(uint64(2)), Term: new(uint64(1)), Type: new(raftpb.EntryNormal), Data: data}
				workItems := [][]*raftpb.Entry{{entry, configEntry}}
				if !tc.sameWorkItem {
					workItems = [][]*raftpb.Entry{{entry}, {configEntry}}
				}

				epoch := setup.fsm.BloomFilters.Epoch()
				result := make(chan error, 1)
				go func() {
					for _, entries := range workItems {
						decoded, err := state.DecodeEntries(entries)
						if err == nil {
							err = setup.applier.applyDecodedEntriesToFSM(ctx, setup.stop, setup.confState, nil, decoded)
						}
						if err != nil {
							result <- err

							return
						}
					}
					result <- nil
				}()

				previous := <-setup.applier.commitCh
				synctest.Wait()
				// Assert after servicing the commits so a failure cannot hang the applier.
				epochBeforeCommit := setup.fsm.BloomFilters.Epoch()
				require.NoError(t, setup.fsm.CommitPreparedBatch(ctx, previous.prepared))
				previous.done <- nil
				synctest.Wait()
				if epochBeforeCommit == epoch {
					policyCommit := <-setup.applier.commitCh
					require.NoError(t, setup.fsm.CommitPreparedBatch(ctx, policyCommit.prepared))
					policyCommit.done <- nil
				}

				require.Equal(t, epoch, epochBeforeCommit, "the rebuild started before the previous write was committed")
				require.True(t, listLedgerContains(setup.store, "before-bloom-resize"))
				require.NoError(t, <-result)
				require.NoError(t, setup.applier.waitPendingCommit(ctx))
				require.Greater(t, setup.fsm.BloomFilters.Epoch(), epoch)
				require.False(t, setup.fsm.BloomFilters.IsReady())
			})
		})
	}
}
