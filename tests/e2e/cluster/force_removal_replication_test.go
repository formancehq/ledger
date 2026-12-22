//go:build e2e

package cluster

import (
	"path/filepath"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
	"go.opentelemetry.io/otel/metric/noop"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"

	"github.com/formancehq/ledger/v3/internal/infra/membership"
	"github.com/formancehq/ledger/v3/internal/proto/clusterpb"
	raftwal "github.com/formancehq/ledger/v3/internal/storage/wal"
	etcdwal "github.com/formancehq/ledger/v3/internal/storage/wal/etcdwal"
	"github.com/formancehq/ledger/v3/pkg/testserver"
	"github.com/formancehq/ledger/v3/tests/e2e/testutil"
)

var _ = Describe("Forced removal replication", func() {
	It("replicates the removed incarnation to a survivor through the retained Raft log", func() {
		// Keep the survivor's log available and disable the maintenance
		// trigger that could otherwise converge through a newer snapshot.
		maintenance := testserver.WithMaintenanceInterval(time.Hour)
		ctx, servers, _, leader := testutil.SetupMultiNodeCluster(3,
			testutil.WithNodeInstruments(0, maintenance),
			testutil.WithNodeInstruments(1, maintenance),
			testutil.WithNodeInstruments(2, maintenance),
		)
		source := servers[*leader-1]
		survivor := servers[*leader%3]
		target := servers[(*leader+1)%3]
		instance, err := raftwal.ReadInstanceID(target.WalDir)
		Expect(err).To(Succeed())
		Expect(instance).To(HaveLen(membership.InstanceIDLen))

		snapshotter, err := raftwal.NewSnapshotter(filepath.Join(survivor.WalDir, "snap"), logging.FromContext(ctx))
		Expect(err).To(Succeed())
		DeferCleanup(snapshotter.Close)
		priorSnapshot, err := snapshotter.Load()
		Expect(err).To(Succeed())
		priorIndex := priorSnapshot.GetMetadata().GetIndex()
		priorTerm := priorSnapshot.GetMetadata().GetTerm()

		testutil.StopNode(ctx, target)
		_, err = source.ClusterClient.RemoveNode(ctx, &clusterpb.RemoveNodeRequest{NodeId: target.NodeID, Force: true})
		Expect(err).To(Succeed())

		// With restart reconstruction, the physical snapshot keeps its own
		// configuration. Observe the confirming commit in the live WAL.
		Eventually(func(g Gomega) {
			log, err := etcdwal.OpenForRead(nil, filepath.Join(survivor.WalDir, "etcd"), &walpb.Snapshot{
				Index: &priorIndex, Term: &priorTerm,
			})
			g.Expect(err).To(Succeed())
			_, hard, entries, err := log.ReadAll()
			g.Expect(err).To(Succeed())
			g.Expect(countCommittedRemovals(g, entries, hard.GetCommit(), target.NodeID, instance)).To(Equal(1))
		}).WithTimeout(20 * time.Second).Should(Succeed())

		snap, err := snapshotter.Load()
		Expect(err).To(Succeed())
		Expect(snap.GetMetadata().GetIndex()).To(Equal(priorIndex))
		Expect(snap.GetMetadata().GetTerm()).To(Equal(priorTerm))
		Expect(snap.GetMetadata().GetConfState().GetVoters()).To(Equal(priorSnapshot.GetMetadata().GetConfState().GetVoters()))

		testutil.StopNode(ctx, survivor)
		log, err := raftwal.New(survivor.WalDir, logging.FromContext(ctx), noop.Meter{})
		Expect(err).To(Succeed())
		DeferCleanup(log.Close)
		hard, cs, err := log.InitialState()
		Expect(err).To(Succeed())
		Expect(cs.GetVoters()).To(ConsistOf(source.NodeID, survivor.NodeID))
		retired, err := log.IsRemoved(target.NodeID, instance)
		Expect(err).To(Succeed())
		Expect(retired).To(BeTrue(), "the survivor must recover the retirement from the WAL alone")
		Expect(log.PendingForcedRemovals()).To(BeEmpty())
		entries, err := log.Entries(priorIndex+1, hard.GetCommit()+1, ^uint64(0))
		Expect(err).To(Succeed())
		Expect(countCommittedRemovals(Default, entries, hard.GetCommit(), target.NodeID, instance)).To(Equal(1))
	})
})

func countCommittedRemovals(g Gomega, entries []*raftpb.Entry, commit, nodeID uint64, instance []byte) int {
	var matches int
	for _, entry := range entries {
		if entry.GetIndex() > commit {
			break
		}
		change, ok, err := membership.UnmarshalConfChangeV2(entry)
		g.Expect(err).To(Succeed())
		if !ok {
			continue
		}
		for _, single := range change.GetChanges() {
			if single.GetType() == raftpb.ConfChangeRemoveNode && single.GetNodeId() == nodeID {
				payload, err := membership.UnmarshalConfChangeContext(change.GetContext())
				g.Expect(err).To(Succeed())
				g.Expect(payload.InstanceID).To(Equal(instance))
				matches++
			}
		}
	}

	return matches
}
