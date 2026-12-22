//go:build e2e

package cluster

import (
	"context"
	"errors"
	"path/filepath"

	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	etcdwal "github.com/formancehq/ledger/v3/internal/storage/wal/etcdwal"
	"github.com/formancehq/ledger/v3/pkg/actions"
)

// addEventsSinkAction creates a request to add a named sink configuration.
func addEventsSinkAction(config *commonpb.SinkConfig) *servicepb.Request {
	return &servicepb.Request{
		Type: &servicepb.Request_AddEventsSink{
			AddEventsSink: &servicepb.AddEventsSinkRequest{
				Config: config,
			},
		},
	}
}

// listAllTransactions collects all transactions from the streaming RPC into a slice.
func listAllTransactions(ctx context.Context, client servicepb.BucketServiceClient, ledgerName string, pageSize uint32, afterTxID uint64, filters ...*commonpb.QueryFilter) ([]*commonpb.Transaction, error) {
	var filter *commonpb.QueryFilter
	if len(filters) > 0 {
		filter = filters[0]
	}

	return actions.ListTransactionsFiltered(ctx, client, ledgerName, pageSize, afterTxID, filter)
}

func latestRaftSnapshot(dir string) (*raftpb.Snapshot, error) {
	snapshots, err := etcdwal.ValidSnapshotEntriesForFormat(zap.NewNop(), filepath.Join(dir, "etcd"), nil)
	if err != nil {
		return nil, err
	}
	if len(snapshots) == 0 {
		return nil, errors.New("no committed snapshot in the WAL")
	}

	return snapshots[len(snapshots)-1], nil
}
