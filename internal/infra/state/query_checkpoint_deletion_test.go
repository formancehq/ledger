package state

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/query"
)

func TestQueryCheckpointDeletionCleanup(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{"one proposal", "two entries in one commit", "pipelined commits", "rejected proposal"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			machine, store, _ := newTestMachine(t)
			create := func(raftIndex uint64) uint64 {
				t.Helper()
				order := &raftcmdpb.Order{Type: &raftcmdpb.Order_SystemScoped{SystemScoped: &raftcmdpb.SystemScopedOrder{
					Payload: &raftcmdpb.SystemScopedOrder_CreateQueryCheckpoint{
						CreateQueryCheckpoint: &raftcmdpb.CreateQueryCheckpointOrder{},
					},
				}}}
				result, err := machine.ApplyEntries(ctx, store, makeEntry(t, raftIndex, makeProposal(raftIndex, order)))
				require.NoError(t, err)
				require.NoError(t, result.Results[0].Error)
				id := result.QueryCheckpointID
				require.NotZero(t, id)
				_, err = store.CreateQueryCheckpoint(id)
				require.NoError(t, err)
				require.DirExists(t, store.QueryCheckpointMainDir(id))

				return id
			}
			remove := func(id uint64) *raftcmdpb.Order {
				return &raftcmdpb.Order{Type: &raftcmdpb.Order_SystemScoped{SystemScoped: &raftcmdpb.SystemScopedOrder{
					Payload: &raftcmdpb.SystemScopedOrder_DeleteQueryCheckpoint{
						DeleteQueryCheckpoint: &raftcmdpb.DeleteQueryCheckpointOrder{CheckpointId: id},
					},
				}}}
			}
			prepare := func(entries ...*raftpb.Entry) *PreparedBatch {
				t.Helper()
				batch, err := machine.PrepareEntries(ctx, store, entries...)
				require.NoError(t, err)
				t.Cleanup(func() { batch.Close() })

				return batch
			}
			commit := func(batch *PreparedBatch) {
				t.Helper()
				require.NoError(t, machine.CommitPreparedBatch(ctx, batch))
			}
			dir := func(id uint64) string { return filepath.Dir(store.QueryCheckpointMainDir(id)) }

			first, second, third := create(1), create(2), create(3)
			switch mode {
			case "one proposal":
				batch := prepare(makeEntry(t, 4, makeProposal(4, remove(first), remove(second))))
				require.NoError(t, batch.Result.Results[0].Error)
				require.Len(t, batch.Result.Results[0].Logs, 2)
				require.DirExists(t, dir(first))
				require.DirExists(t, dir(second))
				commit(batch)
			case "two entries in one commit":
				batch := prepare(
					makeEntry(t, 4, makeProposal(4, remove(first))),
					makeEntry(t, 5, makeProposal(5, remove(second))),
				)
				for _, result := range batch.Result.Results {
					require.NoError(t, result.Error)
				}
				commit(batch)
			case "pipelined commits":
				batch := prepare(makeEntry(t, 4, makeProposal(4, remove(first), remove(second))))
				require.NoError(t, batch.Result.Results[0].Error)
				following := prepare(makeEntry(t, 5, makeProposal(5, remove(third))))
				require.NoError(t, following.Result.Results[0].Error)
				commit(batch)
				require.NoDirExists(t, dir(first))
				require.NoDirExists(t, dir(second))
				require.DirExists(t, dir(third))
				commit(following)
				require.NoDirExists(t, dir(third))
			case "rejected proposal":
				batch := prepare(makeEntry(t, 4, makeProposal(4, remove(first), remove(first))))
				var rejected *domain.ErrCheckpointNotFound
				require.ErrorAs(t, batch.Result.Results[0].Error, &rejected)
				require.Equal(t, first, rejected.CheckpointID)
				commit(batch)
				require.DirExists(t, dir(first))
				require.DirExists(t, dir(second))
			}

			handle, err := store.NewReadHandle()
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, handle.Close()) })
			rows, err := query.ListQueryCheckpoints(handle)
			require.NoError(t, err)
			switch mode {
			case "rejected proposal":
				require.Len(t, rows, 3)
			case "pipelined commits":
				require.Empty(t, rows)
			default:
				require.Len(t, rows, 1)
				require.Equal(t, third, rows[0].GetCheckpointId())
				require.NoDirExists(t, dir(first))
				require.NoDirExists(t, dir(second))
			}
		})
	}
}
