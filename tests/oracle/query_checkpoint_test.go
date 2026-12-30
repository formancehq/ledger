//go:build antithesis

package oracle

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/tests/oracle/oracletest"
)

func createCheckpointRequest() *servicepb.Request {
	return &servicepb.Request{Type: &servicepb.Request_CreateQueryCheckpoint{CreateQueryCheckpoint: &servicepb.CreateQueryCheckpointRequest{}}}
}
func deleteCheckpointRequest(id uint64) *servicepb.Request {
	return &servicepb.Request{Type: &servicepb.Request_DeleteQueryCheckpoint{DeleteQueryCheckpoint: &servicepb.DeleteQueryCheckpointRequest{CheckpointId: id}}}
}
func scheduleCheckpointRequest(cron string) *servicepb.Request {
	return &servicepb.Request{Type: &servicepb.Request_SetQueryCheckpointSchedule{SetQueryCheckpointSchedule: &servicepb.SetQueryCheckpointScheduleRequest{Cron: cron}}}
}
func TestGlobalState_QueryCheckpointLifecycle(t *testing.T) {
	t.Parallel()
	base := NewGlobalState().WithQueryCheckpointLimit(1)
	created := base.Apply(keyedBulk("create", createCheckpointRequest()))
	require.True(t, created.OK)
	require.Equal(t, uint64(1), created.Orders[0].CheckpointID)
	require.Equal(t, []uint64{1}, created.State.QueryCheckpointIDs())
	require.Empty(t, base.QueryCheckpointIDs())
	require.NotEqual(t, base.Fingerprint(), created.State.Fingerprint())
	replay := created.State.Apply(keyedBulk("create", createCheckpointRequest()))
	require.True(t, replay.OK)
	require.Equal(t, created.State.Fingerprint(), replay.State.Fingerprint())
	require.Equal(t, uint64(1), replay.Orders[0].CheckpointID)
	limited := created.State.Apply(bulkOf(createCheckpointRequest()))
	require.False(t, limited.OK)
	require.Equal(t, domain.ErrReasonCheckpointLimitReached, limited.Reason)
	require.Equal(t, created.State.Fingerprint(), limited.State.Fingerprint())
	deleted := created.State.Apply(keyedBulk("delete", deleteCheckpointRequest(1)))
	require.True(t, deleted.OK)
	require.Empty(t, deleted.State.QueryCheckpointIDs())
	require.Equal(t, []uint64{1}, created.State.QueryCheckpointIDs())
	require.True(t, deleted.State.Apply(keyedBulk("delete", deleteCheckpointRequest(1))).OK)
	absent := deleted.State.Apply(bulkOf(deleteCheckpointRequest(1)))
	require.Equal(t, domain.ErrReasonCheckpointNotFound, absent.Reason)
	second := deleted.State.Apply(bulkOf(createCheckpointRequest()))
	require.True(t, second.OK)
	require.Equal(t, uint64(2), second.Orders[0].CheckpointID)
	require.Equal(t, uint64(1), second.State.QueryCheckpointLimit())
}
func TestGlobalState_QueryCheckpointAtomicityAndSchedule(t *testing.T) {
	t.Parallel()
	base := NewGlobalState().WithQueryCheckpointLimit(1)
	rejected := base.Apply(bulkOf(createCheckpointRequest(), createCheckpointRequest()))
	require.False(t, rejected.OK)
	require.Equal(t, base.Fingerprint(), rejected.State.Fingerprint())
	require.Equal(t, uint64(1), rejected.State.Apply(bulkOf(createCheckpointRequest())).Orders[0].CheckpointID)
	set := base.Apply(bulkOf(scheduleCheckpointRequest("0 0 1 1 *")))
	require.True(t, set.OK)
	require.Equal(t, "0 0 1 1 *", set.State.QueryCheckpointSchedule())
	require.Empty(t, base.QueryCheckpointSchedule())
	require.NotEqual(t, base.Fingerprint(), set.State.Fingerprint())
	invalid := set.State.Apply(bulkOf(scheduleCheckpointRequest("invalid")))
	require.Equal(t, domain.ErrReasonInvalidCronExpression, invalid.Reason)
	require.Equal(t, set.State.Fingerprint(), invalid.State.Fingerprint())
	del := &servicepb.Request{Type: &servicepb.Request_DeleteQueryCheckpointSchedule{DeleteQueryCheckpointSchedule: &servicepb.DeleteQueryCheckpointScheduleRequest{}}}
	cleared := set.State.Apply(bulkOf(del, del))
	require.True(t, cleared.OK)
	require.Empty(t, cleared.State.QueryCheckpointSchedule())
	require.Equal(t, base.Fingerprint(), cleared.State.Fingerprint())
	require.NotEqual(t, base.Fingerprint(), base.WithQueryCheckpointLimit(2).Fingerprint())
	require.Equal(t, domain.ErrReasonCheckpointIDRequired, base.Apply(bulkOf(deleteCheckpointRequest(0))).Reason)
}

func TestGlobalState_QueryCheckpointMixedBulk(t *testing.T) {
	t.Parallel()
	base := NewGlobalState().WithQueryCheckpointLimit(1)
	committed := base.Apply(bulkOf(oracletest.AddTypeReq("T"), createCheckpointRequest()))
	require.True(t, committed.OK)
	require.True(t, committed.State.QueryCheckpointExists(1))
	require.Equal(t, 1, committed.State.Ledger("L").logs.Len())
	require.Len(t, committed.State.ledgers, 1)
	rejected := base.Apply(bulkOf(oracletest.AddTypeReq("T"), oracletest.AddTypeReq("T"), createCheckpointRequest()))
	require.False(t, rejected.OK)
	require.Equal(t, domain.ErrReasonAccountTypeAlreadyExists, rejected.Reason)
	require.Equal(t, base.Fingerprint(), rejected.State.Fingerprint())
	require.Empty(t, rejected.State.QueryCheckpointIDs())
	require.True(t, rejected.State.Ledger("L").IsEmpty())
}

func TestGlobalState_QueryCheckpointStates(t *testing.T) {
	t.Parallel()
	before := NewGlobalState().Apply(bulkOf(oracletest.TxReqForce("world", "a", "USD", 1, true)))
	require.True(t, before.OK)
	created := before.State.Apply(bulkOf(createCheckpointRequest()))
	require.True(t, created.OK)
	after := created.State.Apply(bulkOf(oracletest.TxReqForce("world", "b", "USD", 2, true)))
	require.True(t, after.OK)
	live := after.State

	frozen, ok := live.QueryCheckpointState(1)
	require.True(t, ok)
	require.Equal(t, 1, frozen.Ledger("L").Txs().Len(), "the checkpoint keeps the state before its creation")
	require.Equal(t, 2, live.Ledger("L").Txs().Len())
	require.Empty(t, frozen.QueryCheckpointIDs(), "the registry is not part of the frozen state")
	_, ok = live.QueryCheckpointState(2)
	require.False(t, ok)

	deleted := live.Apply(bulkOf(deleteCheckpointRequest(1)))
	require.True(t, deleted.OK)
	require.False(t, deleted.State.QueryCheckpointExists(1))
	kept, ok := deleted.State.QueryCheckpointState(1)
	require.True(t, ok, "a lagging replica still serves a deleted checkpoint")
	require.Equal(t, frozen.Fingerprint(), kept.Fingerprint())

	// Same live state, different frozen state: the serializations must stay
	// distinct candidate bases.
	txFirst := NewGlobalState().Apply(bulkOf(oracletest.TxReqForce("world", "a", "USD", 1, true))).State.Apply(bulkOf(createCheckpointRequest())).State
	createFirst := NewGlobalState().Apply(bulkOf(createCheckpointRequest())).State.Apply(bulkOf(oracletest.TxReqForce("world", "a", "USD", 1, true))).State
	require.Equal(t, txFirst.Ledger("L").Fingerprint(), createFirst.Ledger("L").Fingerprint())
	require.NotEqual(t, txFirst.Fingerprint(), createFirst.Fingerprint())
}

func TestGlobalState_CheckpointLearnsItsOwnBulk(t *testing.T) {
	t.Parallel()
	state := NewGlobalState()
	for round := uint64(1); round <= 20; round++ {
		res := state.Apply(bulkOf(oracletest.TxReqForce("world", "a", "USD", 1, true), createCheckpointRequest()))
		require.True(t, res.OK)
		state = res.State
		stamp := &commonpb.Timestamp{Data: round}
		state.LearnTxStamps("L", round, stamp, stamp, nil)

		frozen, ok := state.QueryCheckpointState(round)
		require.True(t, ok)
		require.Equal(t, int(round), frozen.Ledger("L").Txs().Len())
		for id := range round {
			require.Equal(t, id+1, frozen.Ledger("L").Txs().Get(int(id)).Timestamp().GetData(),
				"checkpoint %d holds the stamp of transaction %d", round, id+1)
		}

		deleted := state.Apply(bulkOf(deleteCheckpointRequest(round)))
		require.True(t, deleted.OK)
		state = deleted.State
	}

	stamp := &commonpb.Timestamp{Data: 99}
	res := state.Apply(bulkOf(oracletest.TxReqForce("world", "a", "USD", 1, true)))
	require.True(t, res.OK)
	state = res.State
	before, _ := state.QueryCheckpointState(20)
	state.LearnTxStamps("L", 21, stamp, stamp, nil)
	after, _ := state.QueryCheckpointState(20)
	require.Equal(t, before.Fingerprint(), after.Fingerprint(), "a checkpoint frozen before the transaction does not learn it")
}

func TestGlobalState_CheckpointCreationPlacement(t *testing.T) {
	t.Parallel()
	tx := func(dest string) *servicepb.Request { return oracletest.TxReqForce("world", dest, "USD", 1, true) }

	mixed := NewGlobalState().Apply(bulkOf(tx("a"), tx("b"), createCheckpointRequest()))
	require.True(t, mixed.OK)
	frozen, ok := mixed.State.QueryCheckpointState(1)
	require.True(t, ok)
	require.Equal(t, 2, frozen.Ledger("L").Txs().Len(), "the checkpoint holds the orders before it in its own bulk")

	for name, reqs := range map[string][]*servicepb.Request{
		"first":  {createCheckpointRequest(), tx("a")},
		"middle": {tx("a"), createCheckpointRequest(), tx("b")},
		"twice":  {createCheckpointRequest(), createCheckpointRequest()},
	} {
		refused := NewGlobalState().Apply(keyedBulk(name, reqs...))
		require.False(t, refused.OK, name)
		require.Equal(t, ReasonCheckpointOrderNotLast, refused.Reason, name)
		require.Equal(t, uint64(1), refused.State.NextQueryCheckpointID(), name)
		require.Zero(t, refused.State.Ledger("L").Txs().Len(), name)
	}
}
