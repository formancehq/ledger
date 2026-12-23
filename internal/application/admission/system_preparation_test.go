package admission

import (
	"crypto/ed25519"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
	"github.com/formancehq/ledger/v3/pkg/actions"
)

func TestCheckpointReadParityAfterBatchDelete(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())
	create := &servicepb.Request{Type: &servicepb.Request_CreateQueryCheckpoint{CreateQueryCheckpoint: &servicepb.CreateQueryCheckpointRequest{}}}
	first, err := h.admission.Admit(ctx, numscriptReplayBatch("checkpoint-create", create))
	require.NoError(t, err)
	require.Len(t, first.Logs, 1)
	id := first.Logs[0].GetPayload().GetCreatedQueryCheckpoint().GetCheckpointId()
	require.NotZero(t, id)
	remove := &servicepb.Request{Type: &servicepb.Request_DeleteQueryCheckpoint{DeleteQueryCheckpoint: &servicepb.DeleteQueryCheckpointRequest{CheckpointId: id}}}

	result, err := h.admission.Admit(ctx, numscriptReplayBatch("checkpoint-replace", remove, create))
	require.NoError(t, err)
	require.Len(t, result.Logs, 2)
	require.Equal(t, id, result.Logs[0].GetPayload().GetDeletedQueryCheckpoint().GetCheckpointId())
	require.Greater(t, result.Logs[1].GetPayload().GetCreatedQueryCheckpoint().GetCheckpointId(), id)

	orders := h.proposals[len(h.proposals)-1].GetBatch().GetOrders()
	var presence, capacity domain.PreparationReadJournal
	require.Nil(t, domain.ObserveSystemRead(&presence, domain.CheckpointPresenceRead(id), "", true))
	require.Nil(t, domain.ObserveCheckpointCapacity(&capacity, 10, 0))
	require.Equal(t, presence.Reads(), orders[0].GetTechnical().GetPreparationReadJournal().GetReads())
	require.Equal(t, capacity.Reads(), orders[1].GetTechnical().GetPreparationReadJournal().GetReads())
}

func TestSigningKeyReadParityAcrossCascade(t *testing.T) {
	t.Parallel()
	h := newMetadataReplayHarness(t)
	ctx := attributedTestContext(t.Context())
	register := func(id string, public ed25519.PublicKey) *servicepb.Request {
		return &servicepb.Request{Type: &servicepb.Request_RegisterSigningKey{RegisterSigningKey: &servicepb.RegisterSigningKeyRequest{
			KeyId: id, PublicKey: public,
		}}}
	}
	root, private := generateTestKeyPair(t)
	child, _ := generateTestKeyPair(t)
	_, err := h.admission.Admit(ctx, numscriptReplayBatch("signing-bootstrap", register("root", root)))
	require.NoError(t, err)

	revoke := &servicepb.Request{Type: &servicepb.Request_RevokeSigningKey{RevokeSigningKey: &servicepb.RevokeSigningKeyRequest{KeyId: "root", Cascade: true}}}
	request, err := actions.SignBatch(&servicepb.ApplyBatch{
		IdempotencyKey: "signing-cascade",
		Requests:       []*servicepb.Request{register("child", child), revoke},
	}, "root", private)
	require.NoError(t, err)
	result, err := h.admission.Admit(ctx, request)
	require.NoError(t, err)
	require.Len(t, result.Logs, 2)
	require.Equal(t, []string{"child"}, result.Logs[1].GetPayload().GetRevokeSigningKey().GetCascadedKeyIds())
	require.Equal(t, "child", result.Logs[0].GetPayload().GetRegisterSigningKey().GetKeyId())

	orders := h.proposals[len(h.proposals)-1].GetBatch().GetOrders()
	var cascade, absence domain.PreparationReadJournal
	require.Nil(t, domain.ObserveSystemRead(&absence, domain.SigningKeyPresenceRead("child"), "", false))
	require.Nil(t, domain.ObserveSigningKeyCascade(&cascade, "root", []string{"child"}))
	require.Equal(t, absence.Reads(), orders[0].GetTechnical().GetPreparationReadJournal().GetReads())
	require.Equal(t, cascade.Reads(), orders[1].GetTechnical().GetPreparationReadJournal().GetReads())
}
