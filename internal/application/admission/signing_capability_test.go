package admission

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/infra/capabilities"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func TestCollectPreloadNeedsSelectsSigningCapabilityAfterActivation(t *testing.T) {
	t.Parallel()
	order := &raftcmdpb.Order{Type: &raftcmdpb.Order_SystemScoped{SystemScoped: &raftcmdpb.SystemScopedOrder{
		Payload: &raftcmdpb.SystemScopedOrder_RegisterSigningKey{RegisterSigningKey: &raftcmdpb.RegisterSigningKeyOrder{KeyId: "key"}},
	}}}
	admission := new(Admission)
	before := &preparedBatchOrders{orders: []*raftcmdpb.Order{order}}
	admission.collectPreloadNeeds(before, nil, []capabilities.CapabilityID{capabilities.StrictAccountTypes})
	require.Empty(t, before.requiredCapabilities)
	after := &preparedBatchOrders{orders: []*raftcmdpb.Order{order}}
	admission.collectPreloadNeeds(after, nil, []capabilities.CapabilityID{capabilities.StrictAccountTypes, capabilities.StrictSigningKeyCreate})
	require.Equal(t, []uint32{uint32(capabilities.StrictSigningKeyCreate)}, after.requiredCapabilities)
}
