package membership

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	logging "github.com/formancehq/go-libs/v5/pkg/observe/log"
)

func fixedInstanceID(pattern byte) []byte {
	out := make([]byte, 16)
	for i := range out {
		out[i] = pattern
	}

	return out
}

// TestWriteConfChange_RemoveNodeWithoutIdentityFailsLoudly pins the universal
// member-identity invariant at deterministic FSM apply. A committed removal
// without instance_id is impossible and must not silently skip its tombstone.
func TestWriteConfChange_RemoveNodeWithoutIdentityFailsLoudly(t *testing.T) {
	t.Parallel()

	instanceID := fixedInstanceID(0xAA)

	m, err := NewMembership(nil, noopTransport{}, noopPool{}, testSelfNodeID, fixedInstanceID(0x42), logging.Testing(), NoopClusterPolicyProvider)
	require.NoError(t, err)
	require.NoError(t, m.Set(3, "pod-2:7777", "pod-2:8888", instanceID, nil))
	ccCtx, err := MarshalConfChangeContext(ConfChangeContext{ProposalID: "remove-3"})
	require.NoError(t, err)

	cc := &raftpb.ConfChangeV2{
		Changes: []*raftpb.ConfChangeSingle{{
			Type:   new(raftpb.ConfChangeRemoveNode),
			NodeId: proto.Uint64(3),
		}},
		Context: ccCtx,
	}
	data, err := proto.Marshal(cc)
	require.NoError(t, err)

	entry := &raftpb.Entry{Type: new(raftpb.EntryConfChangeV2), Data: data}

	require.ErrorContains(t, ValidateConfChange(entry, nil), "invariant: ConfChange for peer 3 has invalid identity")
	require.Equal(t, ConfChangeContext{
		RaftAddress: "pod-2:7777", ServiceAddress: "pod-2:8888", InstanceID: instanceID,
	}, m.PeerAddresses()[3])
}

func TestWriteConfChange_AddLearnerWithoutIdentityFailsLoudly(t *testing.T) {
	t.Parallel()

	m, err := NewMembership(nil, noopTransport{}, noopPool{}, testSelfNodeID, fixedInstanceID(0x42), logging.Testing(), NoopClusterPolicyProvider)
	require.NoError(t, err)

	cc := &raftpb.ConfChangeV2{
		Changes: []*raftpb.ConfChangeSingle{{
			Type:   new(raftpb.ConfChangeAddLearnerNode),
			NodeId: proto.Uint64(3),
		}},
	}
	data, err := proto.Marshal(cc)
	require.NoError(t, err)

	err = ValidateConfChange(&raftpb.Entry{Type: new(raftpb.EntryConfChangeV2), Data: data}, nil)
	require.ErrorContains(t, err, "has no payload")
	require.Empty(t, m.PeerAddresses())
}
