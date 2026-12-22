package membership

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestWriteConfChangeRejectsRemovalWithoutContext(t *testing.T) {
	t.Parallel()

	m := newTestMembership(t)
	identity := fixedInstanceID(9)
	require.NoError(t, m.Set(9, "peer:7777", "peer:8888", identity, nil))
	original := m.PeerAddresses()
	data, err := proto.Marshal(&raftpb.ConfChangeV2{Changes: []*raftpb.ConfChangeSingle{{
		Type: new(raftpb.ConfChangeRemoveNode), NodeId: new(uint64(9)),
	}}})
	require.NoError(t, err)

	err = ValidateConfChange(&raftpb.Entry{Type: new(raftpb.EntryConfChangeV2), Data: data}, nil)
	require.ErrorContains(t, err, "ConfChange removal for peer 9 has no context")

	require.Equal(t, original, m.PeerAddresses())
}
