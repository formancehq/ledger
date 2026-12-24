package raftcmdpb

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestOrderTechnicalRC7WireLayout(t *testing.T) {
	t.Parallel()

	wire := []byte{
		0x12, 0x0a, // journal = 2
		0x0a, 0x01, 0x01, // additional_accesses = 1
		0x12, 0x05, 0x0a, 0x01, 0x06, 0x10, 0x01, // preparation = 2
	}
	expected := &OrderTechnical{Journal: &OperationJournal{
		AdditionalAccesses: []byte{1},
		Preparation:        &PreparationReadJournal{Reads: [][]byte{{6}}, Outcome: PreparationReadJournal_VERIFY_PREPARATION_FAILURE},
	}}
	standard := &OrderTechnical{}
	require.NoError(t, proto.Unmarshal(wire, standard))
	require.True(t, proto.Equal(expected, standard))
	fast := &OrderTechnical{}
	require.NoError(t, fast.UnmarshalVT(wire))
	require.True(t, proto.Equal(expected, fast))
	encoded, err := expected.MarshalVT()
	require.NoError(t, err)
	require.Equal(t, wire, encoded)
}

func TestOperationJournalDerivesOnlyDeclaredAccesses(t *testing.T) {
	t.Parallel()
	journal := &OperationJournal{
		AdditionalAccesses: []byte{1 << 2},
		Preparation: &PreparationReadJournal{Reads: [][]byte{
			{1, 0, 0, 0, 0, 0, 0, 0, 0},
			{1, 1, 0, 0, 0, 0, 0, 0, 0}, // repeated observation
			make([]byte, 16),            // system observation
			{7, 0, 0, 0, 0, 0, 0, 0, 0}, // outside the final plan
			{0},                         // malformed
		}},
	}
	var scratch []byte
	require.Equal(t, []byte{1<<1 | 1<<2}, journal.AccessBits(&scratch, 4))
	require.Equal(t, []byte{1 << 2}, journal.GetAdditionalAccesses())
	other := &OperationJournal{Preparation: &PreparationReadJournal{Reads: [][]byte{
		{3, 0, 0, 0, 0, 0, 0, 0, 0},
	}}}
	require.Equal(t, []byte{1 << 3}, other.AccessBits(&scratch, 4), "the next order must not inherit previous accesses")
}
