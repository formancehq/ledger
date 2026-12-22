package raftcmdpb

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestOrderTechnicalRC7WireLayout(t *testing.T) {
	t.Parallel()

	wire := []byte{
		0x0a, 0x01, 0x01, // coverage_bits = 1
		0x12, 0x05, 0x0a, 0x01, 0x06, 0x10, 0x01, // preparation_read_journal = 2, reads = 1, outcome = 2
	}
	expected := &OrderTechnical{
		CoverageBits:           []byte{1},
		PreparationReadJournal: &PreparationReadJournal{Reads: [][]byte{{6}}, Outcome: PreparationReadJournal_VERIFY_PREPARATION_FAILURE},
	}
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

func TestPreparationReadJournalExpectedOutputsWireLayout(t *testing.T) {
	t.Parallel()

	fingerprint := bytes.Repeat([]byte{1}, 16)
	wire := append([]byte{0x22, 0x10}, fingerprint...) // READY is the default, expected_outputs = 4
	expected := &PreparationReadJournal{Outcome: PreparationReadJournal_READY, ExpectedOutputs: [][]byte{fingerprint}}
	var standard, fast PreparationReadJournal
	require.NoError(t, proto.Unmarshal(wire, &standard))
	require.NoError(t, fast.UnmarshalVT(wire))
	require.True(t, proto.Equal(expected, &standard))
	require.True(t, proto.Equal(expected, &fast))
	encoded, err := expected.MarshalVT()
	require.NoError(t, err)
	require.Equal(t, wire, encoded)
}
