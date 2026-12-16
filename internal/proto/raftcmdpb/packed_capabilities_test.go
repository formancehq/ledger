package raftcmdpb

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"
)

func TestProposalUnmarshalRejectsMalformedPackedCapabilities(t *testing.T) {
	t.Parallel()
	// The fixed32 payload is one byte; trailing bytes belong to another field.
	fields := (&Proposal{}).ProtoReflect().Descriptor().Fields()
	field := fields.ByName("required_capabilities").Number()
	malformed := protowire.AppendTag(nil, field, protowire.BytesType)
	malformed = protowire.AppendBytes(malformed, []byte{1})
	malformed = protowire.AppendTag(malformed, fields.ByName("predicted_index").Number(), protowire.Fixed64Type)
	malformed = protowire.AppendFixed64(malformed, 128)
	require.Error(t, new(Proposal).UnmarshalVT(malformed))

	valid := protowire.AppendTag(nil, field, protowire.BytesType)
	valid = protowire.AppendBytes(valid, protowire.AppendFixed32(nil, 7))
	proposal := new(Proposal)
	require.NoError(t, proposal.UnmarshalVT(valid))
	require.Equal(t, []uint32{7}, proposal.GetRequiredCapabilities())
}
