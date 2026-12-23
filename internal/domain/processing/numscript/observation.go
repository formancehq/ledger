package numscript

import (
	"math/big"

	"github.com/holiman/uint256"

	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// BalanceFromVolume projects the two counters to the signed value the VM
// consumes. A nil result indicates that the caller did not load a full pair.
func BalanceFromVolume(volume raftcmdpb.VolumePairReader) *big.Int {
	if volume == nil || volume.GetInput() == nil || volume.GetOutput() == nil {
		return nil
	}

	var input, output uint256.Int
	volume.GetInput().IntoUint256(&input)
	volume.GetOutput().IntoUint256(&output)

	return new(big.Int).Sub(input.ToBig(), output.ToBig())
}

// MetadataObservation exposes the stored value verbatim. Index type hints do
// not participate, and a stored empty string is distinct from a missing row.
func MetadataObservation(value *commonpb.MetadataValue) (string, bool) {
	if value == nil {
		return "", false
	}

	return commonpb.MetadataValueToString(value), true
}
