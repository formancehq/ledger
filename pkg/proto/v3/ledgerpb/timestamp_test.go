package ledgerpb

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTimestampRoundsBeforeRejectingPreEpochValues(t *testing.T) {
	t.Parallel()

	var timestamp Timestamp
	require.NoError(t, json.Unmarshal([]byte(`"1969-12-31T23:59:59.999999999Z"`), &timestamp))
	require.Zero(t, timestamp.GetData())
	require.ErrorIs(t, json.Unmarshal([]byte(`"1969-12-31T23:59:59.999999Z"`), &timestamp), ErrTimestampBeforeEpoch)
}
