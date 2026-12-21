package state

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/pkg/kv"
	"github.com/formancehq/ledger/v3/internal/proto/auditpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

func TestNewVolumeCountsIncludesAssetsColorsAndDeletion(t *testing.T) {
	t.Parallel()
	buf, _, _ := newTestBuffer(t)
	buf.volumeUpdates = []attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]{
		{Key: domain.NewVolumeKey("a", "alice", "USD", "red")},
		{Key: domain.NewVolumeKey("a", "existing", "USD", ""), Old: kv.Some(&raftcmdpb.VolumePair{})},
		{Key: domain.NewVolumeKey("a", "alice", "USD", "blue")},
		{Key: domain.NewVolumeKey("a", "alice", "EUR", "")},
		{Key: domain.NewVolumeKey("deleted", "alice", "USD", "")},
	}
	buf.deletedLedgers = []string{"deleted"}
	require.Equal(t, []*auditpb.NewVolumeCount{{Ledger: "a", Count: 3}}, buf.NewVolumeCounts())
}
