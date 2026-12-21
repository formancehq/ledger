package state

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/commonpb"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
)

// The replay occupies order slot zero but contributes no new log. The fresh
// log must still receive the annotation from slot one, not slot zero.
func TestAnnotateLogsKeepsOrderSlotsAcrossReplay(t *testing.T) {
	t.Parallel()
	buf, _, _ := newTestBuffer(t)
	replayed := domain.NewVolumeKey("test", "replayed", "USD", "")
	created := domain.NewVolumeKey("test", "created", "USD", "")

	buf.BeginOrder(0)
	buf.Volumes().Put(replayed, &raftcmdpb.VolumePair{})
	buf.BeginOrder(1)
	buf.Volumes().Put(created, &raftcmdpb.VolumePair{})

	fresh := sentinelLog(false)
	logs, err := buf.annotateLogs([]attributes.Update[domain.VolumeKey, *raftcmdpb.VolumePair]{
		{Key: replayed}, {Key: created},
	}, []*raftcmdpb.CreatedLogOrReference{
		{Type: &raftcmdpb.CreatedLogOrReference_ReferenceSequence{ReferenceSequence: 7}},
		{Type: &raftcmdpb.CreatedLogOrReference_CreatedLog{CreatedLog: fresh}},
	})
	require.NoError(t, err)
	require.Equal(t, []*commonpb.Log{fresh}, logs)
	require.Equal(t, []*commonpb.TouchedVolume{{Account: "created", Asset: "USD"}}, fresh.GetPayload().GetApply().GetLog().GetNewKeptVolumes())
}

func TestBuildNewVolumesByLogKeepsAssetDimension(t *testing.T) {
	t.Parallel()

	const ledger = "ledger-a"
	account := "accounts:multi"

	// created set contains only (account, USD) — the EUR cell is kept.
	created := map[volumeSetKey]struct{}{
		{Ledger: ledger, Account: account, Asset: "USD"}: {},
	}

	// Order 0 touches (account, EUR) — must NOT appear in the output.
	// Order 1 touches (account, USD) — must appear in out[1].
	perOrderVolumeKeys := [][]domain.VolumeKey{
		{{AccountKey: domain.AccountKey{LedgerName: ledger, Account: account}, Asset: "EUR"}},
		{{AccountKey: domain.AccountKey{LedgerName: ledger, Account: account}, Asset: "USD"}},
	}

	out := buildTouchedByLog(perOrderVolumeKeys, created)
	require.Len(t, out, 2)
	require.Empty(t, out[0], "order touching only existing assets must not appear in the touched set")
	require.Len(t, out[1], 1)
	require.Equal(t, account, out[1][0].GetAccount())
	require.Equal(t, "USD", out[1][0].GetAsset())
}
