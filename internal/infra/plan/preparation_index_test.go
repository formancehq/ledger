package plan

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/attributes"
	"github.com/formancehq/ledger/v3/internal/proto/raftcmdpb"
	"github.com/formancehq/ledger/v3/internal/storage/dal"
)

func TestPreparationCoverageIndexUsesFinalPlanPositions(t *testing.T) {
	t.Parallel()
	key := domain.LedgerKey{Name: "indexed"}
	budget := domain.PreparationReadBudget{IndexAttributes: true}
	journal := budget.NewJournal()
	require.NoError(t, domain.ObserveBoundaryPresence(&journal, key.Name, true))
	original := [][][]byte{journal.Reads()}
	needs := NewCoverage()
	id, tag := attributes.MakeKey(key.Bytes())
	ledger := &raftcmdpb.AttributeCoverage{
		Id: &raftcmdpb.AttributeID{Id: id[:], Tag: tag}, AttrCode: uint32(dal.SubAttrLedger),
	}
	boundary := &raftcmdpb.AttributeCoverage{
		Id: &raftcmdpb.AttributeID{Id: id[:], Tag: tag}, AttrCode: uint32(dal.SubAttrBoundary),
	}
	needs.Add(dal.SubAttrLedger, key.Bytes())
	needs.Add(dal.SubAttrBoundary, key.Bytes())
	wire := &raftcmdpb.OperationJournal{Preparation: &raftcmdpb.PreparationReadJournal{}}
	build := &BuildResult{aggregate: needs, operations: []WriteOperation{{
		Coverage: needs, Target: wire, originalReads: original[0],
	}}}
	plans := []*raftcmdpb.AttributeCoverage{ledger, boundary}
	require.NoError(t, build.applyBits(nil, plans))
	entry := wire.GetPreparation().GetReads()[0]
	require.Equal(t, byte(1), entry[0])
	require.Equal(t, []byte{1}, wire.GetAdditionalAccesses())

	plans = []*raftcmdpb.AttributeCoverage{boundary, ledger}
	require.NoError(t, build.applyBits(nil, plans))
	entry = wire.GetPreparation().GetReads()[0]
	require.Equal(t, byte(0), entry[0])
	require.Equal(t, []byte{2}, wire.GetAdditionalAccesses())
	require.Equal(t, original[0][0][8:16], entry[1:])

	onlyLedger := NewCoverage()
	onlyLedger.Add(dal.SubAttrLedger, key.Bytes())
	build.operations[0].Coverage = onlyLedger
	require.ErrorContains(t, build.applyBits(nil, plans), "preparation read 0 is missing coverage")
}
