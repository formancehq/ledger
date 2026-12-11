package admission

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/infra/health"
	ledgerproto "github.com/formancehq/ledger/v3/internal/proto"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

func TestCheckQueryCheckpointProjectionReady(t *testing.T) {
	t.Parallel()

	checkpoint := &servicepb.Request{Type: &servicepb.Request_CreateQueryCheckpoint{
		CreateQueryCheckpoint: &servicepb.CreateQueryCheckpointRequest{},
	}}
	nonCheckpoint := &servicepb.Request{Type: &servicepb.Request_CreateLedger{
		CreateLedger: &servicepb.CreateLedgerRequest{Name: "ledger"},
	}}

	for _, tc := range []struct {
		name       string
		reqs       []*servicepb.Request
		disabled   bool
		rebuilding bool
		wantReason string
		wantKind   ledgerproto.ErrorKind
	}{
		{name: "ready", reqs: []*servicepb.Request{checkpoint}},
		{name: "disabled", reqs: []*servicepb.Request{checkpoint}, disabled: true, wantReason: domain.ErrReasonAuditDisabled, wantKind: ledgerproto.KindPrecondition},
		{name: "rebuilding", reqs: []*servicepb.Request{checkpoint}, rebuilding: true, wantReason: domain.ErrReasonIndexBuilding, wantKind: ledgerproto.KindUnavailable},
		{name: "mixed batch", reqs: []*servicepb.Request{nonCheckpoint, checkpoint}, disabled: true, wantReason: domain.ErrReasonAuditDisabled, wantKind: ledgerproto.KindPrecondition},
		{name: "unrelated request", reqs: []*servicepb.Request{nonCheckpoint}, disabled: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			a := &Admission{auditProjectionState: func() (bool, bool) {
				return tc.disabled, tc.rebuilding
			}}
			err := a.checkQueryCheckpointProjectionReady(tc.reqs)
			if tc.wantReason == "" {
				require.NoError(t, err)

				return
			}

			var describable domain.Describable
			require.ErrorAs(t, err, &describable)
			require.Equal(t, tc.wantReason, describable.Reason())
			require.Equal(t, tc.wantKind, describable.Kind())
		})
	}
}

func TestWithAuditProjectionStateConfiguresAdmission(t *testing.T) {
	t.Parallel()

	a := &Admission{}
	WithAuditProjectionState(func() (bool, bool) { return true, false })(a)
	disabled, rebuilding := a.auditProjectionState()
	require.True(t, disabled)
	require.False(t, rebuilding)
}

func TestAdmitRejectsCheckpointWhenAuditProjectionIsUnavailable(t *testing.T) {
	t.Parallel()

	store := createTestStore(t)
	a, _ := createTestAdmission(t, store)
	writeGate := health.NewMockWriteGate(gomock.NewController(t))
	writeGate.EXPECT().CheckWritesAllowed().Return(nil)
	a.writeGate = writeGate
	WithAuditProjectionState(func() (bool, bool) { return false, true })(a)

	_, err := a.Admit(attributedTestContext(context.Background()), &servicepb.ApplyRequest{
		Variant: &servicepb.ApplyRequest_Unsigned{Unsigned: &servicepb.ApplyBatch{Requests: []*servicepb.Request{{
			Type: &servicepb.Request_CreateQueryCheckpoint{
				CreateQueryCheckpoint: &servicepb.CreateQueryCheckpointRequest{},
			},
		}}}},
	})

	var building *domain.ErrIndexBuilding
	require.ErrorAs(t, err, &building)
	require.Contains(t, building.Index, "audit")
}

func TestAdmitRejectsMaintenanceBeforeCheckpointProjectionReadiness(t *testing.T) {
	t.Parallel()

	store := createTestStore(t)
	a, _ := createTestAdmissionWithReader(t, store, nil)
	a.sharedState.SetMaintenanceMode(true)
	WithAuditProjectionState(func() (bool, bool) { return false, true })(a)

	_, err := a.Admit(attributedTestContext(t.Context()), &servicepb.ApplyRequest{
		Variant: &servicepb.ApplyRequest_Unsigned{Unsigned: &servicepb.ApplyBatch{Requests: []*servicepb.Request{{
			Type: &servicepb.Request_CreateQueryCheckpoint{
				CreateQueryCheckpoint: &servicepb.CreateQueryCheckpointRequest{},
			},
		}}}},
	})

	require.ErrorIs(t, err, ErrMaintenanceMode)
}

func TestAdmitRejectsAppliedDrainBeforePreload(t *testing.T) {
	t.Parallel()
	store := createTestStore(t)
	a, _ := createTestAdmissionWithReader(t, store, nil)
	a.sharedState.SetDrain("epoch-one", 42)
	WithAuditProjectionState(func() (bool, bool) { return false, true })(a)
	_, err := a.Admit(attributedTestContext(t.Context()), &servicepb.ApplyRequest{
		Variant: &servicepb.ApplyRequest_Unsigned{Unsigned: &servicepb.ApplyBatch{Requests: []*servicepb.Request{{
			Type: &servicepb.Request_CreateQueryCheckpoint{CreateQueryCheckpoint: &servicepb.CreateQueryCheckpointRequest{}},
		}}}},
	})
	require.ErrorIs(t, err, ErrMaintenanceMode)
}
