package admission

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

func TestAdmitRejectsCheckpointDuringMaintenance(t *testing.T) {
	t.Parallel()

	store := createTestStore(t)
	a, _ := createTestAdmissionWithReader(t, store, nil)
	a.sharedState.SetMaintenanceMode(true)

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
	_, err := a.Admit(attributedTestContext(t.Context()), &servicepb.ApplyRequest{
		Variant: &servicepb.ApplyRequest_Unsigned{Unsigned: &servicepb.ApplyBatch{Requests: []*servicepb.Request{{
			Type: &servicepb.Request_CreateQueryCheckpoint{CreateQueryCheckpoint: &servicepb.CreateQueryCheckpointRequest{}},
		}}}},
	})
	require.ErrorIs(t, err, ErrMaintenanceMode)
}

// Exercise both the scheduler's checkpoint-only request and a public mixed
// batch, through the same admission path and its ordinary proposal guards.
func TestAdmitProposesQueryCheckpoint(t *testing.T) {
	t.Parallel()

	for _, mixed := range []bool{false, true} {
		name := "scheduler"
		if mixed {
			name = "mixed batch"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			store := createTestStore(t)
			proposer := NewMockProposer(gomock.NewController(t))
			proposed := errors.New("checkpoint batch reached the proposer")
			proposer.EXPECT().Propose(gomock.Any(), gomock.Any()).Return(nil, proposed)
			a, _ := createTestAdmissionWithReader(t, store, proposer)
			var requests []*servicepb.Request
			if mixed {
				requests = append(requests, &servicepb.Request{Type: &servicepb.Request_CreateLedger{
					CreateLedger: &servicepb.CreateLedgerRequest{Name: "checkpoint-test"},
				}})
			}
			requests = append(requests, &servicepb.Request{Type: &servicepb.Request_CreateQueryCheckpoint{
				CreateQueryCheckpoint: &servicepb.CreateQueryCheckpointRequest{},
			}})
			_, err := a.Admit(attributedTestContext(t.Context()), servicepb.UnsignedApplyRequest("", requests...))
			require.ErrorIs(t, err, proposed)
		})
	}
}
