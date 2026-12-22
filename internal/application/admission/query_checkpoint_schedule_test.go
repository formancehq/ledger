package admission

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/formancehq/ledger/v3/internal/domain"
	"github.com/formancehq/ledger/v3/internal/proto"
	"github.com/formancehq/ledger/v3/internal/proto/servicepb"
)

func TestAdmitQueryCheckpointSchedule(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		cron            string
		invalidDetails  string
		invalidTimeZone bool
	}{
		{cron: "0 0 31 2 *", invalidDetails: "schedule never fires"},
		{cron: "0 0 0 31 2 *", invalidDetails: "schedule never fires"},
		{cron: "@every 0s", invalidDetails: "schedule interval must be positive"},
		{cron: "@every -1h", invalidDetails: "schedule interval must be positive"},
		{cron: "TZ=UTC @every 0s", invalidDetails: "schedule interval must be positive"},
		{cron: "CRON_TZ=UTC @every -1h", invalidDetails: "schedule interval must be positive"},
		{cron: "TZ=Invalid/Zone @every 0s", invalidTimeZone: true, invalidDetails: "the only supported time zone prefix is TZ=UTC or CRON_TZ=UTC followed by a space"},
		{cron: "TZ=UTC", invalidTimeZone: true, invalidDetails: "the only supported time zone prefix is TZ=UTC or CRON_TZ=UTC followed by a space"},
		{cron: "0 0 * * *"},
		{cron: "0 0 29 2 *"},
		{cron: "0 0 31 2 MON"},
		{cron: "* * * * * *"},
		{cron: "@every 1h"},
		{cron: "@every 500ms"},
		{cron: "TZ=UTC @every 1h"},
		{cron: "not-a-cron"},
		{cron: ""},
	} {
		t.Run(test.cron, func(t *testing.T) {
			t.Parallel()
			store := createTestStore(t)
			proposer := NewMockProposer(gomock.NewController(t))
			proposed := errors.New("proposal reached")
			if test.invalidDetails == "" {
				proposer.EXPECT().Propose(gomock.Any(), gomock.Any()).Return(nil, proposed)
			}
			admission, _ := createTestAdmissionWithReader(t, store, proposer)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			_, err := admission.Admit(attributedTestContext(ctx), servicepb.UnsignedApplyRequest("", &servicepb.Request{
				Type: &servicepb.Request_SetQueryCheckpointSchedule{SetQueryCheckpointSchedule: &servicepb.SetQueryCheckpointScheduleRequest{Cron: test.cron}},
			}))
			if test.invalidDetails != "" {
				var invalid domain.Describable
				if test.invalidTimeZone {
					var timeZoneError *domain.ErrInvalidCronExpression
					require.ErrorAs(t, err, &timeZoneError)
					invalid = timeZoneError
				} else {
					var viabilityError *proto.InvalidCronExpression
					require.ErrorAs(t, err, &viabilityError)
					invalid = viabilityError
				}
				require.Equal(t, "INVALID_CRON_EXPRESSION", invalid.Reason())
				require.Equal(t, "invalid cron expression \""+test.cron+"\": "+test.invalidDetails, invalid.Error())
				message, facts, overridden := domain.PublicErrorDetails(invalid)
				require.True(t, overridden)
				require.Equal(t, "invalid cron expression: expression=\""+test.cron+"\"", message)
				require.Equal(t, map[string]string{"expression": test.cron}, facts)
				var business *domain.BusinessError
				require.ErrorAs(t, err, &business)
			} else {
				require.ErrorIs(t, err, proposed)
			}
		})
	}
}
