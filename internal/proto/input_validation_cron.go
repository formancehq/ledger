package proto

import (
	"time"

	"github.com/formancehq/ledger/v3/internal/pkg/cronschedule"
)

// InputCronNextOccurrenceDetails returns an admission-only viability failure.
// Malformed expressions are left to the audited FSM syntax validator.
func InputCronNextOccurrenceDetails(expression string) string {
	return cronschedule.InputViabilityDetails(expression, time.Now())
}
