package cronschedule

import (
	"strings"
	"time"

	"github.com/robfig/cron/v3"
)

// Parser accepts standard five-field and optional-seconds six-field schedules.
var Parser = cron.NewParser(cron.SecondOptional | cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor)

// NonPositiveInterval detects @every intervals that the parser rounds up to a second.
// Only call it after parsing so malformed expressions keep their syntax error path.
func NonPositiveInterval(expression string) bool {
	expression = strings.TrimSpace(expression)
	if strings.HasPrefix(expression, "TZ=") || strings.HasPrefix(expression, "CRON_TZ=") {
		_, descriptor, ok := strings.Cut(expression, " ")
		if !ok {
			return false
		}
		expression = strings.TrimSpace(descriptor)
	}
	durationText, ok := strings.CutPrefix(expression, "@every ")
	if !ok {
		return false
	}
	duration, err := time.ParseDuration(durationText)

	return err == nil && duration <= 0
}

// InputViabilityDetails checks an already parseable schedule at admission.
// Syntax errors remain FSM outcomes. The wall clock must never enter Raft apply.
func InputViabilityDetails(expression string, now time.Time) string {
	schedule, err := Parser.Parse(expression)
	if err != nil {
		return ""
	}
	if NonPositiveInterval(expression) {
		return "schedule interval must be positive"
	}
	if schedule.Next(now).IsZero() {
		return "schedule never fires"
	}

	return ""
}
