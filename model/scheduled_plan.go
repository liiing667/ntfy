package model

import (
	"time"

	"heckel.io/ntfy/v2/util"
)

// ScheduledPlanPreview is the read-only, side-effect-free answer to a schedule preview request.
// It shows the user exactly what would happen if they confirmed: the concrete trigger instant in
// both Unix and RFC3339 form, the timezone used to interpret a relative/natural-language delay,
// and the existing scheduled notification that would be replaced (nil when the sequence ID has no
// pending plan yet). Nothing is written when a preview is returned.
type ScheduledPlanPreview struct {
	Topic       string   `json:"topic"`
	SequenceID  string   `json:"sequence_id"`
	Time        int64    `json:"time"`
	TimeRFC3339 string   `json:"time_rfc3339"`
	Timezone    string   `json:"timezone"`
	Delay       string   `json:"delay,omitempty"`
	Message     *Message `json:"message"`
	Replaces    *Message `json:"replaces,omitempty"`
	Replacement bool     `json:"replacement"`
	Pending     bool     `json:"pending"`
}

// NewScheduledPlanPreview builds a preview for m, rendering the trigger instant in the timezone
// the request used (UTC when the request carried none).
func NewScheduledPlanPreview(m *Message, location *time.Location, replaces *Message) *ScheduledPlanPreview {
	if location == nil {
		location = time.UTC
	}
	trigger := time.Unix(m.Time, 0).In(location)
	return &ScheduledPlanPreview{
		Topic:       m.Topic,
		SequenceID:  m.SequenceID,
		Time:        m.Time,
		TimeRFC3339: trigger.Format(time.RFC3339),
		Timezone:    location.String(),
		Delay:       util.FormatDuration(trigger.Sub(time.Now())),
		Message:     m,
		Replaces:    replaces,
		Replacement: replaces != nil,
		Pending:     true,
	}
}
