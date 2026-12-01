package panel

import (
	"fmt"
	"sync/atomic"
	"time"
)

var sessionEventSequence atomic.Uint64

// NewSessionEventID returns a process-unique identifier accepted by the panel.
func NewSessionEventID() string {
	seq := sessionEventSequence.Add(1)
	return fmt.Sprintf("%x-%x", time.Now().UnixNano(), seq)
}

// SessionEvent is a completed proxy connection reported to the panel.
// Timestamps use Unix milliseconds to match the panel's v2_session_log schema.
type SessionEvent struct {
	EventID       string `json:"event_id"`
	UserID        int    `json:"user_id"`
	StartedAtMS   int64  `json:"started_at_ms"`
	EndedAtMS     int64  `json:"ended_at_ms"`
	SourceIP      string `json:"source_ip,omitempty"`
	Destination   string `json:"destination"`
	Protocol      string `json:"protocol,omitempty"`
	Network       string `json:"network"`
	UploadBytes   int64  `json:"upload_bytes"`
	DownloadBytes int64  `json:"download_bytes"`
}

type sessionEventsPayload struct {
	Events []SessionEvent `json:"events"`
}

// ReportSessionEvents reports completed connection events. The panel accepts
// at most 200 records per request, so callers may pass a larger slice safely.
func (c *Client) ReportSessionEvents(events []SessionEvent) error {
	for len(events) > 0 {
		n := len(events)
		if n > 200 {
			n = 200
		}
		batch := events[:n]
		const path = "/api/v1/server/UniProxy/sessions"
		r, err := c.client.R().
			SetBody(sessionEventsPayload{Events: batch}).
			ForceContentType("application/json").
			Post(path)
		if err = c.checkResponse(r, path, err); err != nil {
			return fmt.Errorf("report session events: %w", err)
		}
		events = events[n:]
	}
	return nil
}
