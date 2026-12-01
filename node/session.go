package node

import (
	"sync"

	"github.com/InazumaV/V2bX/api/panel"
)

const maxSessionQueueSize = 10000

type sessionQueue struct {
	mu     sync.Mutex
	events []panel.SessionEvent
}

func (q *sessionQueue) add(event panel.SessionEvent) {
	if event.UserID <= 0 || event.StartedAtMS < 0 || event.EndedAtMS < event.StartedAtMS ||
		event.UploadBytes < 0 || event.DownloadBytes < 0 ||
		(event.Network != "tcp" && event.Network != "udp") ||
		event.Destination == "" || len(event.Destination) > 255 ||
		len(event.SourceIP) > 45 || len(event.Protocol) > 32 {
		return
	}
	if event.EventID == "" {
		event.EventID = panel.NewSessionEventID()
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.events) >= maxSessionQueueSize {
		// Keep the most recent audit records when a panel is unavailable for a
		// prolonged period. The queue is deliberately bounded by design.
		copy(q.events, q.events[len(q.events)-maxSessionQueueSize+1:])
		q.events = q.events[:maxSessionQueueSize-1]
	}
	q.events = append(q.events, event)
}

func (q *sessionQueue) take(max int) []panel.SessionEvent {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.events) == 0 {
		return nil
	}
	if max <= 0 || max > len(q.events) {
		max = len(q.events)
	}
	batch := append([]panel.SessionEvent(nil), q.events[:max]...)
	q.events = q.events[max:]
	return batch
}

func (q *sessionQueue) putFront(events []panel.SessionEvent) {
	if len(events) == 0 {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	all := make([]panel.SessionEvent, 0, len(events)+len(q.events))
	all = append(all, events...)
	all = append(all, q.events...)
	if len(all) > maxSessionQueueSize {
		all = all[:maxSessionQueueSize]
	}
	q.events = all
}

func (q *sessionQueue) len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.events)
}
