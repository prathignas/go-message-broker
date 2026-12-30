package main

import (
	"errors"
	"log"
	"slices"
	"sync"
	"time"
)

const maxAttempts = 5

var errMissing = errors.New("event not found")

type OutboxMessage struct {
	ID          string     `json:"id"`
	Payload     string     `json:"payload"`
	Status      string     `json:"status"`
	NextRetryAt time.Time  `json:"next_retry_at"`
	LastError   string     `json:"last_error,omitempty"`
	CreatedAt   time.Time  `json:"created_at"`
	ProcessedAt *time.Time `json:"processed_at,omitempty"`
	Attempts    int        `json:"attempts"`
}

type eventLog struct {
	mu       sync.Mutex
	file     *appendLog
	messages []OutboxMessage
}

type OutboxStore struct{ *eventLog }
type DeadLetterQueue struct{ *eventLog }

func openEvents(path string, dead bool) (*eventLog, error) {
	seen := make(map[string]bool)
	f, messages, err := loadLog(path, func(m OutboxMessage) error {
		if m.ID == "" || seen[m.ID] {
			return errors.New("missing or duplicate event ID")
		}
		seen[m.ID] = true
		if m.Status != "failed" && (dead || (m.Status != "pending" && m.Status != "processed")) {
			return errors.New("invalid event status")
		}
		if m.Attempts < 0 || m.Attempts > maxAttempts || (m.Status == "pending" && m.Attempts == maxAttempts) {
			return errors.New("invalid attempt count")
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &eventLog{file: f, messages: messages}, nil
}

func NewOutboxStore(path string) (*OutboxStore, error) {
	events, err := openEvents(path, false)
	if err != nil {
		return nil, err
	}
	return &OutboxStore{events}, nil
}

func NewDeadLetterQueue(path string) (*DeadLetterQueue, error) {
	events, err := openEvents(path, true)
	if err != nil {
		return nil, err
	}
	return &DeadLetterQueue{events}, nil
}

func (s *eventLog) indexLocked(id string) int {
	return slices.IndexFunc(s.messages, func(m OutboxMessage) bool { return m.ID == id })
}

func (s *eventLog) Get(id string) (OutboxMessage, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	i := s.indexLocked(id)
	if i < 0 {
		return OutboxMessage{}, false
	}
	return s.messages[i], true
}

func (s *eventLog) List() []OutboxMessage {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.messages)
}

func (s *eventLog) appendUnique(m OutboxMessage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if m.ID == "" {
		return errors.New("missing event ID")
	}
	if i := s.indexLocked(m.ID); i >= 0 {
		if s.messages[i].Payload != m.Payload || s.messages[i].Status != m.Status {
			return errors.New("conflicting event ID")
		}
		return nil
	}
	if err := s.file.appendRow(m); err != nil {
		return err
	}
	s.messages = append(s.messages, m)
	return nil
}

// Build a new snapshot before committing it. Readers never see an update
// that failed to reach disk.
func (s *eventLog) commitLocked(next []OutboxMessage) error {
	if err := rewriteLog(s.file, next); err != nil {
		return err
	}
	s.messages = next
	return nil
}

func (s *eventLog) remove(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	i := s.indexLocked(id)
	if i < 0 {
		return errMissing
	}
	return s.commitLocked(slices.Delete(slices.Clone(s.messages), i, i+1))
}

func (o *OutboxStore) Remove(id string) error    { return o.remove(id) }
func (d *DeadLetterQueue) Remove(id string) bool { return d.remove(id) == nil }
func (d *DeadLetterQueue) Add(m OutboxMessage) error {
	if m.Status != "failed" {
		return errors.New("expected a failed event")
	}
	return d.appendUnique(m)
}

func (o *OutboxStore) add(payload string) (OutboxMessage, error) {
	id, err := newID()
	if err != nil {
		return OutboxMessage{}, err
	}
	m := OutboxMessage{ID: id, Payload: payload, CreatedAt: time.Now(), Status: "pending"}
	return m, o.appendUnique(m)
}

func (o *OutboxStore) Requeue(m OutboxMessage) error {
	return o.appendUnique(OutboxMessage{ID: m.ID, Payload: m.Payload, Status: "pending", CreatedAt: m.CreatedAt})
}

func (o *OutboxStore) update(id string, change func(*OutboxMessage)) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	i := o.indexLocked(id)
	if i < 0 {
		return errMissing
	}
	if o.messages[i].Status != "pending" {
		return errors.New("event is no longer pending")
	}
	next := slices.Clone(o.messages)
	change(&next[i])
	return o.commitLocked(next)
}

func (o *OutboxStore) MarkProcessed(id string) error {
	return o.update(id, func(m *OutboxMessage) {
		now := time.Now()
		m.Status = "processed"
		m.ProcessedAt = &now
		m.NextRetryAt = time.Time{}
	})
}

func backoffDelay(attempts int) time.Duration { return time.Second << (attempts - 1) }

func (o *OutboxStore) RecordFailure(id, reason string) error {
	return o.update(id, func(m *OutboxMessage) {
		m.Attempts++
		m.LastError = reason
		if m.Attempts >= maxAttempts {
			m.Status = "failed"
			m.NextRetryAt = time.Time{}
		} else {
			m.NextRetryAt = time.Now().Add(backoffDelay(m.Attempts))
		}
	})
}

func (o *OutboxStore) filter(status string, ready bool) []OutboxMessage {
	o.mu.Lock()
	defer o.mu.Unlock()
	now := time.Now()
	result := make([]OutboxMessage, 0)
	for _, m := range o.messages {
		if m.Status == status && (!ready || !m.NextRetryAt.After(now)) {
			result = append(result, m)
		}
	}
	return result
}

func (o *OutboxStore) GetReady() []OutboxMessage   { return o.filter("pending", true) }
func (o *OutboxStore) GetPending() []OutboxMessage { return o.filter("pending", false) }
func (o *OutboxStore) GetFailed() []OutboxMessage  { return o.filter("failed", false) }

func (o *OutboxStore) Cleanup(age time.Duration) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	cutoff := time.Now().Add(-age)
	next := slices.DeleteFunc(slices.Clone(o.messages), func(m OutboxMessage) bool {
		return m.Status == "processed" && m.ProcessedAt != nil && m.ProcessedAt.Before(cutoff)
	})
	removed := len(o.messages) - len(next)
	if removed > 0 {
		if err := o.commitLocked(next); err != nil {
			log.Printf("outbox cleanup: %v", err)
			return 0
		}
	}
	return removed
}
