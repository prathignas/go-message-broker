package main

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"maps"
	"sync"
	"time"
)

const visibilityTimeout = 10 * time.Second

var (
	errNotInFlight = errors.New("not in flight")
	errReceipt     = errors.New("missing, expired or stale receipt")
)

func newID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

type Message struct {
	ID      string `json:"id"`
	Payload string `json:"payload"`
}

type inFlightMsg struct {
	msg      Message
	deadline time.Time
	receipt  string
}

// A work queue retains all unacknowledged deliveries in the log. A
// notification queue retains its entire history and a cursor per group.
type Queue struct {
	mu          sync.Mutex
	file        *appendLog
	messages    []Message
	seen        map[string]bool
	isWorkQueue bool
	inFlight    map[string]inFlightMsg
	offsetFile  string
	offsets     map[string]int
	failWrites  bool
}

func NewQueue(path string, work bool) (*Queue, error) {
	seen := make(map[string]bool)
	f, rows, err := loadLog(path, func(m Message) error {
		if m.ID == "" || seen[m.ID] {
			return errors.New("missing or duplicate message ID")
		}
		seen[m.ID] = true
		return nil
	})
	if err != nil {
		return nil, err
	}
	q := &Queue{
		file: f, messages: rows, seen: seen, isWorkQueue: work,
		inFlight: make(map[string]inFlightMsg), offsetFile: path + ".offsets",
	}
	if !work {
		q.offsets, err = readOffsets(q.offsetFile, len(rows))
		if err != nil {
			f.Close()
			return nil, err
		}
	}
	return q, nil
}

func (q *Queue) Enqueue(msg Message) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if msg.ID == "" {
		return errors.New("missing message ID")
	}
	if q.seen[msg.ID] {
		return nil
	}
	if q.failWrites {
		return errors.New("simulated failure")
	}
	if err := q.file.appendRow(msg); err != nil {
		return err
	}
	q.messages = append(q.messages, msg)
	q.seen[msg.ID] = true
	return nil
}

func (q *Queue) subscribe(group string) (Message, bool, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	offset := q.offsets[group]
	if offset >= len(q.messages) {
		return Message{}, false, nil
	}
	next := maps.Clone(q.offsets)
	next[group] = offset + 1
	if err := saveOffsets(q.offsetFile, next); err != nil {
		return Message{}, false, err
	}
	q.offsets = next
	return q.messages[offset], true, nil
}

func (q *Queue) groupOffsets() map[string]int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return maps.Clone(q.offsets)
}

func (q *Queue) claim() (inFlightMsg, bool, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	now := time.Now()
	var expired []Message
	for id, item := range q.inFlight {
		if !now.Before(item.deadline) {
			expired = append(expired, item.msg)
			delete(q.inFlight, id)
		}
	}
	if len(expired) > 0 {
		q.messages = append(expired, q.messages...)
	}
	if len(q.messages) == 0 {
		return inFlightMsg{}, false, nil
	}
	receipt, err := newID()
	if err != nil {
		return inFlightMsg{}, false, err
	}
	item := inFlightMsg{msg: q.messages[0], deadline: time.Now().Add(visibilityTimeout), receipt: receipt}
	q.messages = q.messages[1:]
	q.inFlight[item.msg.ID] = item
	return item, true, nil
}

func (q *Queue) settle(id string, receipt string, ack bool) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	item, ok := q.inFlight[id]
	if !ok {
		return errNotInFlight
	}
	if !time.Now().Before(item.deadline) || receipt != item.receipt {
		return errReceipt
	}
	if ack {
		// Retain work leased to other workers even though it is not waiting.
		remaining := make([]Message, 0, len(q.messages)+len(q.inFlight)-1)
		remaining = append(remaining, q.messages...)
		for otherID, other := range q.inFlight {
			if otherID != id {
				remaining = append(remaining, other.msg)
			}
		}
		if err := rewriteLog(q.file, remaining); err != nil {
			return err
		}
	} else {
		q.messages = append([]Message{item.msg}, q.messages...)
	}
	delete(q.inFlight, id)
	return nil
}
