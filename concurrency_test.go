package main

import (
	"errors"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func newRaceQueue(t *testing.T, work bool) *Queue {
	t.Helper()
	q, _ := openRestartQueue(t, filepath.Join(t.TempDir(), "test.log"), work)
	return q
}

// Release all callers at a common barrier and join before checking state.
func runConcurrent(n int, work func(int)) {
	var wg sync.WaitGroup
	start := make(chan struct{})
	wg.Add(n)
	for i := range n {
		go func() {
			defer wg.Done()
			<-start
			work(i)
		}()
	}
	close(start)
	wg.Wait()
}

func TestConcurrentConsume(t *testing.T) {
	q := newRaceQueue(t, true)
	enqueueForRestart(t, q, Message{ID: "101", Payload: "Assign delivery partner"})
	var claimed atomic.Int32
	runConcurrent(20, func(_ int) {
		if msg, ok := q.Consume(""); ok {
			if msg.ID != "101" {
				t.Errorf("unexpected message ID: %s", msg.ID)
			}
			claimed.Add(1)
		}
	})
	if claimed.Load() != 1 {
		t.Fatalf("expected 1 consumer, got %d", claimed.Load())
	}
}

func TestConcurrentEnqueue(t *testing.T) {
	q := newRaceQueue(t, true)
	const producers = 100
	runConcurrent(producers, func(i int) {
		msg := Message{ID: strconv.Itoa(i), Payload: "Order placed"}
		if err := q.Enqueue(msg); err != nil {
			t.Error(err)
		}
	})
	if q.Size() != producers {
		t.Fatalf("expected %d messages, got %d", producers, q.Size())
	}
	ids := make(map[string]bool)
	for _, msg := range q.messages {
		ids[msg.ID] = true
	}
	for i := range producers {
		if !ids[strconv.Itoa(i)] {
			t.Fatalf("missing message ID %d", i)
		}
	}
}

func TestConcurrentDeduplication(t *testing.T) {
	q := newRaceQueue(t, true)
	runConcurrent(50, func(_ int) {
		if err := q.Enqueue(Message{ID: "101", Payload: "Order placed"}); err != nil {
			t.Error(err)
		}
	})
	expectWork(t, q, "101")
	expectWork(t, q, "")
}

func TestConcurrentAckNack(t *testing.T) {
	q := newRaceQueue(t, true)
	enqueueForRestart(t, q, Message{ID: "101", Payload: "Order placed"})
	expectWork(t, q, "101")
	var ackErr error
	var nackSuccess bool
	runConcurrent(2, func(i int) {
		if i == 0 {
			ackErr = q.Ack("101")
		} else {
			nackSuccess = q.Nack("101")
		}
	})
	if ackErr != nil && !errors.Is(ackErr, errNotInFlight) {
		t.Fatal(ackErr)
	}
	if (ackErr == nil) == nackSuccess {
		t.Fatal("exactly one of ACK or NACK must succeed")
	}
	if len(q.inFlight) != 0 {
		t.Fatal("message still exists in flight")
	}
	if nackSuccess {
		expectWork(t, q, "101")
	}
	expectWork(t, q, "")
}

func TestConcurrentOutbox(t *testing.T) {
	store, _ := openRestartOutbox(t, filepath.Join(t.TempDir(), "outbox.log"))
	const total = 30
	runConcurrent(total*2, func(i int) {
		if i < total {
			if _, err := store.add("order-" + strconv.Itoa(i)); err != nil {
				t.Error(err)
			}
		} else {
			store.GetReady()
		}
	})
	ready := store.GetReady()
	if len(ready) != total {
		t.Fatalf("expected %d messages, got %d", total, len(ready))
	}
	ids := make(map[string]bool)
	payloads := make(map[string]bool)
	for _, msg := range ready {
		if ids[msg.ID] || msg.ID == "" {
			t.Fatalf("empty or duplicate ID %q", msg.ID)
		}
		ids[msg.ID] = true
		payloads[msg.Payload] = true
	}
	for i := range total {
		if !payloads["order-"+strconv.Itoa(i)] {
			t.Fatalf("missing order %d", i)
		}
	}
}

func TestConcurrentPubSub(t *testing.T) {
	q := newRaceQueue(t, false)
	const total = 20
	for i := range total {
		enqueueForRestart(t, q, Message{ID: strconv.Itoa(i), Payload: "Order placed"})
	}
	groups := []string{"notification", "analytics", "billing"}
	runConcurrent(len(groups), func(i int) {
		group := groups[i]
		for j := range total {
			msg, ok := q.Consume(group)
			if !ok || msg.ID != strconv.Itoa(j) {
				t.Errorf("%s expected ID %d, got %q", group, j, msg.ID)
				return
			}
		}
		if _, ok := q.Consume(group); ok {
			t.Errorf("%s received extra messages", group)
		}
	})
}

func TestConcurrentSubscriptionWithinGroup(t *testing.T) {
	q := newRaceQueue(t, false)
	enqueueForRestart(t, q, Message{ID: "one"})
	var received atomic.Int32
	runConcurrent(20, func(_ int) {
		if _, ok := q.Consume("group"); ok {
			received.Add(1)
		}
	})
	if received.Load() != 1 {
		t.Fatalf("got %d deliveries to the same group, want 1", received.Load())
	}
}

func TestConcurrentDeadLetterRetry(t *testing.T) {
	p := newIntegrationPoller(t)
	event := OutboxMessage{ID: "failed", Payload: "order placed", Status: "failed", Attempts: maxAttempts, CreatedAt: time.Now()}
	if err := p.dlq.Add(event); err != nil {
		t.Fatal(err)
	}
	var accepted atomic.Int32
	runConcurrent(20, func(_ int) {
		if err := p.retry(event.ID); err == nil {
			accepted.Add(1)
		}
	})
	if accepted.Load() != 1 || len(p.dlq.List()) != 0 {
		t.Fatalf("got %d successful retries and %d remaining dead letters", accepted.Load(), len(p.dlq.List()))
	}
	msg := Message{ID: event.ID, Payload: event.Payload}
	assertOutboxEvent(t, p.store, msg, "pending")
	if err := p.processPending(); err != nil {
		t.Fatal(err)
	}
	assertDelivered(t, p, msg)
}
