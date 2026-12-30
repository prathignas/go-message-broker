package main

import (
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestIntegrationSuccessfulDelivery(t *testing.T) {
	// Arrange
	poller := newIntegrationPoller(t)
	event := publishIntegrationEvent(t, poller.store)

	// Act
	poller.processPending()

	// Assert
	assertDelivered(t, poller, event)

	// Act
	order := consumeOrder(t, poller.orderQueue, event)
	if err := poller.orderQueue.Ack(order.ID); err != nil {
		t.Fatalf("ACK %q failed: %v", order.ID, err)
	}

	// Assert
	assertOrdersEmpty(t, poller.orderQueue)
}

func TestIntegrationPartialFailureRetry(t *testing.T) {
	// Arrange
	poller := newIntegrationPoller(t)
	poller.orderQueue.SetFailWrites(true)
	event := publishIntegrationEvent(t, poller.store)

	// Act
	poller.processPending()

	// Assert
	assertOneWaiting(t, poller.notifQueue, event)
	pending := assertOutboxEvent(t, poller.store, event, "pending")
	if pending.Attempts != 1 || !strings.HasPrefix(pending.LastError, "order: ") {
		t.Fatalf("expected one failed order write, got %+v", pending)
	}
	if !pending.NextRetryAt.After(time.Now()) {
		t.Fatalf("expected a future retry time, got %v", pending.NextRetryAt)
	}
	if ready := poller.store.GetReady(); len(ready) != 0 {
		t.Fatalf("event ready before its retry time: %+v", ready)
	}
	assertOrdersEmpty(t, poller.orderQueue)

	// Act
	poller.orderQueue.SetFailWrites(false)
	makeRetryDue(t, poller.store, event.ID)
	poller.processPending()

	// Assert
	// The notification from the first attempt must still be the only copy.
	assertDelivered(t, poller, event)
}

func TestIntegrationDeadLetterQueue(t *testing.T) {
	// Arrange
	poller := newIntegrationPoller(t)
	poller.orderQueue.SetFailWrites(true)
	event := publishIntegrationEvent(t, poller.store)

	// Act
	for attempt := 1; attempt <= 5; attempt++ {
		if attempt > 1 {
			makeRetryDue(t, poller.store, event.ID)
		}
		poller.processPending()

		// Assert each poll caused exactly one order failure.
		wantStatus := "pending"
		if attempt == 5 {
			wantStatus = "failed"
		}
		got := assertOutboxEvent(t, poller.store, event, wantStatus)
		if got.Attempts != attempt || !strings.HasPrefix(got.LastError, "order: ") {
			t.Fatalf("expected %d failed order writes, got %+v", attempt, got)
		}
	}
	assertOneWaiting(t, poller.notifQueue, event)
	assertOrdersEmpty(t, poller.orderQueue)

	// Act
	poller.moveDeadLetters()

	// Assert
	dead := poller.dlq.List()
	if len(dead) != 1 || dead[0].ID != event.ID || dead[0].Payload != event.Payload {
		t.Fatalf("expected exactly one dead letter for %+v, got %+v", event, dead)
	}
	if dead[0].Status != "failed" || dead[0].Attempts != 5 {
		t.Fatalf("expected a failed event with five attempts, got %+v", dead[0])
	}
	if len(poller.store.messages) != 0 {
		t.Fatalf("outbox still contains %+v", poller.store.messages)
	}

	// Act
	// Follow the manual retry handler's order so the event is never lost.
	if err := poller.store.Requeue(dead[0]); err != nil {
		t.Fatalf("requeue %q failed: %v", event.ID, err)
	}
	if !poller.dlq.Remove(event.ID) {
		t.Fatalf("could not remove %q from the DLQ", event.ID)
	}

	// Assert
	if remaining := poller.dlq.List(); len(remaining) != 0 {
		t.Fatalf("DLQ still contains %+v", remaining)
	}
	requeued := assertOutboxEvent(t, poller.store, event, "pending")
	if requeued.Attempts != 0 || requeued.LastError != "" || !requeued.NextRetryAt.IsZero() {
		t.Fatalf("requeue did not clear retry state: %+v", requeued)
	}
	if ready := poller.store.GetReady(); len(ready) != 1 || ready[0].ID != event.ID {
		t.Fatalf("expected %q to be ready immediately, got %+v", event.ID, ready)
	}

	// Act
	poller.orderQueue.SetFailWrites(false)
	poller.processPending()

	// Assert
	assertDelivered(t, poller, event)
}

func TestIntegrationNackThenAck(t *testing.T) {
	// Arrange
	orders := openIntegrationQueue(t, filepath.Join(t.TempDir(), "orders.log"), true)
	order := Messege{ID: "order-1", Payload: "order placed"}
	if err := orders.Enqueue(order); err != nil {
		t.Fatalf("enqueue order: %v", err)
	}

	// Act
	first := consumeOrder(t, orders, order)
	if !orders.Nack(first.ID) {
		t.Fatalf("NACK rejected for %q", first.ID)
	}

	// Assert
	assertOneWaiting(t, orders, order)
	redelivered := consumeOrder(t, orders, first)

	// Act
	if err := orders.Ack(redelivered.ID); err != nil {
		t.Fatalf("ACK %q failed: %v", redelivered.ID, err)
	}

	// Assert
	assertOrdersEmpty(t, orders)
}

func newIntegrationPoller(t *testing.T) *OutboxPoller {
	t.Helper()
	dir := t.TempDir()
	store, err := NewOutboxStore(filepath.Join(dir, "outbox.log"))
	if err != nil {
		t.Fatal(err)
	}
	closeIntegrationLog(t, store.file)

	dlq, err := NewDeadLetterQueue(filepath.Join(dir, "dlq.log"))
	if err != nil {
		t.Fatal(err)
	}
	closeIntegrationLog(t, dlq.file)

	notifications := openIntegrationQueue(t, filepath.Join(dir, "notifications.log"), false)
	orders := openIntegrationQueue(t, filepath.Join(dir, "orders.log"), true)
	return NewOutboxPoller(store, dlq, notifications, orders)
}

func openIntegrationQueue(t *testing.T, path string, work bool) *Queue {
	t.Helper()
	q, err := NewQueue(path, work)
	if err != nil {
		t.Fatal(err)
	}
	closeIntegrationLog(t, q.file)
	return q
}

func closeIntegrationLog(t *testing.T, log *appendLog) {
	t.Helper()
	t.Cleanup(func() {
		// Rewrites replace the file inside appendLog. Close the current handle.
		if err := log.Close(); err != nil {
			t.Errorf("close %s: %v", log.path, err)
		}
	})
}

func publishIntegrationEvent(t *testing.T, store *OutboxStore) Messege {
	t.Helper()
	const payload = "order placed"
	event, err := store.add(payload)
	if err != nil {
		t.Fatalf("add event to outbox: %v", err)
	}
	if event.ID == "" {
		t.Fatal("outbox generated an empty event ID")
	}
	return Messege{ID: event.ID, Payload: payload}
}

func makeRetryDue(t *testing.T, store *OutboxStore, id string) {
	t.Helper()
	store.mu.Lock()
	defer store.mu.Unlock()

	for i := range store.messages {
		event := &store.messages[i]
		if event.ID == id {
			if event.Status != "pending" || event.NextRetryAt.IsZero() {
				t.Fatalf("expected a scheduled retry for %q, got %+v", id, event)
			}
			// Only move the deadline. The poller handles the actual retry.
			event.NextRetryAt = time.Now().Add(-time.Second)
			return
		}
	}
	t.Fatalf("event %q missing from outbox", id)
}

func assertOutboxEvent(t *testing.T, store *OutboxStore, want Messege, status string) OutboxMessage {
	t.Helper()
	store.mu.Lock()
	defer store.mu.Unlock()

	if len(store.messages) != 1 {
		t.Fatalf("expected one outbox event, got %+v", store.messages)
	}
	got := store.messages[0]
	if got.ID != want.ID || got.Payload != want.Payload || got.Status != status {
		t.Fatalf("expected %+v with status %q, got %+v", want, status, got)
	}
	return got
}

func assertDelivered(t *testing.T, poller *OutboxPoller, event Messege) {
	t.Helper()
	assertOneWaiting(t, poller.notifQueue, event)
	assertOneWaiting(t, poller.orderQueue, event)
	got := assertOutboxEvent(t, poller.store, event, "processed")
	if got.ProcessedAt == nil || got.ProcessedAt.IsZero() {
		t.Fatalf("event %q has no processing time", event.ID)
	}
}

func assertOneWaiting(t *testing.T, q *Queue, want Messege) {
	t.Helper()
	q.mu.Lock()
	defer q.mu.Unlock()

	if len(q.messages) != 1 || q.messages[0] != want || len(q.inFlight) != 0 {
		t.Fatalf("%s: expected only %+v waiting, got waiting=%+v in-flight=%+v",
			q.file.path, want, q.messages, q.inFlight)
	}
}

func consumeOrder(t *testing.T, orders *Queue, want Messege) Messege {
	t.Helper()
	got, ok := orders.Consume("")
	if !ok || got != want {
		t.Fatalf("expected to consume %+v, got (%+v, %v)", want, got, ok)
	}
	if orders.Size() != 0 || len(orders.inFlight) != 1 || orders.inFlight[got.ID].msg != want {
		t.Fatalf("expected only order %q in flight, got waiting=%+v in-flight=%+v",
			want.ID, orders.messages, orders.inFlight)
	}
	return got
}

func assertOrdersEmpty(t *testing.T, orders *Queue) {
	t.Helper()
	if orders.Size() != 0 || len(orders.inFlight) != 0 {
		t.Fatalf("unfinished orders in memory: waiting=%+v in-flight=%+v",
			orders.messages, orders.inFlight)
	}
	reopened := openIntegrationQueue(t, orders.file.path, true)
	if reopened.Size() != 0 || len(reopened.inFlight) != 0 {
		t.Fatalf("unfinished orders after reopening: waiting=%+v in-flight=%+v",
			reopened.messages, reopened.inFlight)
	}
}
