package main

import (
	"path/filepath"
	"sync"
	"testing"
)

// Each restart closes the original log and opens a fresh broker component
// using the same path. These tests cover recovery after a restart.
func TestRestartRecoversUnackedOrder(t *testing.T) {
	path := filepath.Join(t.TempDir(), "orders.log")
	order := Messege{ID: "order-1", Payload: "pack books"}
	q, closeQueue := openRestartQueue(t, path, true)
	enqueueForRestart(t, q, order)
	consumeBeforeRestart(t, q, order)

	closeQueue()
	assertRecoveredOrders(t, path, order)
}

func TestRestartDoesNotRecoverAckedOrder(t *testing.T) {
	path := filepath.Join(t.TempDir(), "orders.log")
	order := Messege{ID: "order-2", Payload: "ship shoes"}
	q, closeQueue := openRestartQueue(t, path, true)
	enqueueForRestart(t, q, order)
	consumeBeforeRestart(t, q, order)
	if err := q.Ack(order.ID); err != nil {
		t.Fatalf("ACK %q: %v", order.ID, err)
	}

	closeQueue()
	assertRecoveredOrders(t, path)
}

func TestRestartRecoversOnlyUnfinishedOrders(t *testing.T) {
	path := filepath.Join(t.TempDir(), "orders.log")
	acked := Messege{ID: "order-1", Payload: "pack books"}
	inFlight := Messege{ID: "order-2", Payload: "ship shoes"}
	waiting := Messege{ID: "order-3", Payload: "wrap gift"}
	q, closeQueue := openRestartQueue(t, path, true)
	enqueueForRestart(t, q, acked, inFlight, waiting)
	consumeBeforeRestart(t, q, acked)
	consumeBeforeRestart(t, q, inFlight)
	if err := q.Ack(acked.ID); err != nil {
		t.Fatalf("ACK %q: %v", acked.ID, err)
	}

	closeQueue()
	assertRecoveredOrders(t, path, inFlight, waiting)
}

func TestRestartPreservesPendingOutboxEvent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "outbox.log")
	store, closeStore := openRestartOutbox(t, path)
	event := addRestartEvent(t, store)

	closeStore()
	reopened, _ := openRestartOutbox(t, path)
	got := pendingRestartEvent(t, reopened, event)
	if got.Attempts != 0 || got.LastError != "" || !got.NextRetryAt.IsZero() {
		t.Fatalf("unexpected retry state for a new event: %+v", got)
	}
}

func TestRestartPreservesFailedDeliveryAttempt(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "outbox.log")
	store, closeStore := openRestartOutbox(t, path)
	notifications, closeNotifications := openRestartQueue(t, filepath.Join(dir, "notifications.log"), false)
	orders, closeOrders := openRestartQueue(t, filepath.Join(dir, "orders.log"), true)
	orders.SetFailWrites(true)
	event := addRestartEvent(t, store)

	poller := NewOutboxPoller(store, nil, notifications, orders)
	poller.processPending()
	before := pendingRestartEvent(t, store, event)
	if before.Attempts != 1 || before.LastError != "order: simulated failure" || before.NextRetryAt.IsZero() {
		t.Fatalf("expected one failed order delivery with a scheduled retry, got %+v", before)
	}

	closeNotifications()
	closeOrders()
	closeStore()
	reopened, _ := openRestartOutbox(t, path)
	after := pendingRestartEvent(t, reopened, event)
	if after.Attempts != before.Attempts || after.LastError != before.LastError ||
		!after.NextRetryAt.Equal(before.NextRetryAt) {
		t.Fatalf("retry state changed across restart: before=%+v after=%+v", before, after)
	}
}

func openRestartQueue(t *testing.T, path string, work bool) (*Queue, func()) {
	t.Helper()
	q, err := NewQueue(path, work)
	if err != nil {
		t.Fatal(err)
	}
	return q, restartLogCloser(t, q.file)
}

func openRestartOutbox(t *testing.T, path string) (*OutboxStore, func()) {
	t.Helper()
	store, err := NewOutboxStore(path)
	if err != nil {
		t.Fatal(err)
	}
	return store, restartLogCloser(t, store.file)
}

// Close explicitly before a restart, or during cleanup if the test exits early.
func restartLogCloser(t *testing.T, log *appendLog) func() {
	t.Helper()
	closeLog := sync.OnceFunc(func() {
		if err := log.Close(); err != nil {
			t.Errorf("close %s: %v", log.path, err)
		}
	})
	t.Cleanup(closeLog)
	return closeLog
}

func enqueueForRestart(t *testing.T, q *Queue, orders ...Messege) {
	t.Helper()
	for _, order := range orders {
		if err := q.Enqueue(order); err != nil {
			t.Fatalf("enqueue %q: %v", order.ID, err)
		}
	}
}

func consumeBeforeRestart(t *testing.T, q *Queue, want Messege) {
	t.Helper()
	got, ok := q.Consume("")
	if !ok || got != want {
		t.Fatalf("expected to consume %+v, got (%+v, %v)", want, got, ok)
	}
}

func assertRecoveredOrders(t *testing.T, path string, want ...Messege) {
	t.Helper()
	q, _ := openRestartQueue(t, path, true)
	if q.Size() != len(want) || len(q.inFlight) != 0 {
		t.Fatalf("expected %d waiting orders after restart, got waiting=%+v in-flight=%+v",
			len(want), q.messages, q.inFlight)
	}

	// ACK can rewrite waiting and in-flight orders in a different order.
	remaining := make(map[string]string)
	for _, order := range want {
		remaining[order.ID] = order.Payload
	}
	for range want {
		got, ok := q.Consume("")
		if !ok {
			t.Fatalf("missing recovered orders: %v", remaining)
		}
		payload, expected := remaining[got.ID]
		if !expected || got.Payload != payload {
			t.Fatalf("unexpected recovered order %+v, still expecting %v", got, remaining)
		}
		delete(remaining, got.ID)
	}
	if extra, ok := q.Consume(""); ok {
		t.Fatalf("recovered an extra order: %+v", extra)
	}
}

func addRestartEvent(t *testing.T, store *OutboxStore) OutboxMessage {
	t.Helper()
	const payload = "order placed"
	event, err := store.add(payload)
	if err != nil {
		t.Fatal(err)
	}
	if event.ID == "" || event.Payload != payload || event.Status != "pending" {
		t.Fatalf("unexpected new outbox event: %+v", event)
	}
	return event
}

func pendingRestartEvent(t *testing.T, store *OutboxStore, want OutboxMessage) OutboxMessage {
	t.Helper()
	pending := store.GetPending()
	if len(store.messages) != 1 || len(pending) != 1 {
		t.Fatalf("expected exactly one pending event, got %+v", store.messages)
	}
	got := pending[0]
	if got.ID != want.ID || got.Payload != want.Payload || got.Status != "pending" {
		t.Fatalf("expected pending event %q with payload %q, got %+v", want.ID, want.Payload, got)
	}
	return got
}
