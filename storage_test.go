package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func openTestDLQ(t *testing.T, path string) (*DeadLetterQueue, func()) {
	t.Helper()
	d, err := NewDeadLetterQueue(path)
	if err != nil {
		t.Fatal(err)
	}
	return d, restartLogCloser(t, d.file)
}

// A default bufio.Scanner would stop at the first record, hiding the second.
func TestLargeRecordRecovery(t *testing.T) {
	dir := t.TempDir()
	orders, closeOrders := openRestartQueue(t, filepath.Join(dir, "orders.log"), true)
	store, closeStore := openRestartOutbox(t, filepath.Join(dir, "outbox.log"))
	dlq, closeDLQ := openTestDLQ(t, filepath.Join(dir, "dlq.log"))
	var want []Message
	for _, payload := range []string{strings.Repeat("x", 80<<10), "small"} {
		event, err := store.add(payload)
		if err != nil {
			t.Fatal(err)
		}
		msg := Message{ID: event.ID, Payload: payload}
		want = append(want, msg)
		if err := orders.Enqueue(msg); err != nil {
			t.Fatal(err)
		}
		event.Status = "failed"
		event.Attempts = maxAttempts
		if err := dlq.Add(event); err != nil {
			t.Fatal(err)
		}
	}
	closeOrders()
	closeStore()
	closeDLQ()
	reopened, _ := openRestartQueue(t, orders.file.path, true)
	recoveredStore, _ := openRestartOutbox(t, store.file.path)
	recoveredDLQ, _ := openTestDLQ(t, dlq.file.path)
	for i, msg := range want {
		if got, ok := reopened.Consume(""); !ok || got != msg {
			t.Fatalf("order %d not recovered intact", i)
		}
	}
	for name, events := range map[string][]OutboxMessage{"outbox": recoveredStore.GetPending(), "DLQ": recoveredDLQ.List()} {
		if len(events) != len(want) {
			t.Fatalf("%s: recovered %d of %d events", name, len(events), len(want))
		}
		for i, event := range events {
			if event.ID != want[i].ID || event.Payload != want[i].Payload {
				t.Fatalf("%s: event %d not recovered intact", name, i)
			}
		}
	}
}

func TestRecoveryRejectsCorruptLogs(t *testing.T) {
	for name, data := range map[string]string{
		"malformed":  "{broken}\n",
		"truncated":  `{"id":"a"`,
		"missing-id": "{}\n",
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "damaged.log")
			if err := os.WriteFile(path, []byte(data), 0600); err != nil {
				t.Fatal(err)
			}
			if q, err := NewQueue(path, true); err == nil {
				q.file.Close()
				t.Error("queue accepted damaged log")
			}
			if o, err := NewOutboxStore(path); err == nil {
				o.file.Close()
				t.Error("outbox accepted damaged log")
			}
			if d, err := NewDeadLetterQueue(path); err == nil {
				d.file.Close()
				t.Error("DLQ accepted damaged log")
			}
			if got, err := os.ReadFile(path); err != nil || string(got) != data {
				t.Fatalf("failed recovery changed original log: %q, %v", got, err)
			}
		})
	}
}

func TestInvalidOffsetsFailStartup(t *testing.T) {
	path := filepath.Join(t.TempDir(), "notifications.log")
	for _, data := range []string{`{"group":-1}`, `{"group":1}`, `null`, `{`} {
		if err := os.WriteFile(path+".offsets", []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		if q, err := NewQueue(path, false); err == nil {
			q.file.Close()
			t.Errorf("queue accepted invalid offsets %s", data)
		}
	}
}

// This also fails for privileged users who can bypass file permissions.
func blockRewrite(t *testing.T, path string) func() {
	t.Helper()
	if err := os.Mkdir(path+".tmp", 0700); err != nil {
		t.Fatal(err)
	}
	return func() {
		if err := os.Remove(path + ".tmp"); err != nil {
			t.Fatal(err)
		}
	}
}

func TestOffsetFailureDoesNotSkipNotification(t *testing.T) {
	path := filepath.Join(t.TempDir(), "notifications.log")
	q, closeQueue := openRestartQueue(t, path, false)
	enqueueForRestart(t, q, Message{ID: "a"}, Message{ID: "b"})
	unblock := blockRewrite(t, q.offsetFile)
	if _, ok, err := q.subscribe("billing"); ok || err == nil {
		t.Fatal("subscription succeeded without a durable offset")
	}
	unblock()
	if msg, ok := q.Consume("billing"); !ok || msg.ID != "a" {
		t.Fatal("retry skipped a notification")
	}
	closeQueue()
	restarted, _ := openRestartQueue(t, path, false)
	for group, want := range map[string]string{"billing": "b", "new": "a"} {
		if msg, ok := restarted.Consume(group); !ok || msg.ID != want {
			t.Fatalf("group %q got %q, want %q", group, msg.ID, want)
		}
	}
}

func TestOutboxRewriteFailure(t *testing.T) {
	p := newIntegrationPoller(t)
	event := publishIntegrationEvent(t, p.store)
	unblock := blockRewrite(t, p.store.file.path)
	if err := p.store.RecordFailure(event.ID, "order unavailable"); err == nil {
		t.Fatal("failed retry rewrite went unreported")
	}
	if err := p.processPending(); err == nil {
		t.Fatal("failed status rewrite went unreported")
	}
	if err := p.store.Remove(event.ID); err == nil {
		t.Fatal("failed removal went unreported")
	}
	pending := assertOutboxEvent(t, p.store, event, "pending")
	if pending.Attempts != 0 || pending.ProcessedAt != nil || pending.LastError != "" || !pending.NextRetryAt.IsZero() {
		t.Fatalf("failed rewrite changed event: %+v", pending)
	}
	unblock()
	if err := p.processPending(); err != nil {
		t.Fatal(err)
	}
	assertDelivered(t, p, event)
}

func TestDLQRemovalFailure(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dlq.log")
	d, closeDLQ := openTestDLQ(t, path)
	event := OutboxMessage{ID: "dead", Status: "failed", Attempts: maxAttempts, CreatedAt: time.Now()}
	if err := d.Add(event); err != nil {
		t.Fatal(err)
	}
	unblock := blockRewrite(t, path)
	if d.Remove(event.ID) {
		t.Fatal("DLQ removal reported success on rewrite failure")
	}
	if _, ok := d.Get(event.ID); !ok {
		t.Fatal("failed removal lost dead letter in memory")
	}
	closeDLQ()
	unblock()
	reopened, _ := openTestDLQ(t, path)
	if !reopened.Remove(event.ID) {
		t.Fatal("could not retry removal after restart")
	}
}
