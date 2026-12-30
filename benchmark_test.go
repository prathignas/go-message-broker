package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

func closeBenchmarkLog(b *testing.B, log *appendLog) {
	b.Helper()
	b.Cleanup(func() {
		// ACK and outbox rewrites replace the underlying file.
		if err := log.Close(); err != nil {
			b.Error(err)
		}
	})
}

func benchmarkQueue(b *testing.B, name string, work bool) *Queue {
	b.Helper()
	q, err := NewQueue(filepath.Join(b.TempDir(), name), work)
	if err != nil {
		b.Fatal(err)
	}
	closeBenchmarkLog(b, q.file)
	return q
}

func benchmarkMessage(i int) Message {
	return Message{ID: strconv.Itoa(i), Payload: "order placed"}
}

func benchmarkMessages(n int) []Message {
	messages := make([]Message, n)
	for i := range messages {
		messages[i] = benchmarkMessage(i)
	}
	return messages
}

func BenchmarkEnqueue(b *testing.B) {
	q := benchmarkQueue(b, "orders.log", true)
	messages := benchmarkMessages(b.N)

	b.ReportAllocs()
	b.ResetTimer()
	for _, msg := range messages {
		if err := q.Enqueue(msg); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	if got := q.Size(); got != b.N {
		b.Fatalf("enqueued %d messages, want %d", got, b.N)
	}
}

func BenchmarkConsume(b *testing.B) {
	q := benchmarkQueue(b, "orders.log", true)
	// A batch limits the in-flight scan to 0–63 messages and lets us
	// reset the in-memory work queue with the timer stopped.
	const batchSize = 64
	batch := make([]Message, batchSize)

	b.StopTimer()
	b.ReportAllocs()
	b.ResetTimer()
	for start := 0; start < b.N; start += batchSize {
		pending := batch[:min(batchSize, b.N-start)]
		for i := range pending {
			pending[i] = benchmarkMessage(start + i)
		}
		q.messages = pending

		b.StartTimer()
		for _, want := range pending {
			msg, ok := q.Consume("")
			if !ok || msg != want {
				b.Fatalf("Consume returned (%+v, %v), want %+v", msg, ok, want)
			}
		}
		b.StopTimer()
		clear(q.inFlight)
	}
}

func BenchmarkAck(b *testing.B) {
	for _, depth := range []int{1, 1000} {
		b.Run("depth="+strconv.Itoa(depth), func(b *testing.B) {
			q := benchmarkQueue(b, "orders.log", true)
			// Depth includes the one message in flight when Ack starts.
			for i := 0; i < depth-1; i++ {
				if err := q.Enqueue(benchmarkMessage(i)); err != nil {
					b.Fatal(err)
				}
			}

			b.StopTimer()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := q.Enqueue(benchmarkMessage(i + depth - 1)); err != nil {
					b.Fatal(err)
				}
				msg, ok := q.Consume("")
				if !ok || msg.ID != strconv.Itoa(i) || q.Size() != depth-1 {
					b.Fatalf("expected message %d at depth %d", i, depth)
				}

				b.StartTimer()
				err := q.Ack(msg.ID)
				b.StopTimer()
				if err != nil {
					b.Fatal(err)
				}
				if len(q.inFlight) != 0 {
					b.Fatalf("message %s still in flight after ACK", msg.ID)
				}
			}
		})
	}
}

func BenchmarkOutboxDelivery(b *testing.B) {
	store, err := NewOutboxStore(filepath.Join(b.TempDir(), "outbox.log"))
	if err != nil {
		b.Fatal(err)
	}
	closeBenchmarkLog(b, store.file)
	notifications := benchmarkQueue(b, "notifications.log", false)
	orders := benchmarkQueue(b, "orders.log", true)
	poller := NewOutboxPoller(store, nil, notifications, orders)

	b.StopTimer()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		msg := benchmarkMessage(i)
		if err := store.Requeue(OutboxMessage{
			ID: msg.ID, Payload: msg.Payload, CreatedAt: time.Now(),
		}); err != nil {
			b.Fatal(err)
		}

		// Time only the poller, including writes to both queues and the status rewrite.
		b.StartTimer()
		err := poller.processPending()
		b.StopTimer()
		if err != nil {
			b.Fatal(err)
		}

		for _, q := range []*Queue{notifications, orders} {
			if q.Size() != i+1 || q.messages[i] != msg {
				b.Fatalf("missing delivery of %s to %s", msg.ID, q.file.path)
			}
		}
		// Validate the persisted status outside the timed section.
		data, err := os.ReadFile(store.file.path)
		if err != nil {
			b.Fatal(err)
		}
		var saved OutboxMessage
		if err := json.Unmarshal(data, &saved); err != nil {
			b.Fatal(err)
		}
		if saved.ID != msg.ID || saved.Status != "processed" {
			b.Fatalf("expected processed message %s, got %+v", msg.ID, saved)
		}
		if err := store.Remove(msg.ID); err != nil {
			b.Fatal(err)
		}
		if len(store.messages) != 0 {
			b.Fatal("outbox not empty after removing processed event")
		}
	}
}

func BenchmarkEnqueueParallel(b *testing.B) {
	q := benchmarkQueue(b, "orders.log", true)
	messages := benchmarkMessages(b.N)
	var next atomic.Int64

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			msg := messages[next.Add(1)-1]
			if err := q.Enqueue(msg); err != nil {
				b.Error(err)
				return
			}
		}
	})
	b.StopTimer()
	if got := q.Size(); got != b.N {
		b.Fatalf("enqueued %d messages, want %d", got, b.N)
	}
}
