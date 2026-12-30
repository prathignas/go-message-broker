package main

import (
	"errors"
	"strconv"
	"sync"
	"testing"
)

// Helper: create a temporary queue for testing
func newRaceQueue(t *testing.T, work bool) *Queue {
	t.Helper()

	q, err := NewQueue(t.TempDir()+"/test.log", work)

	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		q.file.Close()
	})

	return q
}

// TEST 1: 20 workers compete for one message
func TestConcurrentConsume(t *testing.T) {

	q := newRaceQueue(t, true)

	err := q.Enqueue(Messege{
		ID:      "101",
		Payload: "Assign delivery partner",
	})

	if err != nil {
		t.Fatal(err)
	}

	const workers = 20

	start := make(chan struct{})
	results := make(chan bool, workers)

	for i := 0; i < workers; i++ {
		go func() {

			<-start

			msg, ok := q.Consume("")

			if ok && msg.ID != "101" {
				t.Errorf("unexpected message ID: %s", msg.ID)
			}

			results <- ok

		}()
	}

	// Release all workers
	close(start)

	success := 0

	for i := 0; i < workers; i++ {
		if <-results {
			success++
		}
	}

	if success != 1 {
		t.Fatalf("expected 1 consumer, got %d", success)
	}
}

// Helper: launch multiple goroutines together
func runConcurrent(n int, work func(int)) {

	var wg sync.WaitGroup

	start := make(chan struct{})

	wg.Add(n)

	for i := 0; i < n; i++ {
		go func(id int) {

			defer wg.Done()

			<-start

			work(id)

		}(i)
	}

	close(start)

	wg.Wait()
}

// TEST 2: 100 producers publish unique messages
func TestConcurrentEnqueue(t *testing.T) {

	q := newRaceQueue(t, true)

	const producers = 100

	runConcurrent(producers, func(i int) {

		msg := Messege{
			ID:      strconv.Itoa(i),
			Payload: "Order placed",
		}

		if err := q.Enqueue(msg); err != nil {
			t.Error(err)
		}
	})

	if q.Size() != producers {
		t.Fatalf("expected 100 messages, got %d", q.Size())
	}

	// All producers have finished
	ids := make(map[string]bool)

	for _, msg := range q.messages {
		ids[msg.ID] = true
	}

	for i := 0; i < producers; i++ {
		if !ids[strconv.Itoa(i)] {
			t.Fatalf("missing message ID %d", i)
		}
	}
}

// TEST 3: 50 producers publish the same message ID
func TestConcurrentDeduplication(t *testing.T) {

	q := newRaceQueue(t, true)

	runConcurrent(50, func(i int) {

		msg := Messege{
			ID:      "101",
			Payload: "Order placed",
		}

		if err := q.Enqueue(msg); err != nil {
			t.Error(err)
		}
	})

	if q.Size() != 1 {
		t.Fatalf("expected 1 message, got %d", q.Size())
	}

	msg, ok := q.Consume("")

	if !ok || msg.ID != "101" {
		t.Fatal("expected message 101")
	}
}

// TEST 4: ACK and NACK compete for the same message
func TestConcurrentAckNack(t *testing.T) {

	q := newRaceQueue(t, true)

	err := q.Enqueue(Messege{
		ID:      "101",
		Payload: "Order placed",
	})

	if err != nil {
		t.Fatal(err)
	}

	msg, ok := q.Consume("")

	if !ok {
		t.Fatal("failed to consume message")
	}

	var ackErr error
	var nackSuccess bool

	runConcurrent(2, func(i int) {

		if i == 0 {
			ackErr = q.Ack(msg.ID)
		} else {
			nackSuccess = q.Nack(msg.ID)
		}
	})

	ackSuccess := ackErr == nil

	if ackErr != nil && !errors.Is(ackErr, errNotInFlight) {
		t.Fatal(ackErr)
	}

	// Exactly one operation should succeed
	if ackSuccess == nackSuccess {
		t.Fatal("exactly one of ACK or NACK must succeed")
	}

	if ackSuccess && q.Size() != 0 {
		t.Fatal("ACK succeeded but queue is not empty")
	}

	if nackSuccess && q.Size() != 1 {
		t.Fatal("NACK succeeded but message was not returned")
	}

	if len(q.inFlight) != 0 {
		t.Fatal("message still exists in flight")
	}
}

// TEST 5: Concurrent outbox publishing and reading
func TestConcurrentOutbox(t *testing.T) {

	store, err := NewOutboxStore(
		t.TempDir() + "/outbox.log",
	)

	if err != nil {
		t.Fatal(err)
	}

	defer store.file.Close()

	const total = 30

	runConcurrent(total*2, func(i int) {

		if i < total {

			_, err := store.add("order-" + strconv.Itoa(i))

			if err != nil {
				t.Error(err)
			}

		} else {

			store.GetReady()
		}
	})

	ready := store.GetReady()

	if len(ready) != total {
		t.Fatalf("expected %d messages, got %d",
			total, len(ready))
	}

	payloads := make(map[string]bool)

	for _, msg := range ready {
		payloads[msg.Payload] = true
	}

	for i := 0; i < total; i++ {
		if !payloads["order-"+strconv.Itoa(i)] {
			t.Fatalf("missing order %d", i)
		}
	}
}

// TEST 6: Multiple pub/sub consumer groups
func TestConcurrentPubSub(t *testing.T) {

	q := newRaceQueue(t, false)

	const total = 20

	for i := 0; i < total; i++ {

		err := q.Enqueue(Messege{
			ID:      strconv.Itoa(i),
			Payload: "Order placed",
		})

		if err != nil {
			t.Fatal(err)
		}
	}

	groups := []string{
		"notification",
		"analytics",
		"billing",
	}

	runConcurrent(len(groups), func(i int) {

		group := groups[i]

		for j := 0; j < total; j++ {

			msg, ok := q.Consume(group)

			if !ok {
				t.Errorf("%s failed to consume message %d",
					group, j)
				return
			}

			if msg.ID != strconv.Itoa(j) {
				t.Errorf("%s expected ID %d, got %s",
					group, j, msg.ID)
				return
			}
		}

		// No extra messages should remain for this group
		_, ok := q.Consume(group)

		if ok {
			t.Errorf("%s received extra messages", group)
		}
	})
}
