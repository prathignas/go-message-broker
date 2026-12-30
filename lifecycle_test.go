package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestDirectoryLockPreventsSecondWriter(t *testing.T) {
	dir := t.TempDir()
	lock, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := run(ctx, dir, "127.0.0.1:0"); !errors.Is(err, syscall.EWOULDBLOCK) {
		t.Fatalf("second writer was not rejected by the lock: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "orders.log")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("second writer touched the data directory: %v", err)
	}
}

func TestPollerShutdown(t *testing.T) {
	p := newIntegrationPoller(t)
	event := publishIntegrationEvent(t, p.store)
	p.Start()
	t.Cleanup(p.Stop)
	deadline := time.After(5 * time.Second)
	for len(p.store.GetPending()) > 0 {
		select {
		case <-deadline:
			t.Fatal("background delivery timed out")
		case <-time.After(10 * time.Millisecond):
		}
	}
	p.Stop()
	assertDelivered(t, p, event)
	// No other goroutine can use the files after Stop returns.
	p.Stop()
}

func TestCleanupCommitsBeforeForgetting(t *testing.T) {
	p := newIntegrationPoller(t)
	first := publishIntegrationEvent(t, p.store)
	if err := p.processPending(); err != nil {
		t.Fatal(err)
	}
	pending := publishIntegrationEvent(t, p.store)
	if n := p.store.Cleanup(time.Hour); n != 0 {
		t.Fatal("removed a fresh event")
	}
	unblock := blockRewrite(t, p.store.file.path)
	if n := p.store.Cleanup(0); n != 0 {
		t.Fatal("reported successful cleanup on failed rewrite")
	}
	if _, ok := p.store.Get(first.ID); !ok {
		t.Fatal("lost processed event after failed rewrite")
	}
	unblock()
	if n := p.store.Cleanup(0); n != 1 {
		t.Fatalf("removed %d events, want 1", n)
	}
	reopened, _ := openRestartOutbox(t, p.store.file.path)
	assertOutboxEvent(t, reopened, pending, "pending")
}

func TestDeadLetterHTTP(t *testing.T) {
	p := newIntegrationPoller(t)
	handler := p.routes()
	for _, id := range []string{"keep", "drop"} {
		if err := p.dlq.Add(OutboxMessage{ID: id, Status: "failed", Attempts: maxAttempts, CreatedAt: time.Now()}); err != nil {
			t.Fatal(err)
		}
	}
	var listing struct {
		Count int `json:"count"`
	}
	raw := requestAPI(t, handler, http.MethodGet, "/dlq", "", 200)
	if err := json.Unmarshal([]byte(raw), &listing); err != nil || listing.Count != 2 {
		t.Fatalf("invalid listing: %s", raw)
	}
	unblock := blockRewrite(t, p.dlq.file.path)
	requestAPI(t, handler, "POST", "/dlq/discard?id=drop", "", 500)
	requestAPI(t, handler, "POST", "/dlq/retry?id=keep", "", 500)
	requestAPI(t, handler, "POST", "/dlq/discard?id=keep", "", 409)
	unblock()
	requestAPI(t, handler, "POST", "/dlq/retry?id=keep", "", 200)
	requestAPI(t, handler, "POST", "/dlq/discard?id=keep", "", 404)
	requestAPI(t, handler, "POST", "/dlq/discard?id=drop", "", 200)
	requestAPI(t, handler, "POST", "/dlq/discard?id=drop", "", 404)
	if len(p.dlq.List()) != 0 {
		t.Fatal("remaining dead letters")
	}
	assertOutboxEvent(t, p.store, Message{ID: "keep"}, "pending")
}
