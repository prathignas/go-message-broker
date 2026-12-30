package main

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Run with go test -race day21-ack.go day21-ack_test.go
func openWorkQueue(t *testing.T, path string, ids ...string) *Queue {
	t.Helper()
	q, err := NewQueue(path, true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { q.file.Close() })
	for _, id := range ids {
		if err := q.Enqueue(Messege{ID: id, Payload: "job " + id}); err != nil {
			t.Fatal(err)
		}
	}
	return q
}

func expectWork(t *testing.T, q *Queue, id string) {
	t.Helper()
	msg, ok := q.Consume("")
	if ok != (id != "") || msg.ID != id {
		t.Fatalf("Consume returned (%+v, %v), want ID %q", msg, ok, id)
	}
}

func TestAckPreservesOtherWorkAcrossRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "orders.log")
	q := openWorkQueue(t, path, "a", "b", "c")
	expectWork(t, q, "a")
	expectWork(t, q, "b")
	if err := q.Ack("a"); err != nil {
		t.Fatal(err)
	}
	// Both the waiting job and the other worker's unacked job must survive.
	recovered := openWorkQueue(t, path)
	if recovered.Size() != 2 || !recovered.seen["b"] || !recovered.seen["c"] {
		t.Fatalf("unexpected recovered work: %+v", recovered.messages)
	}
	if err := q.Ack("b"); err != nil {
		t.Fatal(err)
	}
	if err := q.Enqueue(Messege{ID: "d"}); err != nil {
		t.Fatal(err)
	}
	restarted := openWorkQueue(t, path)
	expectWork(t, restarted, "c")
	expectWork(t, restarted, "d")
	expectWork(t, restarted, "")
}

func TestAckSaveFailureAllowsRetry(t *testing.T) {
	path := filepath.Join(t.TempDir(), "orders.log")
	q := openWorkQueue(t, path, "a")
	expectWork(t, q, "a")
	before := q.inFlight["a"]
	mux := http.NewServeMux()
	registerOrderRoutes(mux, q)

	// Block the temp file even when running with elevated permissions.
	if err := os.Mkdir(path+".tmp", 0700); err != nil {
		t.Fatal(err)
	}
	requestOrder(t, mux, "POST", "ack?id=a", "", 500)
	if q.inFlight["a"] != before {
		t.Fatal("failed ACK changed the in-flight message or deadline")
	}
	expectWork(t, q, "")
	expectWork(t, openWorkQueue(t, path), "a")
	if err := os.Remove(path + ".tmp"); err != nil {
		t.Fatal(err)
	}
	requestOrder(t, mux, "POST", "ack?id=a", "", 200)
	requestOrder(t, mux, "POST", "ack?id=a", "", 404)
	expectWork(t, openWorkQueue(t, path), "")
}

func TestVisibilityTimeout(t *testing.T) {
	q := openWorkQueue(t, filepath.Join(t.TempDir(), "orders.log"), "a")
	expectWork(t, q, "a")
	expectWork(t, q, "")
	item := q.inFlight["a"]
	item.deadline = time.Now().Add(-time.Second)
	q.inFlight["a"] = item
	expectWork(t, q, "a")
	expectWork(t, q, "")
}

func TestDuplicateEnqueue(t *testing.T) {
	path := filepath.Join(t.TempDir(), "orders.log")
	q := openWorkQueue(t, path, "a", "a")
	if q.Size() != 1 {
		t.Fatal("duplicate enqueue")
	}
	restarted := openWorkQueue(t, path, "a")
	expectWork(t, restarted, "a")
	expectWork(t, restarted, "")
}

func TestConcurrentAck(t *testing.T) {
	q := openWorkQueue(t, filepath.Join(t.TempDir(), "orders.log"), "a")
	expectWork(t, q, "a")
	results := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func() { results <- q.Ack("a") }()
	}
	first, second := <-results, <-results
	if first != nil {
		first, second = second, first
	}
	if first != nil || !errors.Is(second, errNotInFlight) {
		t.Fatalf("expected one ACK and one rejection, got %v and %v", first, second)
	}
}

func requestOrder(t *testing.T, handler http.Handler, method, route, body string, status int) string {
	t.Helper()
	req := httptest.NewRequest(method, "/order/"+route, strings.NewReader(body))
	res := httptest.NewRecorder()
	handler.ServeHTTP(res, req)
	if res.Code != status {
		t.Fatalf("%s %s returned %d (%s), want %d", method, route, res.Code, res.Body.String(), status)
	}
	return res.Body.String()
}

func TestOrderHTTP(t *testing.T) {
	q := openWorkQueue(t, filepath.Join(t.TempDir(), "orders.log"))
	mux := http.NewServeMux()
	registerOrderRoutes(mux, q)
	for _, route := range []string{"ack", "nack"} {
		requestOrder(t, mux, "GET", route, "", 405)
		requestOrder(t, mux, "POST", route+"?id=unknown", "", 404)
	}
	requestOrder(t, mux, "POST", "publish", `{"payload":"first"}`, 201)
	first := requestOrder(t, mux, "GET", "work", "", 200)
	var msg Messege
	if err := json.Unmarshal([]byte(first), &msg); err != nil || msg.ID == "" || msg.Payload != "first" {
		t.Fatalf("unexpected work response: %s", first)
	}
	requestOrder(t, mux, "GET", "work", "", 204)
	requestOrder(t, mux, "POST", "publish", `{"payload":"second"}`, 201)
	requestOrder(t, mux, "POST", "nack?id="+msg.ID, "", 200)
	requestOrder(t, mux, "POST", "nack?id="+msg.ID, "", 404)
	if next := requestOrder(t, mux, "GET", "work", "", 200); next != first {
		t.Fatalf("NACK should return the same job first, got %s", next)
	}
	requestOrder(t, mux, "POST", "ack?id="+msg.ID, "", 200)
	if second, ok := q.Consume(""); !ok || second.Payload != "second" {
		t.Fatalf("expected second job, got %+v", second)
	}
	requestOrder(t, mux, "GET", "work", "", 204)
}
