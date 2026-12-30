package main

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"path/filepath"
	"testing"
	"time"
)

func openWorkQueue(t *testing.T, path string, ids ...string) *Queue {
	t.Helper()
	q, err := NewQueue(path, true)
	if err != nil {
		t.Fatal(err)
	}
	restartLogCloser(t, q.file)
	for _, id := range ids {
		if err := q.Enqueue(Message{ID: id, Payload: "job " + id}); err != nil {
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
	if err := q.Enqueue(Message{ID: "d"}); err != nil {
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
	route := "ack?id=a&receipt=" + url.QueryEscape(before.receipt)
	mux := http.NewServeMux()
	registerOrderRoutes(mux, q)

	unblock := blockRewrite(t, path)
	requestOrder(t, mux, "POST", route, "", 500)
	if q.inFlight["a"] != before {
		t.Fatal("failed ACK changed the in-flight message or deadline")
	}
	expectWork(t, q, "")
	expectWork(t, openWorkQueue(t, path), "a")
	unblock()
	requestOrder(t, mux, "POST", route, "", 200)
	requestOrder(t, mux, "POST", route, "", 404)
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
	return requestAPI(t, handler, method, "/order/"+route, body, status)
}

type workResponse struct {
	Message
	Receipt string `json:"receipt"`
}

func (job workResponse) query() string {
	return "?id=" + url.QueryEscape(job.ID) + "&receipt=" + url.QueryEscape(job.Receipt)
}

func fetchWork(t *testing.T, handler http.Handler) workResponse {
	t.Helper()
	result := requestOrder(t, handler, "GET", "work", "", 200)
	var job workResponse
	if err := json.Unmarshal([]byte(result), &job); err != nil || job.ID == "" || job.Receipt == "" {
		t.Fatalf("invalid delivery: %s", result)
	}
	return job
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
	first := fetchWork(t, mux)
	if first.Payload != "first" {
		t.Fatalf("unexpected work response: %+v", first)
	}
	requestOrder(t, mux, "GET", "work", "", 204)
	requestOrder(t, mux, "POST", "publish", `{"payload":"second"}`, 201)
	requestOrder(t, mux, "POST", "nack"+first.query(), "", 200)
	requestOrder(t, mux, "POST", "nack"+first.query(), "", 404)
	next := fetchWork(t, mux)
	if next.Message != first.Message || next.Receipt == first.Receipt {
		t.Fatalf("NACK should return the same job with a new receipt, got %+v", next)
	}
	for _, route := range []string{"ack", "nack"} {
		requestOrder(t, mux, "POST", route+"?id="+first.ID, "", 409)
		requestOrder(t, mux, "POST", route+first.query(), "", 409)
	}
	requestOrder(t, mux, "POST", "ack"+next.query(), "", 200)
	if second, ok := q.Consume(""); !ok || second.Payload != "second" {
		t.Fatalf("expected second job, got %+v", second)
	}
	requestOrder(t, mux, "GET", "work", "", 204)
}

func TestTimeoutFencesPreviousWorker(t *testing.T) {
	q := openWorkQueue(t, filepath.Join(t.TempDir(), "orders.log"), "a")
	mux := http.NewServeMux()
	registerOrderRoutes(mux, q)
	old := fetchWork(t, mux)
	item := q.inFlight[old.ID]
	item.deadline = time.Now().Add(-time.Second)
	q.inFlight[old.ID] = item
	current := fetchWork(t, mux)
	if current.Message != old.Message || current.Receipt == old.Receipt {
		t.Fatal("timed-out work must be redelivered with a new receipt")
	}
	requestOrder(t, mux, "POST", "ack"+old.query(), "", 409)
	requestOrder(t, mux, "POST", "nack"+old.query(), "", 409)
	requestOrder(t, mux, "POST", "ack"+current.query(), "", 200)
}
