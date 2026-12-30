package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func requestAPI(t *testing.T, handler http.Handler, method, path, body string, status int) string {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	res := httptest.NewRecorder()
	handler.ServeHTTP(res, req)
	if res.Code != status {
		t.Fatalf("%s %s returned %d (%s), want %d", method, path, res.Code, res.Body.String(), status)
	}
	return res.Body.String()
}

func TestHTTPEventFanout(t *testing.T) {
	p := newIntegrationPoller(t)
	handler := p.routes()
	result := requestAPI(t, handler, "POST", "/event/publish", `{"payload":"books"}`, 201)
	var published struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal([]byte(result), &published); err != nil || published.ID == "" {
		t.Fatalf("invalid event publish response: %s", result)
	}
	requestAPI(t, handler, "GET", "/notify/subscribe", "", 204)
	requestOrder(t, handler, "GET", "work", "", 204)
	if err := p.processPending(); err != nil {
		t.Fatal(err)
	}
	want := Message{ID: published.ID, Payload: "books"}
	job := fetchWork(t, handler)
	if job.Message != want {
		t.Fatalf("unexpected work: %+v", job)
	}
	requestOrder(t, handler, "POST", "ack"+job.query(), "", 200)
	unblock := blockRewrite(t, p.notifQueue.offsetFile)
	requestAPI(t, handler, "GET", "/notify/subscribe", "", 500)
	unblock()
	for _, path := range []string{"/notify/subscribe", "/notify/subscribe?group=billing"} {
		result := requestAPI(t, handler, "GET", path, "", 200)
		var msg Message
		if err := json.Unmarshal([]byte(result), &msg); err != nil || msg != want {
			t.Fatalf("%s returned unexpected notification: %s", path, result)
		}
		requestAPI(t, handler, "GET", path, "", 204)
	}
}

func TestHTTPRejectsInvalidPublishes(t *testing.T) {
	p := newIntegrationPoller(t)
	handler := p.routes()
	oversized := `{"payload":"` + strings.Repeat("x", 1<<20) + `"}`
	for _, path := range []string{"/order/publish", "/notify/publish", "/event/publish"} {
		requestAPI(t, handler, "GET", path, "", 405)
		for _, body := range []string{`{`, `{"payload":5}`, `{"payload":"ok"}{}`} {
			requestAPI(t, handler, "POST", path, body, 400)
		}
		requestAPI(t, handler, "POST", path, oversized, 413)
	}
	if p.orderQueue.Size() != 0 || p.notifQueue.Size() != 0 || len(p.store.List()) != 0 {
		t.Fatal("invalid publish changed broker state")
	}
}

func TestInvalidGroupDoesNotAdvanceOffsets(t *testing.T) {
	p := newIntegrationPoller(t)
	handler := p.routes()
	requestAPI(t, handler, "POST", "/notify/publish", `{"payload":"ready"}`, 201)
	for _, query := range []string{"group=%zz", "group=%FF", "group=a;b", "group=a&group=b"} {
		requestAPI(t, handler, "GET", "/notify/subscribe?"+query, "", 400)
	}
	requestAPI(t, handler, "HEAD", "/notify/subscribe", "", 405)
	if offsets := p.notifQueue.groupOffsets(); len(offsets) != 0 {
		t.Fatalf("rejected requests changed offsets: %v", offsets)
	}
	requestAPI(t, handler, "GET", "/notify/subscribe", "", 200)
}
