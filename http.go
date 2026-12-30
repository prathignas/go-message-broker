package main

import (
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"net/url"
	"unicode/utf8"
)

var errInvalidGroup = errors.New("invalid group name")

const maxBody = 1 << 20

func respond(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(value); err != nil {
		log.Printf("write response: %v", err)
	}
}

func fail(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, errInvalidGroup):
		http.Error(w, err.Error(), 400)
	case errors.Is(err, errNotInFlight), errors.Is(err, errMissing):
		http.Error(w, err.Error(), http.StatusNotFound)
	case errors.Is(err, errReceipt), errors.Is(err, errTransferring):
		http.Error(w, err.Error(), http.StatusConflict)
	default:
		log.Printf("broker operation failed: %v", err)
		http.Error(w, "broker operation failed", http.StatusInternalServerError)
	}
}

func publish(status string, save func(string) (string, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			http.Error(w, "request exceeds 1 MiB", 413)
			return
		}
		var body struct {
			Payload *string `json:"payload"`
		}
		if err != nil || !utf8.Valid(data) || json.Unmarshal(data, &body) != nil || body.Payload == nil {
			http.Error(w, "expected one JSON object with a string payload", 400)
			return
		}
		id, err := save(*body.Payload)
		if err != nil {
			fail(w, err)
			return
		}
		respond(w, 201, map[string]string{"status": status, "id": id})
	}
}

func (q *Queue) publish(payload string) (string, error) {
	id, err := newID()
	if err != nil {
		return "", err
	}
	return id, q.Enqueue(Message{ID: id, Payload: payload})
}

// A ServeMux GET pattern also matches HEAD. Reject it for stateful reads.
func readDelivery(fetch func(*http.Request) (any, bool, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", "GET")
			http.Error(w, "GET only", 405)
			return
		}
		item, ok, err := fetch(r)
		if err != nil {
			fail(w, err)
			return
		}
		if !ok {
			w.WriteHeader(204)
			return
		}
		respond(w, 200, item)
	}
}

func registerOrderRoutes(mux *http.ServeMux, q *Queue) {
	mux.HandleFunc("POST /order/publish", publish("enqueued", q.publish))
	mux.HandleFunc("GET /order/work", readDelivery(func(r *http.Request) (any, bool, error) {
		item, ok, err := q.claim()
		return map[string]string{"id": item.msg.ID, "payload": item.msg.Payload, "receipt": item.receipt}, ok, err
	}))
	for _, action := range []string{"ack", "nack"} {
		mux.HandleFunc("POST /order/"+action, func(w http.ResponseWriter, r *http.Request) {
			query := r.URL.Query()
			id, receipt := query.Get("id"), query.Get("receipt")
			if err := q.settle(id, receipt, action == "ack"); err != nil {
				fail(w, err)
				return
			}
			respond(w, 200, map[string]string{"id": id, "status": action + "ed"})
		})
	}
}

func (p *OutboxPoller) routes() http.Handler {
	mux := http.NewServeMux()
	registerOrderRoutes(mux, p.orderQueue)
	mux.HandleFunc("POST /notify/publish", publish("enqueued", p.notifQueue.publish))
	mux.HandleFunc("GET /notify/subscribe", readDelivery(func(r *http.Request) (any, bool, error) {
		query, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil || len(query["group"]) > 1 {
			return nil, false, errInvalidGroup
		}
		group := query.Get("group")
		if group == "" {
			group = "default"
		}
		if !utf8.ValidString(group) {
			return nil, false, errInvalidGroup
		}
		return p.notifQueue.subscribe(group)
	}))
	mux.HandleFunc("GET /notify/offsets", func(w http.ResponseWriter, r *http.Request) {
		respond(w, 200, p.notifQueue.groupOffsets())
	})
	mux.HandleFunc("POST /event/publish", publish("queued in outbox", func(payload string) (string, error) {
		m, err := p.store.add(payload)
		return m.ID, err
	}))
	mux.HandleFunc("GET /outbox/all", func(w http.ResponseWriter, r *http.Request) {
		respond(w, 200, p.store.List())
	})
	mux.HandleFunc("GET /outbox/pending", func(w http.ResponseWriter, r *http.Request) {
		respond(w, 200, p.store.GetPending())
	})
	mux.HandleFunc("GET /dlq", func(w http.ResponseWriter, r *http.Request) {
		items := p.dlq.List()
		respond(w, 200, map[string]any{"count": len(items), "messages": items})
	})
	for _, action := range []string{"retry", "discard"} {
		mux.HandleFunc("POST /dlq/"+action, func(w http.ResponseWriter, r *http.Request) {
			id := r.URL.Query().Get("id")
			op, status := p.retry, "requeued"
			if action == "discard" {
				op, status = p.discard, "discarded"
			}
			if err := op(id); err != nil {
				fail(w, err)
				return
			}
			respond(w, 200, map[string]string{"id": id, "status": status})
		})
	}
	return mux
}
