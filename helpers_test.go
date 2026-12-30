package main

import "log"

// Internal test helpers. HTTP handlers must use claim and settle with a receipt.
func (q *Queue) Consume(group string) (Message, bool) {
	if q.isWorkQueue {
		item, ok, err := q.claim()
		if err != nil {
			log.Printf("claim: %v", err)
		}
		return item.msg, ok
	}
	msg, ok, err := q.subscribe(group)
	if err != nil {
		log.Printf("subscribe: %v", err)
	}
	return msg, ok
}

func (q *Queue) currentReceipt(id string) string {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.inFlight[id].receipt
}

func (q *Queue) Ack(id string) error { return q.settle(id, q.currentReceipt(id), true) }
func (q *Queue) Nack(id string) bool { return q.settle(id, q.currentReceipt(id), false) == nil }
func (q *Queue) Size() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.messages)
}

// SetFailWrites is used only by in-process fault injection tests.
func (q *Queue) SetFailWrites(on bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.failWrites = on
}
