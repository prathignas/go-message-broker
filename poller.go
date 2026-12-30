package main

import (
	"errors"
	"log"
	"sync"
	"time"
)

type OutboxPoller struct {
	store                  *OutboxStore
	dlq                    *DeadLetterQueue
	notifQueue, orderQueue *Queue

	// Serialize transitions that span logs, including HTTP retry and discard.
	transfer            sync.Mutex
	stop                chan struct{}
	onceStart, onceStop sync.Once
	wg                  sync.WaitGroup
}

func NewOutboxPoller(store *OutboxStore, dlq *DeadLetterQueue, notifications, orders *Queue) *OutboxPoller {
	return &OutboxPoller{store: store, dlq: dlq, notifQueue: notifications, orderQueue: orders, stop: make(chan struct{})}
}

func (p *OutboxPoller) Start() {
	p.onceStart.Do(func() {
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			delivery := time.NewTicker(100 * time.Millisecond)
			defer delivery.Stop()
			cleanup := time.NewTicker(time.Minute)
			defer cleanup.Stop()
			for {
				select {
				case <-p.stop:
					return
				case <-delivery.C:
					if err := p.moveDeadLetters(); err != nil {
						log.Printf("move dead letters: %v", err)
					}
					if err := p.processPending(); err != nil {
						log.Printf("deliver events: %v", err)
					}
				case <-cleanup.C:
					p.store.Cleanup(time.Hour)
				}
			}
		}()
	})
}

func (p *OutboxPoller) Stop() {
	p.onceStop.Do(func() { close(p.stop) })
	p.wg.Wait()
}

func (p *OutboxPoller) processPending() error {
	p.transfer.Lock()
	defer p.transfer.Unlock()
	var result error
	for _, m := range p.store.GetReady() {
		// A retry may have been interrupted after the outbox append. Complete
		// the transfer before delivery so a stale DLQ copy cannot be replayed.
		if p.dlq != nil {
			if _, ok := p.dlq.Get(m.ID); ok {
				if err := p.dlq.remove(m.ID); err != nil {
					result = errors.Join(result, err)
					continue
				}
			}
		}
		msg := Message{ID: m.ID, Payload: m.Payload}
		var err error
		if e := p.notifQueue.Enqueue(msg); e != nil {
			err = p.store.RecordFailure(m.ID, "notif: "+e.Error())
		} else if e := p.orderQueue.Enqueue(msg); e != nil {
			err = p.store.RecordFailure(m.ID, "order: "+e.Error())
		} else {
			err = p.store.MarkProcessed(m.ID)
		}
		if err != nil {
			result = errors.Join(result, err)
		}
	}
	return result
}

// Copy before deleting. Repeating an interrupted transfer is safe because
// the destination accepts an identical ID only once.
func (p *OutboxPoller) moveDeadLetters() error {
	p.transfer.Lock()
	defer p.transfer.Unlock()
	var result error
	for _, m := range p.store.GetFailed() {
		if err := p.dlq.Add(m); err != nil {
			result = errors.Join(result, err)
			continue
		}
		if err := p.store.Remove(m.ID); err != nil {
			result = errors.Join(result, err)
		}
	}
	return result
}

var errTransferring = errors.New("event transfer is still pending")

func (p *OutboxPoller) retry(id string) error {
	p.transfer.Lock()
	defer p.transfer.Unlock()
	m, ok := p.dlq.Get(id)
	if !ok {
		return errMissing
	}
	if existing, ok := p.store.Get(id); ok && existing.Status != "pending" {
		return errTransferring
	}
	if err := p.store.Requeue(m); err != nil {
		return err
	}
	return p.dlq.remove(id)
}

func (p *OutboxPoller) discard(id string) error {
	p.transfer.Lock()
	defer p.transfer.Unlock()
	if _, ok := p.dlq.Get(id); !ok {
		return errMissing
	}
	if _, ok := p.store.Get(id); ok {
		return errTransferring
	}
	return p.dlq.remove(id)
}
