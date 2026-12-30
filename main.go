package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, "data", "127.0.0.1:8080"); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, dir, addr string) error {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	lock, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return fmt.Errorf("cannot lock data directory %s: %w", dir, err)
	}
	notifications, err := NewQueue(filepath.Join(dir, "notifications.log"), false)
	if err != nil {
		return fmt.Errorf("notifications: %w", err)
	}
	defer notifications.file.Close()
	orders, err := NewQueue(filepath.Join(dir, "orders.log"), true)
	if err != nil {
		return fmt.Errorf("orders: %w", err)
	}
	defer orders.file.Close()
	store, err := NewOutboxStore(filepath.Join(dir, "outbox.log"))
	if err != nil {
		return fmt.Errorf("outbox: %w", err)
	}
	defer store.file.Close()
	dead, err := NewDeadLetterQueue(filepath.Join(dir, "dlq.log"))
	if err != nil {
		return fmt.Errorf("dead letters: %w", err)
	}
	defer dead.file.Close()

	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	poller := NewOutboxPoller(store, dead, notifications, orders)
	poller.Start()
	defer poller.Stop()
	server := &http.Server{
		Handler:           poller.routes(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       time.Minute,
	}
	log.Printf("listening on http://%s", listener.Addr())
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	select {
	case err := <-done:
		return errors.Join(err, server.Shutdown(context.Background()))
	case <-ctx.Done():
		// Wait for active operations before closing any of their log files.
		if err := server.Shutdown(context.Background()); err != nil {
			return err
		}
		if err := <-done; !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	}
}
