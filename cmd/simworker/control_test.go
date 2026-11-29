package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/muyuzhong/seamline/internal/broker"
	"github.com/muyuzhong/seamline/internal/hotwindow"
	"github.com/muyuzhong/seamline/internal/model"
	"github.com/muyuzhong/seamline/internal/server"
)

func newSimEnv(t *testing.T, cfg broker.Config) (*broker.Broker, string, *atomic.Bool) {
	t.Helper()
	b := broker.New(hotwindow.NewMemoryStorage(), cfg)
	h := server.NewHandler(b, server.Config{})
	partitioned := &atomic.Bool{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if partitioned.Load() {
			http.Error(w, "partitioned", http.StatusServiceUnavailable)
			return
		}
		h.ServeHTTP(w, r)
	}))
	t.Cleanup(func() {
		_ = b.Close()
		srv.Close()
	})
	return b, srv.URL, partitioned
}

func subscribeEvents(t *testing.T, b *broker.Broker, sid string) *broker.Subscription {
	t.Helper()
	sub, err := b.Subscribe(context.Background(), sid, model.Cursor{})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	t.Cleanup(sub.Cancel)
	return sub
}

func startWorker(ctx context.Context, cfg simConfig) <-chan error {
	done := make(chan error, 1)
	go func() {
		_, err := runSimulation(ctx, cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
		done <- err
	}()
	return done
}

func waitWorker(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(5 * time.Second):
		t.Fatalf("worker did not stop")
		return nil
	}
}

func nextOfType(t *testing.T, sub *broker.Subscription, eventType string) model.Event {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case d, ok := <-sub.Events:
			if !ok {
				t.Fatalf("event stream closed: %v", sub.Err())
			}
			if d.Event.Type == eventType {
				return d.Event
			}
		case <-deadline:
			t.Fatalf("timed out waiting for %s", eventType)
		}
	}
}

func submit(t *testing.T, b *broker.Broker, sid string, req model.PublishRequest) {
	t.Helper()
	if _, err := b.Submit(context.Background(), sid, req); err != nil {
		t.Fatalf("Submit %s: %v", req.Type, err)
	}
}

func TestWorkerFollowsSteerAndCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	b, url, _ := newSimEnv(t, broker.Config{})
	const sid = "sim"
	events := subscribeEvents(t, b, sid)

	done := startWorker(ctx, simConfig{base: url, session: sid, runID: "run_t", prompt: "go", text: strings.Repeat("word ", 400), delay: 10 * time.Millisecond, attempts: 1})
	nextOfType(t, events, "assistant_delta")
	submit(t, b, sid, model.PublishRequest{Type: model.TypeSteer, Payload: json.RawMessage(`{"text":"focus on Redis"}`)})
	var steer struct {
		Content string `json:"content"`
		Steer   bool   `json:"steer"`
	}
	got := nextOfType(t, events, "user_message")
	if err := json.Unmarshal(got.Payload, &steer); err != nil || steer.Content != "focus on Redis" || !steer.Steer || got.RunID != "run_t" {
		t.Fatalf("a steer must become a user_message in the same run: %+v (%s)", got, got.Payload)
	}
	nextOfType(t, events, "assistant_delta")

	submit(t, b, sid, model.PublishRequest{Type: model.TypeCancel, Payload: json.RawMessage(`{"reason":"user"}`)})
	if got := nextOfType(t, events, model.TypeRunInterrupted); string(got.Payload) != `{"reason":"cancelled","run_id":"run_t"}` {
		t.Fatalf("a cancel must end the run with run_interrupted: %+v (%s)", got, got.Payload)
	}
	if err := waitWorker(t, done); !errors.Is(err, errCancelled) {
		t.Fatalf("runSimulation = %v, want errCancelled", err)
	}
	if snap, _, _ := b.Inspect(ctx, sid); snap.Meta.State != model.StateInterrupted {
		t.Fatalf("session state = %s, want interrupted", snap.Meta.State)
	}
}
