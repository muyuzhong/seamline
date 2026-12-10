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

type eventFeed struct {
	st    *broker.Stream
	queue []model.Event
}

func subscribeEvents(t *testing.T, b *broker.Broker, sid string) *eventFeed {
	t.Helper()
	st, err := b.OpenStream(context.Background(), sid, model.Cursor{})
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	t.Cleanup(st.Close)
	return &eventFeed{st: st}
}

func (f *eventFeed) next(t *testing.T, ctx context.Context) model.Event {
	t.Helper()
	for len(f.queue) == 0 {
		_, evs, wait, err := f.st.Next(ctx)
		if err != nil {
			t.Fatalf("event stream ended: %v", err)
		}
		for _, raw := range evs {
			var e model.Event
			if err := json.Unmarshal(raw.JSON, &e); err != nil {
				t.Fatalf("decode %s: %v", raw.JSON, err)
			}
			f.queue = append(f.queue, e)
		}
		if len(f.queue) > 0 || wait == nil {
			continue
		}
		select {
		case <-wait:
		case <-ctx.Done():
			t.Fatalf("timed out waiting for an event")
		}
	}
	e := f.queue[0]
	f.queue = f.queue[1:]
	return e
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

func nextOfType(t *testing.T, f *eventFeed, eventType string) model.Event {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for {
		if e := f.next(t, ctx); e.Type == eventType {
			return e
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
