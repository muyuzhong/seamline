package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/muyuzhong/seamline/internal/broker"
	"github.com/muyuzhong/seamline/internal/hotwindow"
	"github.com/muyuzhong/seamline/internal/model"
	"github.com/muyuzhong/seamline/internal/server"
)

func TestWorkerFollowsSteerAndCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	b := broker.New(hotwindow.NewMemoryStorage(), broker.Config{})
	srv := httptest.NewServer(server.NewHandler(b, server.Config{}))
	t.Cleanup(func() {
		_ = b.Close()
		srv.Close()
	})
	const sid = "sim"
	events, err := b.Subscribe(ctx, sid, model.Cursor{})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer events.Cancel()

	cfg := simConfig{base: srv.URL, session: sid, runID: "run_t", prompt: "go", text: strings.Repeat("word ", 400), delay: 10 * time.Millisecond, attempts: 1}
	done := make(chan error, 1)
	go func() {
		_, err := runSimulation(ctx, cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
		done <- err
	}()
	next := func(eventType string) model.Event {
		t.Helper()
		deadline := time.After(5 * time.Second)
		for {
			select {
			case d, ok := <-events.Events:
				if !ok {
					t.Fatalf("event stream closed: %v", events.Err())
				}
				if d.Event.Type == eventType {
					return d.Event
				}
			case <-deadline:
				t.Fatalf("timed out waiting for %s", eventType)
			}
		}
	}
	submit := func(cmdType, payload string) {
		t.Helper()
		if _, err := b.Submit(ctx, sid, model.PublishRequest{Type: cmdType, Payload: json.RawMessage(payload)}); err != nil {
			t.Fatalf("Submit %s: %v", cmdType, err)
		}
	}

	next("assistant_delta")
	submit(model.TypeSteer, `{"text":"focus on Redis"}`)
	var steer struct {
		Content string `json:"content"`
		Steer   bool   `json:"steer"`
	}
	got := next("user_message")
	if err := json.Unmarshal(got.Payload, &steer); err != nil || steer.Content != "focus on Redis" || !steer.Steer || got.RunID != "run_t" {
		t.Fatalf("a steer must become a user_message in the same run: %+v (%s)", got, got.Payload)
	}
	next("assistant_delta")

	submit(model.TypeCancel, `{"reason":"user"}`)
	if got := next(model.TypeRunInterrupted); string(got.Payload) != `{"reason":"cancelled","run_id":"run_t"}` {
		t.Fatalf("a cancel must end the run with run_interrupted: %+v (%s)", got, got.Payload)
	}
	select {
	case err := <-done:
		if !errors.Is(err, errCancelled) {
			t.Fatalf("runSimulation = %v, want errCancelled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("worker did not stop after cancel")
	}
	if snap, _, _ := b.Inspect(ctx, sid); snap.Meta.State != model.StateInterrupted {
		t.Fatalf("session state = %s, want interrupted", snap.Meta.State)
	}
}
