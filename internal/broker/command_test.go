package broker

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/muyuzhong/seamline/internal/hotwindow"
	"github.com/muyuzhong/seamline/internal/model"
)

func command(cmdType, runID, key string) model.PublishRequest {
	req := ev(cmdType, "")
	req.RunID, req.IdempotencyKey = runID, key
	return req
}

func mustSubmit(t *testing.T, b *Broker, sessionID string, req model.PublishRequest) model.PublishResult {
	t.Helper()
	res, err := b.Submit(context.Background(), sessionID, req)
	if err != nil {
		t.Fatalf("Submit(%s, %s): %v", sessionID, req.Type, err)
	}
	return res
}

func TestCommandsReachLateAndReconnectingWorkers(t *testing.T) {
	ctx := context.Background()
	b := New(hotwindow.NewMemoryStorage(), Config{})
	closeBroker(t, b)
	const sid = "control"

	if _, err := b.Submit(ctx, sid, command(model.TypeCancel, "", "")); !errors.Is(err, ErrNoActiveRun) {
		t.Fatalf("want ErrNoActiveRun, got %v", err)
	}
	events, err := subscribe(ctx, b, sid, model.Cursor{})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer events.Close()
	start := ev(model.TypeRunStarted, "")
	start.RunID = "run_a"
	mustPublish(t, b, sid, start)
	if _, err := b.Submit(ctx, sid, command(model.TypeSteer, "run_b", "")); !errors.Is(err, ErrRunMismatch) {
		t.Fatalf("want ErrRunMismatch, got %v", err)
	}
	early := mustSubmit(t, b, sid, command(model.TypeSteer, "", "ui-1"))

	worker, err := subscribeCommands(ctx, b, sid, model.Cursor{})
	if err != nil {
		t.Fatalf("SubscribeCommands: %v", err)
	}
	if got := recvEvent(t, worker); got.Seq != 1 || got.Type != model.TypeSteer || got.RunID != "run_a" {
		t.Fatalf("a command sent before the worker subscribed must be replayed, got %+v", got)
	}
	mustSubmit(t, b, sid, command(model.TypeCancel, "run_a", "ui-2"))
	if got := recvEvent(t, worker); got.Seq != 2 || got.Type != model.TypeCancel {
		t.Fatalf("want the live cancel, got %+v", got)
	}
	worker.Close()

	resumed, err := subscribeCommands(ctx, b, sid, early.Cursor())
	if err != nil {
		t.Fatalf("SubscribeCommands(resume): %v", err)
	}
	defer resumed.Close()
	if got := recvEvent(t, resumed); got.Seq != 2 {
		t.Fatalf("a reconnect must resume after its cursor, got %+v", got)
	}

	end := ev(model.TypeRunInterrupted, "")
	end.RunID = "run_a"
	mustPublish(t, b, sid, end)
	if res := mustSubmit(t, b, sid, command(model.TypeCancel, "run_a", "ui-2")); !res.Deduplicated || res.Seq != 2 {
		t.Fatalf("a retried cancel after the run ended must be deduplicated, not rejected: %+v", res)
	}
	if meta := mustInspect(t, b, sid); meta.CommandEarliestSeq != 3 || meta.CommandLatestSeq != 2 || meta.ActiveRunID != "" {
		t.Fatalf("the end of the run must drop its commands: %+v", meta)
	}
	for _, want := range []string{model.TypeRunStarted, model.TypeRunInterrupted} {
		if got := recvEvent(t, events); got.Type != want {
			t.Fatalf("commands must never reach event subscribers or consume event seqs: got %+v, want %s", got, want)
		}
	}
}

func TestCommandsDoNotKeepAnIdleRunAlive(t *testing.T) {
	ctx := context.Background()
	b := New(hotwindow.NewMemoryStorage(), Config{ActiveRunIdleTimeout: 80 * time.Millisecond, SweepInterval: 5 * time.Millisecond})
	closeBroker(t, b)
	const sid = "idle-steer"

	mustPublish(t, b, sid, ev(model.TypeRunStarted, ""))
	waitFor(t, "idle sealing despite steady commands", func() bool {
		_, err := b.Submit(ctx, sid, ev(model.TypeSteer, textPayload("still there?")))
		return errors.Is(err, ErrNoActiveRun)
	})
	if meta := mustInspect(t, b, sid); meta.State != model.StateFailed || meta.CommandEarliestSeq != meta.CommandLatestSeq+1 {
		t.Fatalf("the sealed run must be failed with its commands dropped: %+v", meta)
	}
}
