package broker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/muyuzhong/seamline/internal/hotwindow"
	"github.com/muyuzhong/seamline/internal/model"
)

func TestConcurrentRunStartedAdmitsOneRun(t *testing.T) {
	b := New(hotwindow.NewMemoryStorage(), Config{})
	closeBroker(t, b)
	const sid, workers = "guard", 8

	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req := ev(model.TypeRunStarted, "")
			req.RunID = fmt.Sprintf("run_%d", i)
			_, err := b.Publish(context.Background(), sid, req)
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	admitted := 0
	for err := range errs {
		switch {
		case err == nil:
			admitted++
		case !errors.Is(err, ErrActiveRunExists):
			t.Fatalf("a concurrent run_started must be rejected with ErrActiveRunExists, got %v", err)
		}
	}
	if meta := mustInspect(t, b, sid); admitted != 1 || meta.LatestSeq != 1 || meta.ActiveRunID == "" {
		t.Fatalf("exactly one run must start: admitted=%d meta=%+v", admitted, meta)
	}
}

func TestRunStartedRetryIsDeduplicatedAndStaleRunIsFenced(t *testing.T) {
	ctx := context.Background()
	b := New(hotwindow.NewMemoryStorage(), Config{})
	closeBroker(t, b)
	const sid = "retry"

	start := ev(model.TypeRunStarted, "")
	start.RunID, start.IdempotencyKey = "run_a", "run_a:1"
	first := mustPublish(t, b, sid, start)
	if retry := mustPublish(t, b, sid, start); !retry.Deduplicated || retry.Seq != first.Seq {
		t.Fatalf("a retried run_started must be deduplicated, not rejected: first=%+v retry=%+v", first, retry)
	}
	stale := ev(model.TypeRunFinished, "")
	stale.RunID = "run_old"
	if _, err := b.Publish(ctx, sid, stale); !errors.Is(err, ErrRunMismatch) {
		t.Fatalf("a stale worker must not end the active run, got %v", err)
	}
	if meta := mustInspect(t, b, sid); meta.State != model.StateRunning || meta.ActiveRunID != "run_a" || meta.LatestSeq != 1 {
		t.Fatalf("fenced publishes must leave the run untouched: %+v", meta)
	}
}

func TestHeartbeatValidatesAndCapsTheLease(t *testing.T) {
	ctx := context.Background()
	idle := 200 * time.Millisecond
	b := New(hotwindow.NewMemoryStorage(), Config{ActiveRunIdleTimeout: idle, LeaseTTL: time.Hour})
	closeBroker(t, b)
	const sid = "lease"

	for _, req := range []model.HeartbeatRequest{{}, {RunID: "run_a", LeaseTTLMs: -1}} {
		if _, err := b.Heartbeat(ctx, sid, req); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("Heartbeat(%+v): want ErrInvalidInput, got %v", req, err)
		}
	}
	if _, err := b.Heartbeat(ctx, sid, model.HeartbeatRequest{RunID: "run_a"}); !errors.Is(err, ErrNoActiveRun) {
		t.Fatalf("a heartbeat for an unknown session must find no run, got %v", err)
	}
	if _, err := b.Submit(ctx, sid, ev(model.TypeCancel, "")); !errors.Is(err, ErrNoActiveRun) {
		t.Fatalf("a command for an unknown session must find no run, got %v", err)
	}
	if _, ok, _ := b.Inspect(ctx, sid); ok {
		t.Fatalf("heartbeats and commands must not create a session")
	}
	start := ev(model.TypeRunStarted, "")
	start.RunID = "run_a"
	mustPublish(t, b, sid, start)
	if lease, err := b.Heartbeat(ctx, sid, model.HeartbeatRequest{RunID: "run_a", LeaseTTLMs: 150}); err != nil || lease.TTLMs != 150 {
		t.Fatalf("a requested TTL below the cap must be kept: %+v err=%v", lease, err)
	}
	if lease, err := b.Heartbeat(ctx, sid, model.HeartbeatRequest{RunID: "run_a"}); err != nil || lease.TTLMs != idle.Milliseconds() {
		t.Fatalf("the default TTL must be capped at the idle timeout: %+v err=%v", lease, err)
	}
}

func TestFreshBrokerSealsARunItNeverSaw(t *testing.T) {
	ctx := context.Background()
	t0 := time.Now()
	clock := newTestClock(t0)
	store := hotwindow.NewMemoryStorage(hotwindow.WithClock(clock.Now))
	first := New(store, Config{})
	mustPublish(t, first, "resumed", ev(model.TypeRunStarted, ""))
	if err := first.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	clock.Set(t0.Add(time.Hour))

	b := New(store, Config{SweepInterval: 5 * time.Millisecond})
	closeBroker(t, b)
	sub, err := subscribe(ctx, b, "resumed", model.Cursor{})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer sub.Close()

	if got := recvEvent(t, sub); got.Seq != 1 || got.Type != model.TypeRunStarted {
		t.Fatalf("want the replayed run_started, got %+v", got)
	}
	if sealed := recvEvent(t, sub); sealed.Type != model.TypeRunFailed || string(sealed.Payload) != `{"reason":"idle_timeout"}` {
		t.Fatalf("a broker must seal a run silent for an hour even if another broker started it, got %+v", sealed)
	}
}
