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

func TestLeaseReplacesIdleTimeout(t *testing.T) {
	ctx := context.Background()
	idle := 200 * time.Millisecond
	b := New(hotwindow.NewMemoryStorage(), Config{ActiveRunIdleTimeout: idle, LeaseTTL: time.Hour, SweepInterval: 5 * time.Millisecond})
	closeBroker(t, b)
	const sid = "lease"

	sub, err := subscribe(ctx, b, sid, model.Cursor{})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer sub.Close()
	for _, req := range []model.HeartbeatRequest{{}, {RunID: "run_a", LeaseTTLMs: -1}} {
		if _, err := b.Heartbeat(ctx, sid, req); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("Heartbeat(%+v): want ErrInvalidInput, got %v", req, err)
		}
	}
	start := ev(model.TypeRunStarted, "")
	start.RunID = "run_a"
	mustPublish(t, b, sid, start)
	if lease, err := b.Heartbeat(ctx, sid, model.HeartbeatRequest{RunID: "run_a", LeaseTTLMs: 150}); err != nil || lease.TTLMs != 150 {
		t.Fatalf("a requested TTL below the cap must be kept: %+v err=%v", lease, err)
	}

	for until := time.Now().Add(3 * idle); time.Now().Before(until); time.Sleep(20 * time.Millisecond) {
		lease, err := b.Heartbeat(ctx, sid, model.HeartbeatRequest{RunID: "run_a"})
		if err != nil || lease.TTLMs != idle.Milliseconds() {
			t.Fatalf("a heartbeating run must outlive the idle timeout with its TTL capped at it: %+v err=%v", lease, err)
		}
	}
	if got := recvEvent(t, sub); got.Type != model.TypeRunStarted {
		t.Fatalf("want run_started, got %+v", got)
	}
	if sealed := recvEvent(t, sub); sealed.Type != model.TypeRunFailed || sealed.RunID != "run_a" || string(sealed.Payload) != `{"reason":"worker_lost"}` {
		t.Fatalf("a run whose heartbeats stop must be sealed with worker_lost, got %+v (%s)", sealed, sealed.Payload)
	}
	if meta := mustInspect(t, b, sid); meta.State != model.StateFailed || meta.Lease != nil {
		t.Fatalf("the sealed run must be failed without a lease: %+v", meta)
	}
	if _, err := b.Heartbeat(ctx, sid, model.HeartbeatRequest{RunID: "run_a"}); !errors.Is(err, ErrNoActiveRun) {
		t.Fatalf("the lost worker must be fenced, got %v", err)
	}
}

func TestActorWithActiveRunIsNotEvicted(t *testing.T) {
	b := New(hotwindow.NewMemoryStorage(), Config{IdleSessionTTL: 20 * time.Millisecond, SweepInterval: 5 * time.Millisecond})
	closeBroker(t, b)

	mustPublish(t, b, "running", ev(model.TypeRunStarted, ""))
	mustPublish(t, b, "idle", ev("msg", ""))
	waitFor(t, "idle actor eviction", func() bool { return b.activeActorCount() == 1 })
	time.Sleep(50 * time.Millisecond)
	if b.activeActorCount() != 1 {
		t.Fatalf("the actor of an active run owns its idle timer and must stay")
	}
	mustPublish(t, b, "running", ev(model.TypeRunFinished, ""))
	waitFor(t, "eviction after the run ended", func() bool { return b.activeActorCount() == 0 })
}

func TestIdleRunIsSealedWithRunFailed(t *testing.T) {
	ctx := context.Background()
	b := New(hotwindow.NewMemoryStorage(), Config{ActiveRunIdleTimeout: 80 * time.Millisecond, SweepInterval: 5 * time.Millisecond})
	closeBroker(t, b)
	const sid = "seal"

	sub, err := subscribe(ctx, b, sid, model.Cursor{})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer sub.Close()

	mustPublish(t, b, sid, ev(model.TypeRunStarted, ""))
	for i := 0; i < 20; i++ {
		mustPublish(t, b, sid, ev("assistant_delta", textPayload(".")))
		time.Sleep(10 * time.Millisecond)
	}
	if meta := mustInspect(t, b, sid); meta.State != model.StateRunning || meta.LatestSeq != 21 {
		t.Fatalf("an active producer must not be sealed: %+v", meta)
	}

	var sealed model.Event
	for sealed.Type != model.TypeRunFailed {
		sealed = recvEvent(t, sub)
	}
	if sealed.Seq != 22 || string(sealed.Payload) != `{"reason":"idle_timeout"}` {
		t.Fatalf("unexpected sealing event: %+v (%s)", sealed, sealed.Payload)
	}
	if meta := mustInspect(t, b, sid); meta.State != model.StateFailed || meta.ActiveRunStartSeq != 0 {
		t.Fatalf("sealed run must be failed: %+v", meta)
	}

	mustPublish(t, b, sid, ev("note", ""))
	time.Sleep(200 * time.Millisecond)
	if meta := mustInspect(t, b, sid); meta.LatestSeq != 23 || meta.State != model.StateFailed {
		t.Fatalf("an event outside a run must not be sealed: %+v", meta)
	}
}

func TestHydratedActiveRunKeepsItsIdleDeadline(t *testing.T) {
	ctx := context.Background()
	store := hotwindow.NewMemoryStorage(hotwindow.WithClock(func() time.Time { return time.Now().Add(-time.Hour) }))
	first := New(store, Config{})
	mustPublish(t, first, "resumed", ev(model.TypeRunStarted, ""))
	if err := first.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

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
		t.Fatalf("a run silent for an hour must be sealed on the first sweep after hydration, got %+v", sealed)
	}
}
