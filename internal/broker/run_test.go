package broker

import (
	"context"
	"testing"
	"time"

	"github.com/muyuzhong/seamline/internal/hotwindow"
	"github.com/muyuzhong/seamline/internal/model"
)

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

	sub, err := b.Subscribe(ctx, sid, model.Cursor{})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer sub.Cancel()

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
	sub, err := b.Subscribe(ctx, "resumed", model.Cursor{})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer sub.Cancel()

	if got := recvEvent(t, sub); got.Seq != 1 || got.Type != model.TypeRunStarted {
		t.Fatalf("want the replayed run_started, got %+v", got)
	}
	if sealed := recvEvent(t, sub); sealed.Type != model.TypeRunFailed || string(sealed.Payload) != `{"reason":"idle_timeout"}` {
		t.Fatalf("a run silent for an hour must be sealed on the first sweep after hydration, got %+v", sealed)
	}
}
