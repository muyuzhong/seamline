package broker

import (
	"context"
	"testing"
	"time"

	"github.com/muyuzhong/seamline/internal/hotwindow"
	"github.com/muyuzhong/seamline/internal/model"
)

func TestSessionEpochSurvivesHistoryTTLButRotatesAfterMetaTTL(t *testing.T) {
	ctx := context.Background()
	t0 := time.Now()
	clock := newTestClock(t0)
	store := hotwindow.NewMemoryStorage(
		hotwindow.WithEpochSource(fixedEpochs("ep-1", "ep-2")),
		hotwindow.WithClock(clock.Now),
		hotwindow.WithRetention(hotwindow.Retention{HistoryTTL: time.Minute, MetaTTL: time.Hour}),
	)
	b := New(store, Config{SweepInterval: time.Hour})
	closeBroker(t, b)
	const sid = "epochs"

	mustPublish(t, b, sid, ev("msg", textPayload("one")))
	if res := mustPublish(t, b, sid, ev("msg", textPayload("two"))); res.Epoch != "ep-1" || res.Seq != 2 {
		t.Fatalf("unexpected publish result: %+v", res)
	}

	clock.Set(t0.Add(2 * time.Minute))
	if err := store.Sweep(ctx); err != nil {
		t.Fatalf("Sweep: %v", err)
	}
	sub, err := subscribe(ctx, b, sid, model.Cursor{Epoch: "ep-1", Seq: 1})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	want := model.CursorReset{Reason: model.ResetCursorExpired, RequestedEpoch: "ep-1", RequestedSeq: 1, CurrentEpoch: "ep-1", EarliestSeq: 3, LatestSeq: 2}
	if d := recv(t, sub, 2*time.Second); d.reset == nil || *d.reset != want {
		t.Fatalf("after HistoryTTL want reset %+v, got %+v (%+v)", want, d, d.reset)
	}
	if res := mustPublish(t, b, sid, ev("msg", textPayload("three"))); res.Seq != 3 || res.Epoch != "ep-1" {
		t.Fatalf("seq must continue after history eviction: %+v", res)
	}
	if got := recvEvent(t, sub); got.Seq != 3 {
		t.Fatalf("want live event 3, got %+v", got)
	}
	sub.Close()

	clock.Set(t0.Add(2 * time.Hour))
	if err := store.Sweep(ctx); err != nil {
		t.Fatalf("Sweep: %v", err)
	}
	if res := mustPublish(t, b, sid, ev("msg", textPayload("new life"))); res.Epoch != "ep-2" || res.Seq != 1 {
		t.Fatalf("recreated session must start a new epoch at seq 1: %+v", res)
	}
	sub2, err := subscribe(ctx, b, sid, model.Cursor{Epoch: "ep-1", Seq: 3})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer sub2.Close()
	want = model.CursorReset{Reason: model.ResetEpochMismatch, RequestedEpoch: "ep-1", RequestedSeq: 3, CurrentEpoch: "ep-2", EarliestSeq: 1, LatestSeq: 1}
	if d := recv(t, sub2, 2*time.Second); d.reset == nil || *d.reset != want {
		t.Fatalf("after MetaTTL want reset %+v, got %+v (%+v)", want, d, d.reset)
	}
	if got := recvEvent(t, sub2); got.Seq != 1 || got.Epoch != "ep-2" {
		t.Fatalf("want event ep-2:1 after the reset, got %+v", got)
	}
}

func TestSubscribedSessionStreamDoesNotExpire(t *testing.T) {
	ctx := context.Background()
	t0 := time.Now()
	clock := newTestClock(t0)
	store := hotwindow.NewMemoryStorage(
		hotwindow.WithEpochSource(fixedEpochs("ep-live", "ep-new")),
		hotwindow.WithClock(clock.Now),
		hotwindow.WithRetention(hotwindow.Retention{MetaTTL: time.Hour}),
	)
	b := New(store, Config{SweepInterval: 5 * time.Millisecond})
	closeBroker(t, b)

	sub, err := subscribe(ctx, b, "listening", model.Cursor{})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer sub.Close()
	cmds, err := subscribeCommands(ctx, b, "commanding", model.Cursor{})
	if err != nil {
		t.Fatalf("SubscribeCommands: %v", err)
	}
	defer cmds.Close()

	clock.Set(t0.Add(2 * time.Hour))
	time.Sleep(50 * time.Millisecond)
	if err := store.Sweep(ctx); err != nil {
		t.Fatalf("Sweep: %v", err)
	}
	info, ok, err := store.Stream(ctx, "listening")
	if err != nil || !ok || info.Epoch != "ep-live" {
		t.Fatalf("stream of a live subscription must not expire: ok=%v info=%+v err=%v", ok, info, err)
	}
	if _, ok, _ := store.Stream(ctx, "commanding"); !ok {
		t.Fatalf("an open command stream must keep its session too")
	}
	if res := mustPublish(t, b, "listening", ev("msg", "")); res.Epoch != "ep-live" {
		t.Fatalf("publish must reuse the live epoch, got %+v", res)
	}
	if got := recvEvent(t, sub); got.Seq != 1 || got.Epoch != "ep-live" {
		t.Fatalf("subscriber must receive the event in its epoch, got %+v", got)
	}
}
