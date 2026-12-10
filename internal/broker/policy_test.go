package broker

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/muyuzhong/seamline/internal/hotwindow"
	"github.com/muyuzhong/seamline/internal/model"
)

type outcome struct {
	res model.PublishResult
	err error
}

func startReq(runID string, policy model.RunPolicy) model.PublishRequest {
	return model.PublishRequest{Type: model.TypeRunStarted, RunID: runID, RunPolicy: policy}
}

func finishReq(runID string) model.PublishRequest {
	return model.PublishRequest{Type: model.TypeRunFinished, RunID: runID}
}

func queueLen(b *Broker, sid string) int {
	b.mu.RLock()
	a := b.actors[sid]
	b.mu.RUnlock()
	if a == nil {
		return 0
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.queue)
}

func publishAsync(ctx context.Context, b *Broker, sid string, req model.PublishRequest) <-chan outcome {
	ch := make(chan outcome, 1)
	go func() {
		res, err := b.Publish(ctx, sid, req)
		ch <- outcome{res: res, err: err}
	}()
	return ch
}

func enqueue(t *testing.T, ctx context.Context, b *Broker, sid string, req model.PublishRequest) <-chan outcome {
	t.Helper()
	n := queueLen(b, sid)
	ch := publishAsync(ctx, b, sid, req)
	waitFor(t, req.RunID+" queued", func() bool { return queueLen(b, sid) == n+1 })
	return ch
}

func awaitOutcome(t *testing.T, ch <-chan outcome) outcome {
	t.Helper()
	select {
	case o := <-ch:
		return o
	case <-time.After(2 * time.Second):
		t.Fatalf("an enqueued publish did not return")
		return outcome{}
	}
}

func stillWaiting(t *testing.T, ch <-chan outcome) {
	t.Helper()
	select {
	case o := <-ch:
		t.Fatalf("an enqueued run must wait for its turn, got %+v", o)
	default:
	}
}

func expectEvents(t *testing.T, sub *testSub, want ...string) {
	t.Helper()
	for i := 0; i < len(want); i += 2 {
		if got := recvEvent(t, sub); got.Type != want[i] || got.RunID != want[i+1] {
			t.Fatalf("event %d: got %s %q, want %s %q", got.Seq, got.Type, got.RunID, want[i], want[i+1])
		}
	}
}

func mustSubscribe(t *testing.T, b *Broker, sid string) *testSub {
	t.Helper()
	sub, err := subscribe(context.Background(), b, sid, model.Cursor{})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	t.Cleanup(sub.Close)
	return sub
}

func TestRunPolicyRefusals(t *testing.T) {
	ctx := context.Background()
	b := New(hotwindow.NewMemoryStorage(), Config{})
	closeBroker(t, b)
	const sid = "legacy"
	mustPublish(t, b, sid, ev(model.TypeRunStarted, ""))

	cases := []struct {
		name string
		req  model.PublishRequest
		err  error
	}{
		{"unknown policy", startReq("run_x", "preempt"), ErrInvalidInput},
		{"policy on another type", model.PublishRequest{Type: "msg", RunPolicy: model.RunPolicyReject}, ErrInvalidInput},
		{"interrupt without run_id", startReq("", model.RunPolicyInterrupt), ErrInvalidInput},
		{"enqueue without run_id", startReq("", model.RunPolicyEnqueue), ErrInvalidInput},
		{"explicit reject", startReq("run_x", model.RunPolicyReject), ErrActiveRunExists},
		{"interrupt of an unfenced run", startReq("run_x", model.RunPolicyInterrupt), ErrRunNotInterruptible},
	}
	for _, tc := range cases {
		if _, err := b.Publish(ctx, sid, tc.req); !errors.Is(err, tc.err) {
			t.Fatalf("%s: want %v, got %v", tc.name, tc.err, err)
		}
	}
	if _, err := b.Submit(ctx, sid, model.PublishRequest{Type: model.TypeCancel, RunPolicy: model.RunPolicyReject}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("a command must not carry a run_policy, got %v", err)
	}
	if meta := mustInspect(t, b, sid); meta.LatestSeq != 1 || meta.ActiveRunStartSeq != 1 || queueLen(b, sid) != 0 {
		t.Fatalf("refusals must change nothing: %+v", meta)
	}
}

func TestInterruptPreemptsTheActiveRun(t *testing.T) {
	ctx := context.Background()
	b := New(hotwindow.NewMemoryStorage(), Config{})
	closeBroker(t, b)
	const sid = "preempt"
	sub := mustSubscribe(t, b, sid)

	mustPublish(t, b, sid, startReq("run_a", ""))
	delta := ev("assistant_delta", textPayload("a"))
	delta.RunID = "run_a"
	mustPublish(t, b, sid, delta)
	if _, err := b.Heartbeat(ctx, sid, model.HeartbeatRequest{RunID: "run_a"}); err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}

	interrupt := startReq("run_b", model.RunPolicyInterrupt)
	interrupt.IdempotencyKey = "run_b:1"
	if res := mustPublish(t, b, sid, interrupt); res.Seq != 4 {
		t.Fatalf("the interrupting run_started must follow the run end: %+v", res)
	}
	expectEvents(t, sub, model.TypeRunStarted, "run_a", "assistant_delta", "run_a")
	if ended := recvEvent(t, sub); ended.Seq != 3 || ended.Type != model.TypeRunInterrupted || ended.RunID != "run_a" || string(ended.Payload) != `{"reason":"preempted"}` {
		t.Fatalf("subscribers must see the preempted run end: %+v (%s)", ended, ended.Payload)
	}
	expectEvents(t, sub, model.TypeRunStarted, "run_b")

	if retry := mustPublish(t, b, sid, interrupt); !retry.Deduplicated || retry.Seq != 4 {
		t.Fatalf("a retried interrupt must be deduplicated: %+v", retry)
	}
	interrupt.IdempotencyKey = ""
	if _, err := b.Publish(ctx, sid, interrupt); !errors.Is(err, ErrActiveRunExists) {
		t.Fatalf("a run must never preempt itself, got %v", err)
	}
	if _, err := b.Publish(ctx, sid, delta); !errors.Is(err, ErrRunMismatch) {
		t.Fatalf("the preempted worker's publish must be fenced, got %v", err)
	}
	if _, err := b.Heartbeat(ctx, sid, model.HeartbeatRequest{RunID: "run_a"}); !errors.Is(err, ErrRunMismatch) {
		t.Fatalf("the preempted worker's heartbeat must be fenced, got %v", err)
	}
	if meta := mustInspect(t, b, sid); meta.ActiveRunID != "run_b" || meta.ActiveRunStartSeq != 4 || meta.LatestSeq != 4 || meta.Lease != nil {
		t.Fatalf("the new run must own the session without the old lease: %+v", meta)
	}
}

func TestEnqueuedRunsStartInOrderRightAfterTheRunEnds(t *testing.T) {
	ctx := context.Background()
	b := New(hotwindow.NewMemoryStorage(), Config{})
	closeBroker(t, b)
	const sid = "fifo"
	sub := mustSubscribe(t, b, sid)

	if res := mustPublish(t, b, sid, startReq("run_a", model.RunPolicyEnqueue)); res.Seq != 1 || queueLen(b, sid) != 0 {
		t.Fatalf("enqueue without an active run must start at once: %+v queued=%d", res, queueLen(b, sid))
	}
	second := enqueue(t, ctx, b, sid, startReq("run_b", model.RunPolicyEnqueue))
	third := enqueue(t, ctx, b, sid, startReq("run_c", model.RunPolicyEnqueue))
	stillWaiting(t, second)

	mustPublish(t, b, sid, finishReq("run_a"))
	if o := awaitOutcome(t, second); o.err != nil || o.res.Seq != 3 {
		t.Fatalf("the first queued run must start right after the run end: %+v", o)
	}
	stillWaiting(t, third)

	if res := mustPublish(t, b, sid, startReq("run_d", model.RunPolicyInterrupt)); res.Seq != 5 || queueLen(b, sid) != 1 {
		t.Fatalf("an interrupt preempts only the active run and keeps the queue: %+v queued=%d", res, queueLen(b, sid))
	}
	stillWaiting(t, third)
	mustPublish(t, b, sid, finishReq("run_d"))
	if o := awaitOutcome(t, third); o.err != nil || o.res.Seq != 7 {
		t.Fatalf("the queued run must start after the interrupting run: %+v", o)
	}
	expectEvents(t, sub,
		model.TypeRunStarted, "run_a", model.TypeRunFinished, "run_a", model.TypeRunStarted, "run_b",
		model.TypeRunInterrupted, "run_b", model.TypeRunStarted, "run_d", model.TypeRunFinished, "run_d",
		model.TypeRunStarted, "run_c")
}

func TestFailedHandOffMovesToTheNextWaiter(t *testing.T) {
	ctx := context.Background()
	b := New(hotwindow.NewMemoryStorage(hotwindow.WithRetention(hotwindow.Retention{MaxActiveRunBytes: 1000})), Config{})
	closeBroker(t, b)
	const sid = "handoff"

	mustPublish(t, b, sid, startReq("run_a", ""))
	oversized := startReq("run_b", model.RunPolicyEnqueue)
	oversized.Payload = json.RawMessage(textPayload(strings.Repeat("x", 2000)))
	first := enqueue(t, ctx, b, sid, oversized)
	second := enqueue(t, ctx, b, sid, startReq("run_c", model.RunPolicyEnqueue))

	mustPublish(t, b, sid, finishReq("run_a"))
	if o := awaitOutcome(t, first); !errors.Is(o.err, ErrActiveRunQuotaExceeded) {
		t.Fatalf("a waiter whose start fails must get that error: %+v", o)
	}
	if o := awaitOutcome(t, second); o.err != nil || o.res.Seq != 3 {
		t.Fatalf("a failed start must hand off to the next waiter at once: %+v", o)
	}
	if meta := mustInspect(t, b, sid); meta.ActiveRunID != "run_c" || queueLen(b, sid) != 0 {
		t.Fatalf("run_c must own the session: %+v", meta)
	}
}

func TestSealedRunHandsOffToTheQueue(t *testing.T) {
	ctx := context.Background()
	b := New(hotwindow.NewMemoryStorage(), Config{ActiveRunIdleTimeout: 100 * time.Millisecond, SweepInterval: 5 * time.Millisecond})
	closeBroker(t, b)
	const sid = "sealed"
	sub := mustSubscribe(t, b, sid)

	mustPublish(t, b, sid, startReq("run_a", ""))
	next := enqueue(t, ctx, b, sid, startReq("run_b", model.RunPolicyEnqueue))
	if o := awaitOutcome(t, next); o.err != nil || o.res.Seq != 3 {
		t.Fatalf("a sealed run must hand the session to the queue: %+v", o)
	}
	expectEvents(t, sub, model.TypeRunStarted, "run_a", model.TypeRunFailed, "run_a", model.TypeRunStarted, "run_b")
}

func TestEnqueuedCallerThatLeavesFreesItsSlot(t *testing.T) {
	ctx := context.Background()
	b := New(hotwindow.NewMemoryStorage(), Config{})
	closeBroker(t, b)
	const sid = "leave"

	mustPublish(t, b, sid, startReq("run_a", ""))
	callerCtx, cancel := context.WithCancel(ctx)
	gone := enqueue(t, callerCtx, b, sid, startReq("run_b", model.RunPolicyEnqueue))
	cancel()
	if o := awaitOutcome(t, gone); !errors.Is(o.err, context.Canceled) || queueLen(b, sid) != 0 {
		t.Fatalf("a caller that left must leave the queue: %+v queued=%d", o, queueLen(b, sid))
	}
	mustPublish(t, b, sid, finishReq("run_a"))
	if meta := mustInspect(t, b, sid); meta.ActiveRunStartSeq != 0 || meta.State != model.StateCompleted || meta.LatestSeq != 2 {
		t.Fatalf("no run may start for a caller that left: %+v", meta)
	}

	closing := New(hotwindow.NewMemoryStorage(), Config{})
	mustPublish(t, closing, sid, startReq("run_a", ""))
	pending := enqueue(t, ctx, closing, sid, startReq("run_b", model.RunPolicyEnqueue))
	closing.mu.RLock()
	a := closing.actors[sid]
	closing.mu.RUnlock()
	a.mu.Lock()
	closed := make(chan error, 1)
	go func() { closed <- closing.Close() }()
	<-closing.doneCh
	if _, err := a.commitLocked(ctx, false, model.Entry{Type: model.TypeRunFinished, RunID: "run_a"}); err != nil {
		t.Fatalf("run end during shutdown: %v", err)
	}
	a.mu.Unlock()
	if o := awaitOutcome(t, pending); !errors.Is(o.err, ErrBrokerClosed) {
		t.Fatalf("shutdown must release queued callers with ErrBrokerClosed: %+v", o)
	}
	if err := <-closed; err != nil {
		t.Fatalf("Close: %v", err)
	}
	if meta, _, _ := closing.store.Stream(ctx, sid); meta.LatestSeq != 2 || meta.ActiveRunStartSeq != 0 {
		t.Fatalf("no queued run may start once the broker is closing: %+v", meta)
	}
}

func TestEnqueueGuardsQueuedRunIDs(t *testing.T) {
	ctx := context.Background()
	b := New(hotwindow.NewMemoryStorage(), Config{})
	closeBroker(t, b)
	const sid = "dup"

	mustPublish(t, b, sid, startReq("run_a", ""))
	if _, err := b.Publish(ctx, sid, startReq("run_a", model.RunPolicyEnqueue)); !errors.Is(err, ErrActiveRunExists) {
		t.Fatalf("a run must never queue behind itself, got %v", err)
	}
	first := startReq("run_b", model.RunPolicyEnqueue)
	first.IdempotencyKey = "run_b:1"
	stale := enqueue(t, ctx, b, sid, first)
	later := enqueue(t, ctx, b, sid, startReq("run_c", model.RunPolicyEnqueue))
	for _, key := range []string{"", "run_b:2"} {
		dup := startReq("run_b", model.RunPolicyEnqueue)
		dup.IdempotencyKey = key
		if _, err := b.Publish(ctx, sid, dup); !errors.Is(err, ErrActiveRunExists) {
			t.Fatalf("a queued run_id with key %q must be refused, got %v", key, err)
		}
	}

	retry := publishAsync(ctx, b, sid, first)
	if o := awaitOutcome(t, stale); !errors.Is(o.err, ErrActiveRunExists) {
		t.Fatalf("a retry with the same key must supersede the stale attempt with ErrActiveRunExists: %+v", o)
	}
	if n := queueLen(b, sid); n != 2 {
		t.Fatalf("the retry must take over the slot, queue length %d", n)
	}
	mustPublish(t, b, sid, finishReq("run_a"))
	if o := awaitOutcome(t, retry); o.err != nil || o.res.Seq != 3 {
		t.Fatalf("the retry must start in its original FIFO slot: %+v", o)
	}
	if meta := mustInspect(t, b, sid); meta.ActiveRunID != "run_b" {
		t.Fatalf("run_b must start before run_c: %+v", meta)
	}
	stillWaiting(t, later)
}
