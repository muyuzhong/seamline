package main

import (
	"context"
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/muyuzhong/seamline/internal/broker"
	"github.com/muyuzhong/seamline/internal/model"
)

const testIdleTimeout = 200 * time.Millisecond

func approvalWorker(url, sid string, tools int) simConfig {
	return simConfig{base: url, session: sid, runID: "run_t", prompt: "go", text: "short answer", tools: tools, approval: true, attempts: 1}
}

func TestWorkerWaitsForParallelApprovals(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	b, url, _ := newSimEnv(t, broker.Config{ActiveRunIdleTimeout: testIdleTimeout, SweepInterval: 5 * time.Millisecond})
	const sid = "approve"
	events := subscribeEvents(t, b, sid)

	done := startWorker(ctx, approvalWorker(url, sid, 2))
	for _, id := range []string{"call_1", "call_2"} {
		if got := nextOfType(t, events, model.TypeApprovalRequested); got.InterruptID != id || got.RunID != "run_t" {
			t.Fatalf("want a gate per tool call, got %+v", got)
		}
	}
	time.Sleep(3 * testIdleTimeout)
	snap, _, _ := b.Inspect(ctx, sid)
	if m := snap.Meta; m.State != model.StateWaitingApproval || !slices.Equal(m.PendingInterruptIDs, []string{"call_1", "call_2"}) || m.Lease == nil || m.Lease.TTLMs != testIdleTimeout.Milliseconds() {
		t.Fatalf("a heartbeating worker must outlive the idle timeout while it waits: %+v", m)
	}

	for _, r := range []struct{ id, decision string }{{"call_2", "deny"}, {"call_1", "approve"}} {
		submit(t, b, sid, model.PublishRequest{Type: model.TypeApprovalResolved, RunID: "run_t", InterruptID: r.id, Payload: json.RawMessage(`{"decision":"` + r.decision + `"}`)})
	}
	for _, want := range []string{`{"call_id":"call_2","decision":"deny"}`, `{"call_id":"call_1","decision":"approve"}`} {
		if got := nextOfType(t, events, "tool_result"); string(got.Payload) != want {
			t.Fatalf("tool_result = %s, want %s", got.Payload, want)
		}
	}
	nextOfType(t, events, model.TypeRunFinished)
	if err := waitWorker(t, done); err != nil {
		t.Fatalf("runSimulation: %v", err)
	}
}

func TestPartitionedWorkerIsSealedAndFenced(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	b, url, partitioned := newSimEnv(t, broker.Config{ActiveRunIdleTimeout: testIdleTimeout, SweepInterval: 5 * time.Millisecond})
	const sid = "partition"
	events := subscribeEvents(t, b, sid)

	done := startWorker(ctx, approvalWorker(url, sid, 1))
	nextOfType(t, events, model.TypeApprovalRequested)
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		if snap, _, _ := b.Inspect(ctx, sid); snap.Meta.Lease != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the worker never leased its run")
		}
	}
	partitioned.Store(true)
	sealed := nextOfType(t, events, model.TypeRunFailed)
	if sealed.RunID != "run_t" || string(sealed.Payload) != `{"reason":"worker_lost"}` {
		t.Fatalf("a worker cut off from its heartbeats must be sealed with worker_lost: %+v (%s)", sealed, sealed.Payload)
	}
	partitioned.Store(false)
	if err := waitWorker(t, done); !fenced(err) {
		t.Fatalf("a worker that lost its lease must stop as fenced, got %v", err)
	}
	if snap, _, _ := b.Inspect(ctx, sid); snap.Meta.LatestSeq != sealed.Seq || snap.Meta.State != model.StateFailed {
		t.Fatalf("a fenced worker must publish nothing after the seal: %+v", snap.Meta)
	}
}
