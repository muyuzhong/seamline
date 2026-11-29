package main

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/muyuzhong/seamline/internal/broker"
	"github.com/muyuzhong/seamline/internal/model"
)

func streamingWorker(url, sid, runID string, policy model.RunPolicy, words int) simConfig {
	return simConfig{base: url, session: sid, runID: runID, prompt: "go", text: strings.Repeat("word ", words), delay: 5 * time.Millisecond, attempts: 1, policy: policy}
}

func TestInterruptingWorkerPreemptsTheRunningOne(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	b, url, _ := newSimEnv(t, broker.Config{})
	const sid = "interrupt"
	events := subscribeEvents(t, b, sid)

	first := startWorker(ctx, streamingWorker(url, sid, "run_a", "", 400))
	nextOfType(t, events, "assistant_delta")
	second := startWorker(ctx, streamingWorker(url, sid, "run_b", model.RunPolicyInterrupt, 5))

	ended := nextOfType(t, events, model.TypeRunInterrupted)
	if ended.RunID != "run_a" || string(ended.Payload) != `{"reason":"preempted"}` {
		t.Fatalf("the running worker's run must end preempted: %+v (%s)", ended, ended.Payload)
	}
	for ev := nextOfType(t, events, model.TypeRunStarted); ev.Type != model.TypeRunFinished; ev = recvAny(t, events) {
		if ev.RunID != "run_b" {
			t.Fatalf("nothing of the preempted worker may reach the new run: %+v", ev)
		}
	}
	if err := waitWorker(t, first); !fenced(err) {
		t.Fatalf("the preempted worker must stop as fenced, got %v", err)
	}
	if err := waitWorker(t, second); err != nil {
		t.Fatalf("interrupting worker: %v", err)
	}
}

func TestEnqueuedWorkerStartsWhenTheActiveRunEnds(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	b, url, _ := newSimEnv(t, broker.Config{})
	const sid = "enqueue"
	events := subscribeEvents(t, b, sid)

	first := startWorker(ctx, streamingWorker(url, sid, "run_a", "", 40))
	nextOfType(t, events, "assistant_delta")
	second := startWorker(ctx, streamingWorker(url, sid, "run_b", model.RunPolicyEnqueue, 5))

	finished := nextOfType(t, events, model.TypeRunFinished)
	started := recvAny(t, events)
	if finished.RunID != "run_a" || started.Type != model.TypeRunStarted || started.RunID != "run_b" || started.Seq != finished.Seq+1 {
		t.Fatalf("the queued run must start right after the active one: finished=%+v started=%+v", finished, started)
	}
	for _, done := range []<-chan error{first, second} {
		if err := waitWorker(t, done); err != nil {
			t.Fatalf("worker: %v", err)
		}
	}
	if done := nextOfType(t, events, model.TypeRunFinished); done.RunID != "run_b" {
		t.Fatalf("the queued worker must finish its run: %+v", done)
	}
}

func recvAny(t *testing.T, sub *broker.Subscription) model.Event {
	t.Helper()
	select {
	case d, ok := <-sub.Events:
		if !ok {
			t.Fatalf("event stream closed: %v", sub.Err())
		}
		return d.Event
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for an event")
		return model.Event{}
	}
}
