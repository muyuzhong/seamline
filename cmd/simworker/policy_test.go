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
	waitCtx, waitCancel := context.WithTimeout(ctx, 5*time.Second)
	defer waitCancel()
	for ev := nextOfType(t, events, model.TypeRunStarted); ev.Type != model.TypeRunFinished; ev = events.next(t, waitCtx) {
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
