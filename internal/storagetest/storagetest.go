package storagetest

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/muyuzhong/seamline/internal/hotwindow"
	"github.com/muyuzhong/seamline/internal/model"
)

type Options struct {
	Retention hotwindow.Retention
	Clock     func() time.Time
	Epochs    func() string
}

type Backend func(t *testing.T, o Options) (open func() hotwindow.Storage)

func (b Backend) open(t *testing.T, o Options) hotwindow.Storage { return b(t, o)() }

func Run(t *testing.T, b Backend) {
	for _, tc := range []struct {
		name string
		test func(*testing.T, Backend)
	}{
		{"AppendContractAndRead", testAppendContractAndRead},
		{"RunStateMachine", testRunStateMachine},
		{"RunGuardAndFencing", testRunGuardAndFencing},
		{"CommandLog", testCommandLog},
		{"ApprovalGate", testApprovalGate},
		{"LeaseRenewal", testLeaseRenewal},
		{"SealExpiredRuns", testSealExpiredRuns},
		{"SubRunFencingAndBottomUpCascade", testSubRunFencingAndBottomUpCascade},
		{"SubRunsSealIndependently", testSubRunsSealIndependently},
		{"InterleavedSubRuns", testInterleavedSubRuns},
		{"SubRunCommandRoutingAndCancelCascade", testSubRunCommandRoutingAndCancelCascade},
		{"InterruptPreemptsTheActiveRunInOneCommit", testInterruptPreemptsTheActiveRunInOneCommit},
		{"ActiveRunIsNeverEvicted", testActiveRunIsNeverEvicted},
		{"LatestFinishedRunIsProtected", testLatestFinishedRunIsProtected},
		{"ActiveRunQuota", testActiveRunQuota},
		{"HistoryTTLKeepsEpochAndSeq", testHistoryTTLKeepsEpochAndSeq},
		{"MetaTTLDropsIdleStreamAndRotatesEpoch", testMetaTTLDropsIdleStreamAndRotatesEpoch},
		{"AppendCopiesPayload", testAppendCopiesPayload},
		{"ConcurrentRace", testConcurrentRace},
		{"OversizedNewestEventIsKept", testOversizedNewestEventIsKept},
		{"RingBufferWrapAround", testRingBufferWrapAround},
		{"WakeAcrossHandles", testWakeAcrossHandles},
		{"EnqueueAcrossHandles", testEnqueueAcrossHandles},
		{"SealAcrossHandles", testSealAcrossHandles},
		{"ModelInvariants", testModelInvariants},
	} {
		t.Run(tc.name, func(t *testing.T) { tc.test(t, b) })
	}
}

func recv[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatalf("%s: nothing within 5s", what)
		panic("unreachable")
	}
}

func testWakeAcrossHandles(t *testing.T, b Backend) {
	ctx := context.Background()
	open := b(t, Options{})
	reader, w := open(), newWriter(t, open(), "wake")
	w.must(model.TypeRunStarted, 2)
	_, _, events, err := reader.Read(ctx, w.id, false, 1, 10, nil)
	if err != nil || events == nil {
		t.Fatalf("Read events at the head: wait=%v err=%v", events, err)
	}
	_, _, commands, err := reader.Read(ctx, w.id, true, 0, 10, nil)
	if err != nil || commands == nil {
		t.Fatalf("Read commands at the head: wait=%v err=%v", commands, err)
	}
	if _, err := w.s.AppendCommand(ctx, w.id, model.Entry{Type: model.TypeSteer}); err != nil {
		t.Fatalf("AppendCommand: %v", err)
	}
	recv(t, commands, "command written on another handle")
	w.must("d", 2)
	recv(t, events, "event written on another handle")
	if got, _ := readLog(t, reader, w.id, false, 1); len(got) != 1 || got[0].Seq != 2 {
		t.Fatalf("reader sees %+v, want the event at seq 2", got)
	}
}

func testEnqueueAcrossHandles(t *testing.T, b Backend) {
	ctx := context.Background()
	open := b(t, Options{})
	waiter, w := open(), newWriter(t, open(), "queue")
	start := func(ctx context.Context, runID string) <-chan error {
		done := make(chan error, 1)
		go func() {
			_, err := waiter.Append(ctx, w.id, model.Entry{
				Type: model.TypeRunStarted, RunID: runID, RunPolicy: model.RunPolicyEnqueue, Payload: []byte(`"` + runID + `"`),
			})
			done <- err
		}()
		return done
	}
	queued := func(want ...string) {
		t.Helper()
		for deadline := time.Now().Add(5 * time.Second); !slices.Equal(metaOf(t, w.s, w.id).QueuedRunIDs, want); time.Sleep(5 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("queued_run_ids = %v, want %v", metaOf(t, w.s, w.id).QueuedRunIDs, want)
			}
		}
	}

	if err := recv(t, start(ctx, "run_a"), "start run_a"); err != nil {
		t.Fatalf("run_a: %v", err)
	}
	next := start(ctx, "run_b")
	queued("run_b")
	if _, err := w.s.Append(ctx, w.id, model.Entry{Type: "delta", RunID: "run_a"}); err != nil {
		t.Fatalf("write while run_b waits: %v", err)
	}
	gone, leave := context.WithCancel(ctx)
	left := start(gone, "run_c")
	queued("run_b", "run_c")
	leave()
	if err := recv(t, left, "withdrawn run_c"); !errors.Is(err, context.Canceled) {
		t.Fatalf("a caller that leaves must get context.Canceled, got %v", err)
	}
	queued("run_b")

	end, err := w.s.Append(ctx, w.id, model.Entry{Type: model.TypeRunFinished, RunID: "run_a"})
	if err != nil {
		t.Fatalf("finish run_a: %v", err)
	}
	if err := recv(t, next, "handed-off run_b"); err != nil {
		t.Fatalf("run_b: %v", err)
	}
	if m := metaOf(t, waiter, w.id); m.ActiveRunID != "run_b" || m.ActiveRunStartSeq != end.Seq+1 || len(m.QueuedRunIDs) != 0 {
		t.Fatalf("run_b must start right after run_a ends on the other handle: end=%d meta=%+v", end.Seq, m)
	}
	events, _ := readLog(t, waiter, w.id, false, end.Seq)
	if len(events) != 1 || string(events[0].Payload) != `"run_b"` {
		t.Fatalf("queued payload lost during handoff: %+v", events)
	}
}

func testSealAcrossHandles(t *testing.T, b Backend) {
	ctx := context.Background()
	clock := newTestClock(time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC))
	open := b(t, Options{Clock: clock.Now})
	sealer, w := open(), newWriter(t, open(), "seal")
	if _, err := w.s.Append(ctx, w.id, model.Entry{Type: model.TypeRunStarted, RunID: "run_a"}); err != nil {
		t.Fatalf("start: %v", err)
	}
	clock.Set(clock.Now().Add(2 * time.Minute))
	if err := sealer.SealExpiredRuns(ctx, time.Minute); err != nil {
		t.Fatalf("SealExpiredRuns: %v", err)
	}
	events, _ := readLog(t, w.s, w.id, false, 0)
	if last := lastOf(events); last.Type != model.TypeRunFailed || last.RunID != "run_a" || metaOf(t, w.s, w.id).ActiveRunStartSeq != 0 {
		t.Fatalf("a run started on one handle must be sealed by another: %+v", events)
	}
}
