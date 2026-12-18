package storagetest

import (
	"context"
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

type Backend func(Options) hotwindow.Storage

func Run(t *testing.T, b Backend) {
	for _, tc := range []struct {
		name string
		test func(*testing.T, Backend)
	}{
		{"AppendContractAndRead", testAppendContractAndRead},
		{"RunStateMachine", testRunStateMachine},
		{"RunGuardAndFencing", testRunGuardAndFencing},
		{"CommandLog", testCommandLog},
		{"IdempotencyWindow", testIdempotencyWindow},
		{"LeaseRenewal", testLeaseRenewal},
		{"SealExpiredRuns", testSealExpiredRuns},
		{"InterruptPreemptsTheActiveRunInOneCommit", testInterruptPreemptsTheActiveRunInOneCommit},
		{"ActiveRunIsNeverEvicted", testActiveRunIsNeverEvicted},
		{"LatestFinishedRunIsProtected", testLatestFinishedRunIsProtected},
		{"ActiveRunQuota", testActiveRunQuota},
		{"HistoryTTLKeepsEpochAndSeq", testHistoryTTLKeepsEpochAndSeq},
		{"MetaTTLStartsAfterRun", testMetaTTLStartsAfterRun},
		{"MetaTTLDropsIdleStreamAndRotatesEpoch", testMetaTTLDropsIdleStreamAndRotatesEpoch},
		{"AppendCopiesPayload", testAppendCopiesPayload},
		{"ConcurrentRace", testConcurrentRace},
		{"OversizedNewestEventIsKept", testOversizedNewestEventIsKept},
		{"RingBufferWrapAround", testRingBufferWrapAround},
		{"WakeReaders", testWakeReaders},
		{"SealIdleRun", testSealIdleRun},
		{"ModelInvariants", testModelInvariants},
	} {
		t.Run(tc.name, func(t *testing.T) { tc.test(t, b) })
	}
}

func recv(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatalf("%s: nothing within 5s", what)
	}
}

func testWakeReaders(t *testing.T, b Backend) {
	ctx := context.Background()
	reader := b(Options{})
	w := newWriter(t, reader, "wake")
	w.must(model.TypeRunStarted, 2)
	_, _, events, err := reader.Read(ctx, w.id, false, 1, 10, nil)
	if err != nil || events == nil {
		t.Fatalf("Read events at the head: wait=%v err=%v", events, err)
	}
	_, _, commands, err := reader.Read(ctx, w.id, true, 0, 10, nil)
	if err != nil || commands == nil {
		t.Fatalf("Read commands at the head: wait=%v err=%v", commands, err)
	}
	if _, err := w.s.AppendCommand(ctx, w.id, model.PublishRequest{Type: model.TypeSteer}); err != nil {
		t.Fatalf("AppendCommand: %v", err)
	}
	recv(t, commands, "command written")
	w.must("d", 2)
	recv(t, events, "event written")
	if got, _ := readLog(t, reader, w.id, false, 1); len(got) != 1 || got[0].Seq != 2 {
		t.Fatalf("reader sees %+v, want the event at seq 2", got)
	}
}

func testSealIdleRun(t *testing.T, b Backend) {
	ctx := context.Background()
	clock := newTestClock(time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC))
	w := newWriter(t, b(Options{Clock: clock.Now}), "seal")
	if _, err := w.s.Append(ctx, w.id, model.PublishRequest{Type: model.TypeRunStarted, RunID: "run_a"}); err != nil {
		t.Fatalf("start: %v", err)
	}
	clock.Set(clock.Now().Add(2 * time.Minute))
	if err := w.s.SealExpiredRuns(ctx, time.Minute); err != nil {
		t.Fatalf("SealExpiredRuns: %v", err)
	}
	events, _ := readLog(t, w.s, w.id, false, 0)
	if last := lastOf(events); last.Type != model.TypeRunFailed || last.RunID != "run_a" || metaOf(t, w.s, w.id).ActiveRunStartSeq != 0 {
		t.Fatalf("idle run must be sealed: %+v", events)
	}
}
