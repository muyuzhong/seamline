package broker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/muyuzhong/seamline/internal/hotwindow"
	"github.com/muyuzhong/seamline/internal/model"
)

func TestDomainModelInvariantsRandomizedConcurrent(t *testing.T) {
	for _, seed := range []uint64{1, 7, 42, 20261209} {
		t.Run(fmt.Sprintf("seed_%d", seed), func(t *testing.T) {
			runDomainModelPropertyTrial(t, seed)
		})
	}
}

func runDomainModelPropertyTrial(t *testing.T, seed uint64) {
	ctx := context.Background()
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	clock := newTestClock(now)
	store := hotwindow.NewMemoryStorage(
		hotwindow.WithClock(clock.Now),
		hotwindow.WithRetention(hotwindow.Retention{
			HistoryTTL:        50 * time.Millisecond,
			MaxHistoryBytes:   512,
			MaxActiveRunBytes: 64 << 10,
			MetaTTL:           time.Hour,
			IdempotencyWindow: time.Minute,
		}),
	)
	b := New(store, Config{SweepInterval: time.Hour})
	closeBroker(t, b)
	const sid = "model-prop"

	liveSub, err := subscribe(ctx, b, sid, model.Cursor{})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer liveSub.Close()

	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	var runSeq int
	var prevCmdTop uint64
	var deadRuns, prevActive []string
	var log []model.Event

	nextRunID := func() string {
		runSeq++
		return fmt.Sprintf("run_%d", runSeq)
	}

	for step := 0; step < 240; step++ {
		clock.Set(clock.Now().Add(10 * time.Millisecond))
		meta, ok, err := store.Stream(ctx, sid)
		if err != nil {
			t.Fatalf("Stream: %v", err)
		}
		if ok {
			assertMetaInvariants(t, ctx, store, sid, meta, &prevCmdTop)
		}
		active := runTargets(meta)
		for _, id := range prevActive {
			if id != "" && !slices.Contains(active, id) {
				deadRuns = append(deadRuns, id)
			}
		}
		prevActive = active

		switch rng.IntN(13) {
		case 0:
			runModelStartOrPreempt(t, ctx, b, sid, rng, meta, nextRunID)
		case 1, 2:
			runModelPublishDelta(t, ctx, b, sid, rng, meta, step)
		case 3:
			runModelApprovalCycle(t, ctx, b, sid, rng, meta, step)
		case 4:
			runModelEndRun(t, ctx, b, sid, rng, meta)
		case 5:
			runModelZombieAndUnfencedProbes(t, ctx, b, sid, meta, deadRuns)
		case 6:
			runModelCommandAndHeartbeat(t, ctx, b, sid, rng, meta, step)
		case 7:
			if err := store.Sweep(ctx); err != nil {
				t.Fatalf("Sweep: %v", err)
			}
		case 8, 9:
			if ok {
				verifyReconnectCursorInvariant(t, ctx, b, sid, rng, meta)
			}
		case 10, 11:
			runModelSpawnSubRun(t, ctx, b, sid, rng, meta, nextRunID)
		case 12:
			if err := store.SealExpiredRuns(ctx, 300*time.Millisecond); err != nil {
				t.Fatalf("SealExpiredRuns: %v", err)
			}
		}
		log = append(log, drainLiveEvents(t, ctx, liveSub)...)
	}

	finalMeta, ok, err := store.Stream(ctx, sid)
	if err != nil || !ok {
		t.Fatalf("final Stream: ok=%v err=%v", ok, err)
	}
	assertMetaInvariants(t, ctx, store, sid, finalMeta, &prevCmdTop)
	if uint64(len(log)) != finalMeta.LatestSeq {
		t.Fatalf("I1 violated: live feed delivered %d events, want %d", len(log), finalMeta.LatestSeq)
	}
	assertEventLogInvariants(t, log)
}

func runTargets(meta model.SessionMeta) []string {
	if meta.ActiveRunStartSeq == 0 {
		return nil
	}
	ids := []string{meta.ActiveRunID}
	for _, sr := range meta.SubRuns {
		ids = append(ids, sr.RunID)
	}
	return ids
}

func pickRun(rng *rand.Rand, meta model.SessionMeta) string {
	ids := runTargets(meta)
	return ids[rng.IntN(len(ids))]
}

func descendantsOf(meta model.SessionMeta, id string) []string {
	tree := []string{id}
	for _, sr := range meta.SubRuns {
		if slices.Contains(tree, sr.ParentRunID) {
			tree = append(tree, sr.RunID)
		}
	}
	return tree[1:]
}

func runModelStartOrPreempt(t *testing.T, ctx context.Context, b *Broker, sid string, rng *rand.Rand, meta model.SessionMeta, nextRunID func() string) {
	t.Helper()
	req := ev(model.TypeRunStarted, textPayload("start"))
	if rng.IntN(4) != 0 {
		req.RunID = nextRunID()
	}
	if meta.ActiveRunStartSeq != 0 && req.RunID != "" && rng.IntN(2) == 0 {
		req.RunPolicy = model.RunPolicyInterrupt
	}
	req.IdempotencyKey = fmt.Sprintf("start:%s:%d", req.RunID, rng.IntN(1000))
	res, err := b.Publish(ctx, sid, req)
	if err != nil {
		if !errors.Is(err, ErrActiveRunExists) && !errors.Is(err, ErrRunNotInterruptible) {
			t.Fatalf("unexpected run_started error: %v", err)
		}
		return
	}
	if retry, rerr := b.Publish(ctx, sid, req); rerr != nil || !retry.Deduplicated || retry.Seq != res.Seq {
		t.Fatalf("retried run_started must deduplicate: first=%+v retry=%+v err=%v", res, retry, rerr)
	}
}

func runModelSpawnSubRun(t *testing.T, ctx context.Context, b *Broker, sid string, rng *rand.Rand, meta model.SessionMeta, nextRunID func() string) {
	t.Helper()
	req := ev(model.TypeRunStarted, textPayload("spawn"))
	req.RunID = nextRunID()
	if meta.ActiveRunStartSeq == 0 || meta.ActiveRunID == "" {
		want := ErrRunMismatch
		if meta.ActiveRunStartSeq == 0 {
			want = ErrNoActiveRun
		}
		req.ParentRunID = "ghost"
		if _, err := b.Publish(ctx, sid, req); !errors.Is(err, want) {
			t.Fatalf("T1 violated: sub-run without a fenced active parent returned %v, want %v", err, want)
		}
		return
	}
	req.ParentRunID = pickRun(rng, meta)
	req.IdempotencyKey = "spawn:" + req.RunID
	first := mustPublish(t, b, sid, req)
	if retry := mustPublish(t, b, sid, req); !retry.Deduplicated || retry.Seq != first.Seq {
		t.Fatalf("retried sub-run start must deduplicate: first=%+v retry=%+v", first, retry)
	}
}

func runModelPublishDelta(t *testing.T, ctx context.Context, b *Broker, sid string, rng *rand.Rand, meta model.SessionMeta, step int) {
	t.Helper()
	if meta.ActiveRunStartSeq == 0 {
		if rng.IntN(2) == 0 {
			mustPublish(t, b, sid, ev("user_message", textPayload("loose")))
			return
		}
		bad := []string{model.TypeRunFinished, model.TypeRunFailed, model.TypeRunInterrupted, model.TypeApprovalRequested}[rng.IntN(4)]
		req := ev(bad, "")
		if bad == model.TypeApprovalRequested {
			req.InterruptID = "orphan_gate"
		}
		if _, err := b.Publish(ctx, sid, req); !errors.Is(err, ErrNoActiveRun) {
			t.Fatalf("I5/E-09 violated: %s outside active run returned %v, want ErrNoActiveRun", bad, err)
		}
		return
	}
	req := ev("assistant_delta", textPayload(fmt.Sprintf("chunk-%d", step)))
	req.RunID = pickRun(rng, meta)
	req.IdempotencyKey = fmt.Sprintf("delta:%s:%d", req.RunID, step)
	first := mustPublish(t, b, sid, req)
	if dup := mustPublish(t, b, sid, req); !dup.Deduplicated || dup.Seq != first.Seq {
		t.Fatalf("I1/E-03 violated: duplicate delta allocated new seq: first=%+v dup=%+v", first, dup)
	}
}

func runModelApprovalCycle(t *testing.T, ctx context.Context, b *Broker, sid string, rng *rand.Rand, meta model.SessionMeta, step int) {
	t.Helper()
	if meta.ActiveRunStartSeq == 0 {
		return
	}
	target := pickRun(rng, meta)
	gateID := fmt.Sprintf("gate_%d_%d", step, rng.IntN(3))
	req := ev(model.TypeApprovalRequested, textPayload(gateID))
	req.RunID, req.InterruptID = target, gateID
	mustPublish(t, b, sid, req)
	if other := pickRun(rng, meta); other != target {
		req.RunID = other
		if _, err := b.Publish(ctx, sid, req); !errors.Is(err, ErrRunMismatch) {
			t.Fatalf("T2 violated: gate %q pending on %q was requested again by %q: %v", gateID, target, other, err)
		}
	}

	const contenders = 6
	explicit := rng.IntN(3)
	var winners atomic.Int32
	var winKey atomic.Value
	var winSeq atomic.Uint64
	var wg sync.WaitGroup
	for c := 0; c < contenders; c++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			key := fmt.Sprintf("resolve:%s:%d:%d", gateID, step, idx)
			cmd := model.PublishRequest{Type: model.TypeApprovalResolved, InterruptID: gateID, Payload: json.RawMessage(`{"decision":"approve"}`), IdempotencyKey: key}
			if explicit == 1 || (explicit == 2 && idx%2 == 0) {
				cmd.RunID = target
			}
			res, err := b.Submit(ctx, sid, cmd)
			switch {
			case err == nil:
				winners.Add(1)
				winKey.Store(key)
				winSeq.Store(res.Seq)
			case !errors.Is(err, ErrApprovalNotPending):
				t.Errorf("unexpected concurrent approval_resolved error: %v", err)
			}
		}(c)
	}
	wg.Wait()
	if got := winners.Load(); got != 1 {
		t.Fatalf("I5 violated: concurrent approval_resolved winners = %d, want 1", got)
	}
	cmds, err := readLog(ctx, b.store, sid, true, winSeq.Load()-1)
	if err != nil || len(cmds) == 0 || cmds[0].RunID != target {
		t.Fatalf("T2 violated: the winning approval_resolved must be routed to %q: %+v err=%v", target, cmds, err)
	}
	key, _ := winKey.Load().(string)
	retry, err := b.Submit(ctx, sid, model.PublishRequest{Type: model.TypeApprovalResolved, InterruptID: gateID, IdempotencyKey: key})
	if err != nil || !retry.Deduplicated || retry.Seq != winSeq.Load() {
		t.Fatalf("winning approval retry must deduplicate: retry=%+v wantSeq=%d err=%v", retry, winSeq.Load(), err)
	}
}

func runModelEndRun(t *testing.T, ctx context.Context, b *Broker, sid string, rng *rand.Rand, meta model.SessionMeta) {
	t.Helper()
	if meta.ActiveRunStartSeq == 0 {
		return
	}
	req := ev([]string{model.TypeRunFinished, model.TypeRunFailed, model.TypeRunInterrupted}[rng.IntN(3)], "")
	req.RunID = pickRun(rng, meta)
	mustPublish(t, b, sid, req)
}

func runModelZombieAndUnfencedProbes(t *testing.T, ctx context.Context, b *Broker, sid string, meta model.SessionMeta, dead []string) {
	t.Helper()
	if meta.ActiveRunStartSeq != 0 && meta.ActiveRunID != "" {
		if _, err := b.Publish(ctx, sid, ev("assistant_delta", textPayload("unfenced"))); !errors.Is(err, ErrRunMismatch) {
			t.Fatalf("E-10 violated: omitted run_id on fenced run %q returned %v, want ErrRunMismatch", meta.ActiveRunID, err)
		}
		if _, err := b.Publish(ctx, sid, ev(model.TypeRunFinished, "")); !errors.Is(err, ErrRunMismatch) {
			t.Fatalf("E-10 violated: omitted run_id on run_finished for %q returned %v, want ErrRunMismatch", meta.ActiveRunID, err)
		}
	}
	for _, oldID := range dead {
		stale := ev("assistant_delta", textPayload("zombie"))
		stale.RunID = oldID
		_, err := b.Publish(ctx, sid, stale)
		if !errors.Is(err, ErrNoActiveRun) && !errors.Is(err, ErrRunMismatch) {
			t.Fatalf("I3 violated: stale run %q publish accepted or wrong error: %v", oldID, err)
		}
		_, herr := b.Heartbeat(ctx, sid, model.HeartbeatRequest{RunID: oldID})
		if !errors.Is(herr, ErrNoActiveRun) && !errors.Is(herr, ErrRunMismatch) {
			t.Fatalf("I3 violated: stale run %q heartbeat returned %v", oldID, herr)
		}
	}
}

func runModelCommandAndHeartbeat(t *testing.T, ctx context.Context, b *Broker, sid string, rng *rand.Rand, meta model.SessionMeta, step int) {
	t.Helper()
	if meta.ActiveRunStartSeq == 0 {
		if _, err := b.Submit(ctx, sid, command(model.TypeCancel, "", "")); !errors.Is(err, ErrNoActiveRun) {
			t.Fatalf("C-01 violated: command without active run returned %v", err)
		}
		return
	}
	target, cmdType := pickRun(rng, meta), model.TypeSteer
	if rng.IntN(3) == 0 {
		cmdType = model.TypeCancel
	}
	sendID := target
	if target == meta.ActiveRunID && rng.IntN(2) == 0 {
		sendID = ""
	}
	res := mustSubmit(t, b, sid, command(cmdType, sendID, fmt.Sprintf("cmd:%d", step)))
	want := []string{target}
	if cmdType == model.TypeCancel {
		want = append(want, descendantsOf(meta, target)...)
	}
	cmds, err := readLog(ctx, b.store, sid, true, res.Seq-1)
	got := make([]string, len(cmds))
	for i, c := range cmds {
		got[i] = c.RunID
	}
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("T3 violated: %s sent to %q wrote commands for %q, want %q (err=%v)", cmdType, sendID, got, want, err)
	}
	if target != "" {
		if _, err := b.Heartbeat(ctx, sid, model.HeartbeatRequest{RunID: target, LeaseTTLMs: 500}); err != nil {
			t.Fatalf("Heartbeat(%s): %v", target, err)
		}
	}
}

func assertRunTreeInvariants(t *testing.T, meta model.SessionMeta) {
	t.Helper()
	starts := map[string]uint64{meta.ActiveRunID: meta.ActiveRunStartSeq}
	for _, sr := range meta.SubRuns {
		parentStart, ok := starts[sr.ParentRunID]
		if !ok || sr.ParentRunID == "" || parentStart >= sr.StartSeq {
			t.Fatalf("T1 violated: sub-run %+v has no earlier active parent: %+v", sr, meta)
		}
		if _, dup := starts[sr.RunID]; dup || sr.RunID == "" {
			t.Fatalf("T1 violated: sub-run id %q is empty or not unique: %+v", sr.RunID, meta)
		}
		starts[sr.RunID] = sr.StartSeq
	}
	if pending := slices.Sorted(slices.Values(meta.PendingInterruptIDs)); len(slices.Compact(pending)) != len(meta.PendingInterruptIDs) {
		t.Fatalf("T2 violated: an interrupt_id is pending twice: %v", meta.PendingInterruptIDs)
	}
}

func assertMetaInvariants(t *testing.T, ctx context.Context, store hotwindow.Storage, sid string, meta model.SessionMeta, prevCmdTop *uint64) {
	t.Helper()
	if meta.CommandLatestSeq < *prevCmdTop {
		t.Fatalf("I6 violated: CommandLatestSeq regressed from %d to %d", *prevCmdTop, meta.CommandLatestSeq)
	}
	*prevCmdTop = meta.CommandLatestSeq

	if meta.State == model.StateRunning || meta.State == model.StateWaitingApproval {
		if meta.ActiveRunStartSeq == 0 || meta.EarliestSeq > meta.ActiveRunStartSeq {
			t.Fatalf("I2 violated: active run truncated or unpinned: %+v", meta)
		}
		events, err := readLog(ctx, store, sid, false, meta.ActiveRunStartSeq-1)
		if err != nil || len(events) == 0 || events[0].Seq != meta.ActiveRunStartSeq || events[len(events)-1].Seq != meta.LatestSeq {
			t.Fatalf("I2 violated: active run slice incomplete: meta=%+v len=%d err=%v", meta, len(events), err)
		}
		assertRunTreeInvariants(t, meta)
		return
	}
	if meta.ActiveRunStartSeq != 0 || meta.ActiveRunID != "" || len(meta.PendingInterruptIDs) != 0 || meta.Lease != nil || meta.SubRuns != nil {
		t.Fatalf("inactive session retained active run residue: %+v", meta)
	}
	if meta.CommandEarliestSeq != meta.CommandLatestSeq+1 {
		t.Fatalf("I6 violated: finished run did not purge command buffer: %+v", meta)
	}
	if cmds, err := readLog(ctx, store, sid, true, 0); err != nil || len(cmds) != 0 {
		t.Fatalf("I6 violated: finished run leaked %d commands (err=%v)", len(cmds), err)
	}
}

func verifyReconnectCursorInvariant(t *testing.T, ctx context.Context, b *Broker, sid string, rng *rand.Rand, meta model.SessionMeta) {
	t.Helper()
	var after model.Cursor
	var wantReset string
	switch rng.IntN(5) {
	case 0:
		after = model.Cursor{}
	case 1:
		seq := meta.LatestSeq
		if meta.LatestSeq >= meta.EarliestSeq {
			span := meta.LatestSeq - (meta.EarliestSeq - 1) + 1
			seq = (meta.EarliestSeq - 1) + rng.Uint64N(span)
		}
		after = model.Cursor{Epoch: meta.Epoch, Seq: seq}
	case 2:
		if meta.EarliestSeq <= 2 {
			return
		}
		after = model.Cursor{Epoch: meta.Epoch, Seq: rng.Uint64N(meta.EarliestSeq - 1)}
		wantReset = model.ResetCursorExpired
	case 3:
		after = model.Cursor{Epoch: meta.Epoch, Seq: meta.LatestSeq + 5}
		wantReset = model.ResetCursorAhead
	case 4:
		after = model.Cursor{Epoch: "stale0000000", Seq: 1}
		wantReset = model.ResetEpochMismatch
	}

	st, err := b.OpenStream(ctx, sid, after)
	if err != nil {
		t.Fatalf("OpenStream(%+v): %v", after, err)
	}
	defer st.Close()
	reset, events, err := readAvailable(ctx, st)
	if err != nil {
		t.Fatalf("read after %+v: %v", after, err)
	}
	if wantReset == "" && reset != nil {
		t.Fatalf("I1/S-04 violated: unexpected cursor_reset %+v for after=%+v meta=%+v", reset, after, meta)
	}
	if wantReset != "" && (reset == nil || reset.Reason != wantReset) {
		t.Fatalf("S-05..07 violated: after=%+v got reset=%+v, want reason=%q (meta=%+v)", after, reset, wantReset, meta)
	}
	for i := 1; i < len(events); i++ {
		if events[i].Seq != events[i-1].Seq+1 {
			t.Fatalf("I1 violated: replay gap/dup at %d -> %d", events[i-1].Seq, events[i].Seq)
		}
	}
	if wantReset == "" && !after.IsZero() && len(events) > 0 && events[0].Seq != after.Seq+1 {
		t.Fatalf("I1 violated: in-window resume after %d started at %d", after.Seq, events[0].Seq)
	}
}

func drainLiveEvents(t *testing.T, ctx context.Context, sub *testSub) []model.Event {
	t.Helper()
	reset, events, err := readAvailable(ctx, sub.Stream)
	if reset != nil || err != nil {
		t.Fatalf("live feed must keep up without a reset or error: reset=%+v err=%v", reset, err)
	}
	return events
}

func assertEventLogInvariants(t *testing.T, log []model.Event) {
	t.Helper()
	sealedRuns := make(map[string]uint64)
	parentOf := make(map[string]string)
	for i, ev := range log {
		wantSeq := uint64(i + 1)
		if ev.Seq != wantSeq {
			t.Fatalf("I1 violated on live feed: index %d has seq %d, want %d", i, ev.Seq, wantSeq)
		}
		if endSeq, sealed := sealedRuns[ev.RunID]; sealed && ev.RunID != "" {
			t.Fatalf("I3 violated: run %q emitted event %+v at seq %d after sealing at seq %d", ev.RunID, ev, ev.Seq, endSeq)
		}
		if ev.Type == model.TypeRunStarted && ev.ParentRunID != "" {
			parentOf[ev.RunID] = ev.ParentRunID
		}
		if _, isTerm := model.TerminalState(ev.Type); isTerm && ev.RunID != "" {
			for child, parent := range parentOf {
				if _, ended := sealedRuns[child]; parent == ev.RunID && !ended {
					t.Fatalf("T4 violated: run %q ended at seq %d before its sub-run %q", ev.RunID, ev.Seq, child)
				}
			}
			sealedRuns[ev.RunID] = ev.Seq
		}
		if ev.Type == model.TypeRunInterrupted && string(ev.Payload) == `{"reason":"preempted"}` {
			if i+1 >= len(log) || log[i+1].Type != model.TypeRunStarted || log[i+1].Seq != ev.Seq+1 || log[i+1].RunID == "" || log[i+1].RunID == ev.RunID {
				t.Fatalf("I4 violated: preempted frame at seq %d not followed atomically by new run_started", ev.Seq)
			}
		}
	}
}
