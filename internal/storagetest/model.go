package storagetest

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

const sid = "model-prop"

type trial struct {
	t          *testing.T
	ctx        context.Context
	hs         [2]hotwindow.Storage
	rng        *rand.Rand
	meta       model.SessionMeta
	step, runs int
	prevCmdTop uint64
}

func testModelInvariants(t *testing.T, b Backend) {
	for _, seed := range []uint64{1, 7, 42, 20261209} {
		t.Run(fmt.Sprintf("seed_%d", seed), func(t *testing.T) { modelTrial(t, b, seed) })
	}
}

func modelTrial(t *testing.T, b Backend, seed uint64) {
	clock := newTestClock(time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC))
	open := b(t, Options{Clock: clock.Now, Retention: hotwindow.Retention{
		HistoryTTL:        50 * time.Millisecond,
		MaxHistoryBytes:   512,
		MaxActiveRunBytes: 64 << 10,
		MetaTTL:           time.Hour,
		IdempotencyWindow: time.Minute,
	}})
	tr := &trial{t: t, ctx: context.Background(), hs: [2]hotwindow.Storage{open(), open()}, rng: rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))}
	if _, err := tr.s().EnsureStream(tr.ctx, sid); err != nil {
		t.Fatalf("EnsureStream: %v", err)
	}
	var dead, prevActive []string
	var log []model.Event
	for ; tr.step < 240; tr.step++ {
		clock.Set(clock.Now().Add(10 * time.Millisecond))
		tr.meta = metaOf(t, tr.s(), sid)
		tr.assertMeta()
		active := runTargets(tr.meta)
		for _, id := range prevActive {
			if id != "" && !slices.Contains(active, id) {
				dead = append(dead, id)
			}
		}
		prevActive = active

		switch tr.rng.IntN(13) {
		case 0:
			tr.startOrPreempt()
		case 1, 2:
			tr.delta()
		case 3:
			tr.approvalCycle()
		case 4:
			tr.endRun()
		case 5:
			tr.zombieAndUnfencedProbes(dead)
		case 6:
			tr.commandAndHeartbeat()
		case 7:
			sweep(t, tr.s())
		case 8, 9:
			tr.resume()
		case 10, 11:
			tr.spawnSubRun()
		case 12:
			if err := tr.s().SealExpiredRuns(tr.ctx, 300*time.Millisecond); err != nil {
				t.Fatalf("SealExpiredRuns: %v", err)
			}
		}
		events, _ := readLog(t, tr.s(), sid, false, uint64(len(log)))
		log = append(log, events...)
	}

	tr.meta = metaOf(t, tr.s(), sid)
	tr.assertMeta()
	if uint64(len(log)) != tr.meta.LatestSeq {
		t.Fatalf("I1 violated: the tail reader saw %d events, want %d", len(log), tr.meta.LatestSeq)
	}
	assertEventLogInvariants(t, log)
}

func (tr *trial) s() hotwindow.Storage { return tr.hs[tr.rng.IntN(len(tr.hs))] }

func (tr *trial) must(command bool, e model.Entry) model.PublishResult {
	tr.t.Helper()
	s := tr.s()
	write := s.Append
	if command {
		write = s.AppendCommand
	}
	res, err := write(tr.ctx, sid, e)
	if err != nil {
		tr.t.Fatalf("append %s on %q: %v", e.Type, e.RunID, err)
	}
	return res
}

func (tr *trial) nextRunID() string {
	tr.runs++
	return fmt.Sprintf("run_%d", tr.runs)
}

func textPayload(s string) json.RawMessage {
	raw, _ := json.Marshal(map[string]string{"text": s})
	return raw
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

func (tr *trial) pickRun() string {
	ids := runTargets(tr.meta)
	return ids[tr.rng.IntN(len(ids))]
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

func (tr *trial) startOrPreempt() {
	e := model.Entry{Type: model.TypeRunStarted, Payload: textPayload("start")}
	if tr.rng.IntN(4) != 0 {
		e.RunID = tr.nextRunID()
	}
	if tr.meta.ActiveRunStartSeq != 0 && e.RunID != "" && tr.rng.IntN(2) == 0 {
		e.RunPolicy = model.RunPolicyInterrupt
	}
	e.IdempotencyKey = fmt.Sprintf("start:%s:%d", e.RunID, tr.rng.IntN(1000))
	res, err := tr.s().Append(tr.ctx, sid, e)
	if err != nil {
		if !errors.Is(err, hotwindow.ErrActiveRunExists) && !errors.Is(err, hotwindow.ErrRunNotInterruptible) {
			tr.t.Fatalf("unexpected run_started error: %v", err)
		}
		return
	}
	if retry, rerr := tr.s().Append(tr.ctx, sid, e); rerr != nil || !retry.Deduplicated || retry.Seq != res.Seq {
		tr.t.Fatalf("retried run_started must deduplicate: first=%+v retry=%+v err=%v", res, retry, rerr)
	}
}

func (tr *trial) spawnSubRun() {
	e := model.Entry{Type: model.TypeRunStarted, RunID: tr.nextRunID(), Payload: textPayload("spawn")}
	if tr.meta.ActiveRunStartSeq == 0 || tr.meta.ActiveRunID == "" {
		want := hotwindow.ErrRunMismatch
		if tr.meta.ActiveRunStartSeq == 0 {
			want = hotwindow.ErrNoActiveRun
		}
		e.ParentRunID = "ghost"
		if _, err := tr.s().Append(tr.ctx, sid, e); !errors.Is(err, want) {
			tr.t.Fatalf("T1 violated: sub-run without a fenced active parent returned %v, want %v", err, want)
		}
		return
	}
	e.ParentRunID, e.IdempotencyKey = tr.pickRun(), "spawn:"+e.RunID
	first := tr.must(false, e)
	if retry := tr.must(false, e); !retry.Deduplicated || retry.Seq != first.Seq {
		tr.t.Fatalf("retried sub-run start must deduplicate: first=%+v retry=%+v", first, retry)
	}
}

func (tr *trial) delta() {
	if tr.meta.ActiveRunStartSeq == 0 {
		if tr.rng.IntN(2) == 0 {
			tr.must(false, model.Entry{Type: "user_message", Payload: textPayload("loose")})
			return
		}
		e := model.Entry{Type: []string{model.TypeRunFinished, model.TypeRunFailed, model.TypeRunInterrupted, model.TypeApprovalRequested}[tr.rng.IntN(4)]}
		if e.Type == model.TypeApprovalRequested {
			e.InterruptID = "orphan_gate"
		}
		if _, err := tr.s().Append(tr.ctx, sid, e); !errors.Is(err, hotwindow.ErrNoActiveRun) {
			tr.t.Fatalf("I5/E-09 violated: %s outside active run returned %v, want ErrNoActiveRun", e.Type, err)
		}
		return
	}
	e := model.Entry{Type: "assistant_delta", RunID: tr.pickRun(), Payload: textPayload(fmt.Sprintf("chunk-%d", tr.step))}
	e.IdempotencyKey = fmt.Sprintf("delta:%s:%d", e.RunID, tr.step)
	first := tr.must(false, e)
	if dup := tr.must(false, e); !dup.Deduplicated || dup.Seq != first.Seq {
		tr.t.Fatalf("I1/E-03 violated: duplicate delta allocated new seq: first=%+v dup=%+v", first, dup)
	}
}

func (tr *trial) approvalCycle() {
	if tr.meta.ActiveRunStartSeq == 0 {
		return
	}
	target := tr.pickRun()
	gateID := fmt.Sprintf("gate_%d_%d", tr.step, tr.rng.IntN(3))
	req := model.Entry{Type: model.TypeApprovalRequested, RunID: target, InterruptID: gateID, Payload: textPayload(gateID)}
	tr.must(false, req)
	if other := tr.pickRun(); other != target {
		req.RunID = other
		if _, err := tr.s().Append(tr.ctx, sid, req); !errors.Is(err, hotwindow.ErrRunMismatch) {
			tr.t.Fatalf("T2 violated: gate %q pending on %q was requested again by %q: %v", gateID, target, other, err)
		}
	}

	const contenders = 6
	explicit := tr.rng.IntN(3)
	var winners atomic.Int32
	var winKey atomic.Value
	var winSeq atomic.Uint64
	var wg sync.WaitGroup
	for c := 0; c < contenders; c++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			key := fmt.Sprintf("resolve:%s:%d:%d", gateID, tr.step, idx)
			cmd := model.Entry{Type: model.TypeApprovalResolved, InterruptID: gateID, Payload: json.RawMessage(`{"decision":"approve"}`), IdempotencyKey: key}
			if explicit == 1 || (explicit == 2 && idx%2 == 0) {
				cmd.RunID = target
			}
			res, err := tr.hs[idx%len(tr.hs)].AppendCommand(tr.ctx, sid, cmd)
			switch {
			case err == nil:
				winners.Add(1)
				winKey.Store(key)
				winSeq.Store(res.Seq)
			case !errors.Is(err, hotwindow.ErrApprovalNotPending):
				tr.t.Errorf("unexpected concurrent approval_resolved error: %v", err)
			}
		}(c)
	}
	wg.Wait()
	if got := winners.Load(); got != 1 {
		tr.t.Fatalf("I5 violated: concurrent approval_resolved winners = %d, want 1", got)
	}
	if cmds, _ := readLog(tr.t, tr.s(), sid, true, winSeq.Load()-1); len(cmds) == 0 || cmds[0].RunID != target {
		tr.t.Fatalf("T2 violated: the winning approval_resolved must be routed to %q: %+v", target, cmds)
	}
	key, _ := winKey.Load().(string)
	retry, err := tr.s().AppendCommand(tr.ctx, sid, model.Entry{Type: model.TypeApprovalResolved, InterruptID: gateID, IdempotencyKey: key})
	if err != nil || !retry.Deduplicated || retry.Seq != winSeq.Load() {
		tr.t.Fatalf("winning approval retry must deduplicate: retry=%+v wantSeq=%d err=%v", retry, winSeq.Load(), err)
	}
}

func (tr *trial) endRun() {
	if tr.meta.ActiveRunStartSeq == 0 {
		return
	}
	tr.must(false, model.Entry{Type: []string{model.TypeRunFinished, model.TypeRunFailed, model.TypeRunInterrupted}[tr.rng.IntN(3)], RunID: tr.pickRun()})
}

func (tr *trial) zombieAndUnfencedProbes(dead []string) {
	if tr.meta.ActiveRunStartSeq != 0 && tr.meta.ActiveRunID != "" {
		for _, typ := range []string{"assistant_delta", model.TypeRunFinished} {
			if _, err := tr.s().Append(tr.ctx, sid, model.Entry{Type: typ}); !errors.Is(err, hotwindow.ErrRunMismatch) {
				tr.t.Fatalf("E-10 violated: omitted run_id on %s for fenced run %q returned %v, want ErrRunMismatch", typ, tr.meta.ActiveRunID, err)
			}
		}
	}
	for _, oldID := range dead {
		_, err := tr.s().Append(tr.ctx, sid, model.Entry{Type: "assistant_delta", RunID: oldID, Payload: textPayload("zombie")})
		if !errors.Is(err, hotwindow.ErrNoActiveRun) && !errors.Is(err, hotwindow.ErrRunMismatch) {
			tr.t.Fatalf("I3 violated: stale run %q publish accepted or wrong error: %v", oldID, err)
		}
		_, herr := tr.s().RenewLease(tr.ctx, sid, oldID, time.Second)
		if !errors.Is(herr, hotwindow.ErrNoActiveRun) && !errors.Is(herr, hotwindow.ErrRunMismatch) {
			tr.t.Fatalf("I3 violated: stale run %q lease renewal returned %v", oldID, herr)
		}
	}
}

func (tr *trial) commandAndHeartbeat() {
	if tr.meta.ActiveRunStartSeq == 0 {
		if _, err := tr.s().AppendCommand(tr.ctx, sid, model.Entry{Type: model.TypeCancel}); !errors.Is(err, hotwindow.ErrNoActiveRun) {
			tr.t.Fatalf("C-01 violated: command without active run returned %v", err)
		}
		return
	}
	target, cmdType := tr.pickRun(), model.TypeSteer
	if tr.rng.IntN(3) == 0 {
		cmdType = model.TypeCancel
	}
	sendID := target
	if target == tr.meta.ActiveRunID && tr.rng.IntN(2) == 0 {
		sendID = ""
	}
	res := tr.must(true, model.Entry{Type: cmdType, RunID: sendID, IdempotencyKey: fmt.Sprintf("cmd:%d", tr.step)})
	want := []string{target}
	if cmdType == model.TypeCancel {
		want = append(want, descendantsOf(tr.meta, target)...)
	}
	cmds, _ := readLog(tr.t, tr.s(), sid, true, res.Seq-1)
	got := make([]string, len(cmds))
	for i, c := range cmds {
		got[i] = c.RunID
	}
	if !slices.Equal(got, want) {
		tr.t.Fatalf("T3 violated: %s sent to %q wrote commands for %q, want %q", cmdType, sendID, got, want)
	}
	if target != "" {
		if _, err := tr.s().RenewLease(tr.ctx, sid, target, 500*time.Millisecond); err != nil {
			tr.t.Fatalf("RenewLease(%s): %v", target, err)
		}
	}
}

func (tr *trial) resume() {
	m := tr.meta
	after := m.EarliestSeq - 1 + tr.rng.Uint64N(m.LatestSeq-m.EarliestSeq+2)
	events, win := readLog(tr.t, tr.s(), sid, false, after)
	if win.EarliestSeq != m.EarliestSeq || win.LatestSeq != m.LatestSeq || uint64(len(events)) != m.LatestSeq-after {
		tr.t.Fatalf("I1 violated: resume after %d read %d events in %+v, meta=%+v", after, len(events), win, m)
	}
	for i, ev := range events {
		if ev.Seq != after+1+uint64(i) {
			tr.t.Fatalf("I1 violated: resume after %d has seq %d at index %d", after, ev.Seq, i)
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

func (tr *trial) assertMeta() {
	t, meta := tr.t, tr.meta
	t.Helper()
	if meta.CommandLatestSeq < tr.prevCmdTop {
		t.Fatalf("I6 violated: CommandLatestSeq regressed from %d to %d", tr.prevCmdTop, meta.CommandLatestSeq)
	}
	tr.prevCmdTop = meta.CommandLatestSeq

	if meta.State == model.StateRunning || meta.State == model.StateWaitingApproval {
		if meta.ActiveRunStartSeq == 0 || meta.EarliestSeq > meta.ActiveRunStartSeq {
			t.Fatalf("I2 violated: active run truncated or unpinned: %+v", meta)
		}
		events, _ := readLog(t, tr.s(), sid, false, meta.ActiveRunStartSeq-1)
		if len(events) == 0 || events[0].Seq != meta.ActiveRunStartSeq || events[len(events)-1].Seq != meta.LatestSeq {
			t.Fatalf("I2 violated: active run slice incomplete: meta=%+v len=%d", meta, len(events))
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
	if cmds, _ := readLog(t, tr.s(), sid, true, 0); len(cmds) != 0 {
		t.Fatalf("I6 violated: finished run leaked %d commands", len(cmds))
	}
}

func assertEventLogInvariants(t *testing.T, log []model.Event) {
	t.Helper()
	sealedRuns := make(map[string]uint64)
	parentOf := make(map[string]string)
	for i, ev := range log {
		if wantSeq := uint64(i + 1); ev.Seq != wantSeq {
			t.Fatalf("I1 violated on the tail reader: index %d has seq %d, want %d", i, ev.Seq, wantSeq)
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
