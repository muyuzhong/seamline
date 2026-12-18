package storagetest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/muyuzhong/seamline/internal/hotwindow"
	"github.com/muyuzhong/seamline/internal/model"
)

const sid = "model-prop"

type trial struct {
	t          *testing.T
	ctx        context.Context
	store      hotwindow.Storage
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
	store := b(Options{Clock: clock.Now, Retention: hotwindow.Retention{
		HistoryTTL:        50 * time.Millisecond,
		MaxHistoryBytes:   512,
		MaxActiveRunBytes: 64 << 10,
		MetaTTL:           time.Hour,
		IdempotencyWindow: time.Minute,
	}})
	tr := &trial{t: t, ctx: context.Background(), store: store, rng: rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))}
	if _, err := tr.store.EnsureStream(tr.ctx, sid); err != nil {
		t.Fatalf("EnsureStream: %v", err)
	}
	var dead []string
	var prevActive string
	var log []model.Event
	for ; tr.step < 240; tr.step++ {
		clock.Set(clock.Now().Add(10 * time.Millisecond))
		tr.meta = metaOf(t, tr.store, sid)
		tr.assertMeta()
		if prevActive != "" && prevActive != tr.meta.ActiveRunID {
			dead = append(dead, prevActive)
		}
		prevActive = tr.meta.ActiveRunID

		switch tr.rng.IntN(10) {
		case 0:
			tr.startOrPreempt()
		case 1, 2:
			tr.delta()
		case 3:
			tr.endRun()
		case 4:
			tr.zombieAndUnfencedProbes(dead)
		case 5:
			tr.commandAndHeartbeat()
		case 6:
			sweep(t, tr.store)
		case 7, 8:
			tr.resume()
		case 9:
			if err := tr.store.SealExpiredRuns(tr.ctx, 300*time.Millisecond); err != nil {
				t.Fatalf("SealExpiredRuns: %v", err)
			}
		}
		events, _ := readLog(t, tr.store, sid, false, uint64(len(log)))
		log = append(log, events...)
	}

	tr.meta = metaOf(t, tr.store, sid)
	tr.assertMeta()
	if uint64(len(log)) != tr.meta.LatestSeq {
		t.Fatalf("I1 violated: the tail reader saw %d events, want %d", len(log), tr.meta.LatestSeq)
	}
	assertEventLogInvariants(t, log)
}

func (tr *trial) must(command bool, e model.PublishRequest) model.PublishResult {
	tr.t.Helper()
	write := tr.store.Append
	if command {
		write = tr.store.AppendCommand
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

func (tr *trial) startOrPreempt() {
	e := model.PublishRequest{Type: model.TypeRunStarted, Payload: textPayload("start")}
	if tr.rng.IntN(4) != 0 {
		e.RunID = tr.nextRunID()
	}
	if tr.meta.ActiveRunStartSeq != 0 && e.RunID != "" && tr.rng.IntN(2) == 0 {
		e.RunPolicy = model.RunPolicyInterrupt
	}
	e.IdempotencyKey = fmt.Sprintf("start:%s:%d", e.RunID, tr.rng.IntN(1000))
	res, err := tr.store.Append(tr.ctx, sid, e)
	if err != nil {
		if !errors.Is(err, hotwindow.ErrActiveRunExists) && !errors.Is(err, hotwindow.ErrRunNotInterruptible) {
			tr.t.Fatalf("unexpected run_started error: %v", err)
		}
		return
	}
	if retry, rerr := tr.store.Append(tr.ctx, sid, e); rerr != nil || !retry.Deduplicated || retry.Seq != res.Seq {
		tr.t.Fatalf("retried run_started must deduplicate: first=%+v retry=%+v err=%v", res, retry, rerr)
	}
}

func (tr *trial) delta() {
	if tr.meta.ActiveRunStartSeq == 0 {
		if tr.rng.IntN(2) == 0 {
			tr.must(false, model.PublishRequest{Type: "user_message", Payload: textPayload("loose")})
			return
		}
		e := model.PublishRequest{Type: []string{model.TypeRunFinished, model.TypeRunFailed, model.TypeRunInterrupted}[tr.rng.IntN(3)]}
		if _, err := tr.store.Append(tr.ctx, sid, e); !errors.Is(err, hotwindow.ErrNoActiveRun) {
			tr.t.Fatalf("%s outside an active run returned %v, want ErrNoActiveRun", e.Type, err)
		}
		return
	}
	e := model.PublishRequest{Type: "assistant_delta", RunID: tr.meta.ActiveRunID, Payload: textPayload(fmt.Sprintf("chunk-%d", tr.step))}
	e.IdempotencyKey = fmt.Sprintf("delta:%s:%d", e.RunID, tr.step)
	first := tr.must(false, e)
	if dup := tr.must(false, e); !dup.Deduplicated || dup.Seq != first.Seq {
		tr.t.Fatalf("I1 violated: duplicate delta allocated new seq: first=%+v dup=%+v", first, dup)
	}
}

func (tr *trial) endRun() {
	if tr.meta.ActiveRunStartSeq == 0 {
		return
	}
	tr.must(false, model.PublishRequest{Type: []string{model.TypeRunFinished, model.TypeRunFailed, model.TypeRunInterrupted}[tr.rng.IntN(3)], RunID: tr.meta.ActiveRunID})
}

func (tr *trial) zombieAndUnfencedProbes(dead []string) {
	if tr.meta.ActiveRunStartSeq != 0 && tr.meta.ActiveRunID != "" {
		for _, typ := range []string{"assistant_delta", model.TypeRunFinished} {
			if _, err := tr.store.Append(tr.ctx, sid, model.PublishRequest{Type: typ}); !errors.Is(err, hotwindow.ErrRunMismatch) {
				tr.t.Fatalf("omitted run_id on %s for fenced run %q returned %v, want ErrRunMismatch", typ, tr.meta.ActiveRunID, err)
			}
		}
	}
	for _, oldID := range dead {
		_, err := tr.store.Append(tr.ctx, sid, model.PublishRequest{Type: "assistant_delta", RunID: oldID, Payload: textPayload("zombie")})
		if !errors.Is(err, hotwindow.ErrNoActiveRun) && !errors.Is(err, hotwindow.ErrRunMismatch) {
			tr.t.Fatalf("I3 violated: stale run %q publish accepted or wrong error: %v", oldID, err)
		}
		_, herr := tr.store.RenewLease(tr.ctx, sid, oldID, time.Second)
		if !errors.Is(herr, hotwindow.ErrNoActiveRun) && !errors.Is(herr, hotwindow.ErrRunMismatch) {
			tr.t.Fatalf("I3 violated: stale run %q lease renewal returned %v", oldID, herr)
		}
	}
}

func (tr *trial) commandAndHeartbeat() {
	if tr.meta.ActiveRunStartSeq == 0 {
		if _, err := tr.store.AppendCommand(tr.ctx, sid, model.PublishRequest{Type: model.TypeCancel}); !errors.Is(err, hotwindow.ErrNoActiveRun) {
			tr.t.Fatalf("command without an active run returned %v, want ErrNoActiveRun", err)
		}
		return
	}
	target, cmdType := tr.meta.ActiveRunID, model.TypeSteer
	if tr.rng.IntN(3) == 0 {
		cmdType = model.TypeCancel
	}
	sendID := target
	if tr.rng.IntN(2) == 0 {
		sendID = ""
	}
	res := tr.must(true, model.PublishRequest{Type: cmdType, RunID: sendID, IdempotencyKey: fmt.Sprintf("cmd:%d", tr.step)})
	cmds, _ := readLog(tr.t, tr.store, sid, true, res.Seq-1)
	if len(cmds) != 1 || cmds[0].RunID != target || cmds[0].Type != cmdType {
		tr.t.Fatalf("%s sent to %q wrote %+v, want target %q", cmdType, sendID, cmds, target)
	}
	if target != "" {
		if _, err := tr.store.RenewLease(tr.ctx, sid, target, 500*time.Millisecond); err != nil {
			tr.t.Fatalf("RenewLease(%s): %v", target, err)
		}
	}
}

func (tr *trial) resume() {
	m := tr.meta
	after := m.EarliestSeq - 1 + tr.rng.Uint64N(m.LatestSeq-m.EarliestSeq+2)
	events, win := readLog(tr.t, tr.store, sid, false, after)
	if win.EarliestSeq != m.EarliestSeq || win.LatestSeq != m.LatestSeq || uint64(len(events)) != m.LatestSeq-after {
		tr.t.Fatalf("I1 violated: resume after %d read %d events in %+v, meta=%+v", after, len(events), win, m)
	}
	for i, ev := range events {
		if ev.Seq != after+1+uint64(i) {
			tr.t.Fatalf("I1 violated: resume after %d has seq %d at index %d", after, ev.Seq, i)
		}
	}
}

func (tr *trial) assertMeta() {
	t, meta := tr.t, tr.meta
	t.Helper()
	if meta.CommandLatestSeq < tr.prevCmdTop {
		t.Fatalf("I6 violated: CommandLatestSeq regressed from %d to %d", tr.prevCmdTop, meta.CommandLatestSeq)
	}
	tr.prevCmdTop = meta.CommandLatestSeq

	if meta.State == model.StateRunning {
		if meta.ActiveRunStartSeq == 0 || meta.EarliestSeq > meta.ActiveRunStartSeq {
			t.Fatalf("I2 violated: active run truncated or unpinned: %+v", meta)
		}
		events, _ := readLog(t, tr.store, sid, false, meta.ActiveRunStartSeq-1)
		if len(events) == 0 || events[0].Seq != meta.ActiveRunStartSeq || events[len(events)-1].Seq != meta.LatestSeq {
			t.Fatalf("I2 violated: active run slice incomplete: meta=%+v len=%d", meta, len(events))
		}
		return
	}
	if meta.ActiveRunStartSeq != 0 || meta.ActiveRunID != "" || meta.Lease != nil {
		t.Fatalf("inactive session retained active run residue: %+v", meta)
	}
	if meta.CommandEarliestSeq != meta.CommandLatestSeq+1 {
		t.Fatalf("I6 violated: finished run did not purge command buffer: %+v", meta)
	}
	if cmds, _ := readLog(t, tr.store, sid, true, 0); len(cmds) != 0 {
		t.Fatalf("I6 violated: finished run leaked %d commands", len(cmds))
	}
}

func assertEventLogInvariants(t *testing.T, log []model.Event) {
	t.Helper()
	sealedRuns := make(map[string]uint64)
	for i, ev := range log {
		if wantSeq := uint64(i + 1); ev.Seq != wantSeq {
			t.Fatalf("I1 violated on the tail reader: index %d has seq %d, want %d", i, ev.Seq, wantSeq)
		}
		if endSeq, sealed := sealedRuns[ev.RunID]; sealed && ev.RunID != "" {
			t.Fatalf("I3 violated: run %q emitted event %+v at seq %d after sealing at seq %d", ev.RunID, ev, ev.Seq, endSeq)
		}
		if _, isTerm := model.TerminalState(ev.Type); isTerm && ev.RunID != "" {
			sealedRuns[ev.RunID] = ev.Seq
		}
		if ev.Type == model.TypeRunInterrupted && string(ev.Payload) == `{"reason":"preempted"}` {
			if i+1 >= len(log) || log[i+1].Type != model.TypeRunStarted || log[i+1].Seq != ev.Seq+1 || log[i+1].RunID == "" || log[i+1].RunID == ev.RunID {
				t.Fatalf("I4 violated: preempted frame at seq %d not followed atomically by new run_started", ev.Seq)
			}
		}
	}
}
