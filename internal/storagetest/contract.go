package storagetest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/muyuzhong/seamline/internal/hotwindow"
	"github.com/muyuzhong/seamline/internal/model"
)

func fixedEpochs(epochs ...string) func() string {
	var mu sync.Mutex
	i := 0
	return func() string {
		mu.Lock()
		defer mu.Unlock()
		e := epochs[min(i, len(epochs)-1)]
		i++
		return e
	}
}

type testClock struct {
	mu  sync.Mutex
	now time.Time
}

func newTestClock(t time.Time) *testClock {
	return &testClock{now: t}
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testClock) Set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = t
}

type writer struct {
	t  *testing.T
	s  hotwindow.Storage
	id string
}

func newWriter(t *testing.T, s hotwindow.Storage, id string) *writer {
	t.Helper()
	if _, err := s.EnsureStream(context.Background(), id); err != nil {
		t.Fatalf("EnsureStream(%s): %v", id, err)
	}
	return &writer{t: t, s: s, id: id}
}

func payloadOf(n int) json.RawMessage {
	return json.RawMessage(`"` + strings.Repeat("x", max(n-2, 0)) + `"`)
}

func lastOf(evs []model.Event) model.Event {
	if len(evs) == 0 {
		return model.Event{}
	}
	return evs[len(evs)-1]
}

func readLog(t *testing.T, s hotwindow.Storage, id string, commands bool, after uint64) ([]model.Event, model.Window) {
	t.Helper()
	win, raws, _, err := s.Read(context.Background(), id, commands, after, 1<<20, nil)
	if err != nil {
		t.Fatalf("Read(%s, after=%d): %v", id, after, err)
	}
	out := make([]model.Event, len(raws))
	for i, raw := range raws {
		if err := json.Unmarshal(raw.JSON, &out[i]); err != nil {
			t.Fatalf("decode %s: %v", raw.JSON, err)
		}
	}
	return out, win
}

func metaOf(t *testing.T, s hotwindow.Storage, id string) model.SessionMeta {
	t.Helper()
	info, ok, err := s.Stream(context.Background(), id)
	if err != nil || !ok {
		t.Fatalf("Stream(%s): ok=%v err=%v", id, ok, err)
	}
	return info
}

func (w *writer) append(eventType string, payloadLen int) (model.SessionMeta, error) {
	if _, err := w.s.Append(context.Background(), w.id, model.Entry{Type: eventType, Payload: payloadOf(payloadLen)}); err != nil {
		return model.SessionMeta{}, err
	}
	info, _, err := w.s.Stream(context.Background(), w.id)
	return info, err
}

func (w *writer) must(eventType string, payloadLen int) model.SessionMeta {
	w.t.Helper()
	info, err := w.append(eventType, payloadLen)
	if err != nil {
		w.t.Fatalf("append %s: %v", eventType, err)
	}
	return info
}

func (w *writer) window() (string, model.SessionMeta) {
	w.t.Helper()
	events, _ := readLog(w.t, w.s, w.id, false, 0)
	info, _, _ := w.s.Stream(context.Background(), w.id)
	seqs := make([]string, len(events))
	for i, ev := range events {
		seqs[i] = fmt.Sprint(ev.Seq)
	}
	return strings.Join(seqs, ","), info
}

func size(eventType string, payloadLen int) int64 {
	return hotwindow.EntrySize(model.Entry{Type: eventType, Payload: payloadOf(payloadLen)})
}

func sweep(t *testing.T, s hotwindow.Storage) {
	t.Helper()
	if err := s.Sweep(context.Background()); err != nil {
		t.Fatalf("Sweep: %v", err)
	}
}

func testAppendContractAndRead(t *testing.T, b Backend) {
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Millisecond)
	s := b.open(t, Options{Epochs: fixedEpochs("ep-1"), Clock: func() time.Time { return now }})

	if _, err := s.Append(ctx, "a", model.Entry{Type: "msg"}); !errors.Is(err, hotwindow.ErrStreamNotFound) {
		t.Fatalf("append before EnsureStream: want hotwindow.ErrStreamNotFound, got %v", err)
	}
	if _, err := s.Append(ctx, "", model.Entry{Type: "msg"}); !errors.Is(err, hotwindow.ErrInvalidSessionID) {
		t.Fatalf("empty session: want hotwindow.ErrInvalidSessionID, got %v", err)
	}
	info, err := s.EnsureStream(ctx, "a")
	if err != nil || info.Epoch != "ep-1" || info.EarliestSeq != 1 || info.LatestSeq != 0 || info.State != model.StateIdle {
		t.Fatalf("new stream: %+v err=%v", info, err)
	}
	for want := uint64(1); want <= 5; want++ {
		res, err := s.Append(ctx, "a", model.Entry{Type: "msg", Payload: json.RawMessage(`{"n":1}`)})
		info := metaOf(t, s, "a")
		evs, _ := readLog(t, s, "a", false, want-1)
		ev := lastOf(evs)
		if err != nil || res.Seq != want || len(evs) != 1 || ev.Seq != want || ev.Epoch != "ep-1" || ev.Type != "msg" || !ev.CreatedAt.Equal(now) || info.LatestSeq != want {
			t.Fatalf("append %d: res=%+v event=%+v info=%+v err=%v", want, res, ev, info, err)
		}
	}
	w := &writer{t: t, s: s, id: "a"}
	if got, info := w.window(); got != "1,2,3,4,5" || info.EarliestSeq != 1 || info.LatestSeq != 5 {
		t.Fatalf("window = %s (%+v)", got, info)
	}
	if after3, _ := readLog(t, s, "a", false, 3); len(after3) != 2 || after3[0].Seq != 4 {
		t.Fatalf("Read after 3 = %+v", after3)
	}
	if _, part, behind, _ := s.Read(ctx, "a", false, 0, 2, nil); len(part) != 2 || part[1].Seq != 2 || behind != nil {
		t.Fatalf("a limited Read must stop at the limit without a wait channel: %+v wait=%v", part, behind)
	}
	_, _, wait, err := s.Read(ctx, "a", false, 5, 16, nil)
	if err != nil || wait == nil {
		t.Fatalf("a caught-up Read must return a wait channel: err=%v", err)
	}
	if _, err := s.AppendCommand(ctx, "a", model.Entry{Type: model.TypeSteer}); !errors.Is(err, hotwindow.ErrNoActiveRun) {
		t.Fatalf("want hotwindow.ErrNoActiveRun, got %v", err)
	}
	select {
	case <-wait:
		t.Fatalf("a refused write must not wake readers")
	default:
	}
	if _, err := s.Append(ctx, "a", model.Entry{Type: "msg"}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	select {
	case <-wait:
	case <-time.After(2 * time.Second):
		t.Fatalf("an append must close the wait channel")
	}
	if _, _, _, err := s.Read(ctx, "missing", false, 0, 1, nil); !errors.Is(err, hotwindow.ErrStreamNotFound) {
		t.Fatalf("Read missing: want hotwindow.ErrStreamNotFound, got %v", err)
	}
	if again, _ := s.EnsureStream(ctx, "a"); again.Epoch != "ep-1" || again.LatestSeq != 6 {
		t.Fatalf("EnsureStream on an existing stream must keep it: %+v", again)
	}
}

func testRunStateMachine(t *testing.T, b Backend) {
	w := newWriter(t, b.open(t, Options{}), "runs")
	for _, typ := range []string{model.TypeRunFinished, model.TypeRunFailed, model.TypeRunInterrupted, model.TypeApprovalRequested} {
		if _, err := w.append(typ, 2); !errors.Is(err, hotwindow.ErrNoActiveRun) {
			t.Fatalf("lifecycle event %s outside a run: want hotwindow.ErrNoActiveRun, got %v", typ, err)
		}
	}
	steps := []struct {
		eventType string
		pin       uint64
		state     model.SessionState
	}{
		{"msg", 0, model.StateIdle},
		{model.TypeRunStarted, 2, model.StateRunning},
		{"assistant_delta", 2, model.StateRunning},
		{model.TypeRunFailed, 0, model.StateFailed},
		{"msg", 0, model.StateFailed},
		{model.TypeRunStarted, 6, model.StateRunning},
		{model.TypeRunInterrupted, 0, model.StateInterrupted},
	}
	for i, st := range steps {
		if info := w.must(st.eventType, 2); info.ActiveRunStartSeq != st.pin || info.State != st.state {
			t.Fatalf("step %d (%s): pin=%d state=%s, want pin=%d state=%s", i+1, st.eventType, info.ActiveRunStartSeq, info.State, st.pin, st.state)
		}
	}
}

func testRunGuardAndFencing(t *testing.T, b Backend) {
	ctx := context.Background()
	w := newWriter(t, b.open(t, Options{}), "fence")
	steps := []struct {
		eventType, runID string
		err              error
		stamped, active  string
	}{
		{"assistant_delta", "run_a", hotwindow.ErrNoActiveRun, "", ""},
		{"msg", "", nil, "", ""},
		{model.TypeRunStarted, "run_a", nil, "run_a", "run_a"},
		{model.TypeRunStarted, "run_a", hotwindow.ErrActiveRunExists, "", "run_a"},
		{model.TypeRunStarted, "", hotwindow.ErrActiveRunExists, "", "run_a"},
		{"assistant_delta", "run_b", hotwindow.ErrRunMismatch, "", "run_a"},
		{model.TypeRunFinished, "run_b", hotwindow.ErrRunMismatch, "", "run_a"},
		{"assistant_delta", "", hotwindow.ErrRunMismatch, "", "run_a"},
		{model.TypeRunFinished, "", hotwindow.ErrRunMismatch, "", "run_a"},
		{"assistant_delta", "run_a", nil, "run_a", "run_a"},
		{model.TypeRunFinished, "run_a", nil, "run_a", ""},
		{model.TypeRunFinished, "run_a", hotwindow.ErrNoActiveRun, "", ""},
		{model.TypeRunStarted, "", nil, "", ""},
		{"assistant_delta", "", nil, "", ""},
		{"assistant_delta", "run_a", hotwindow.ErrRunMismatch, "", ""},
	}
	for i, st := range steps {
		res, err := w.s.Append(ctx, w.id, model.Entry{Type: st.eventType, RunID: st.runID})
		info := metaOf(t, w.s, w.id)
		var ev model.Event
		if err == nil {
			evs, _ := readLog(t, w.s, w.id, false, res.Seq-1)
			ev = lastOf(evs)
		}
		if !errors.Is(err, st.err) || ev.RunID != st.stamped || info.ActiveRunID != st.active {
			t.Fatalf("step %d (%s run_id=%q): err=%v stamped=%q active=%q, want err=%v stamped=%q active=%q",
				i+1, st.eventType, st.runID, err, ev.RunID, info.ActiveRunID, st.err, st.stamped, st.active)
		}
	}
	if _, info := w.window(); info.LatestSeq != 6 || info.ActiveRunStartSeq != 5 {
		t.Fatalf("rejected appends must not consume a seq: %+v", info)
	}
}

func testCommandLog(t *testing.T, b Backend) {
	ctx := context.Background()
	runSize := func(eventType string, payloadLen int) int64 { return size(eventType, payloadLen) + int64(len("run_a")) }
	s := b.open(t, Options{Retention: hotwindow.Retention{MaxActiveRunBytes: runSize(model.TypeRunStarted, 2) + 2*runSize(model.TypeSteer, 100)}})
	w := newWriter(t, s, "cmd")
	command := func(cmdType, runID string) (model.Event, error) {
		res, err := s.AppendCommand(ctx, w.id, model.Entry{Type: cmdType, RunID: runID, Payload: payloadOf(100)})
		if err != nil {
			return model.Event{}, err
		}
		cmds, _ := readLog(t, s, w.id, true, res.Seq-1)
		return lastOf(cmds), nil
	}

	if _, err := command(model.TypeCancel, ""); !errors.Is(err, hotwindow.ErrNoActiveRun) {
		t.Fatalf("a command needs an active run, got %v", err)
	}
	if _, err := s.Append(ctx, w.id, model.Entry{Type: model.TypeRunStarted, RunID: "run_a", Payload: payloadOf(2)}); err != nil {
		t.Fatalf("run_started: %v", err)
	}
	for _, runID := range []string{"run_a", ""} {
		if ev, err := command(model.TypeSteer, runID); err != nil || ev.RunID != "run_a" {
			t.Fatalf("steer run_id=%q: %+v err=%v, want it stamped with run_a", runID, ev, err)
		}
	}
	if _, err := command(model.TypeSteer, "run_b"); !errors.Is(err, hotwindow.ErrRunMismatch) {
		t.Fatalf("want hotwindow.ErrRunMismatch, got %v", err)
	}
	if _, err := command(model.TypeSteer, ""); !errors.Is(err, hotwindow.ErrActiveRunQuotaExceeded) {
		t.Fatalf("commands share MaxActiveRunBytes with the run, got %v", err)
	}
	if ev, err := command(model.TypeCancel, ""); err != nil || ev.Seq != 3 {
		t.Fatalf("cancel must be exempt from the quota: %+v err=%v", ev, err)
	}
	if _, err := s.Append(ctx, w.id, model.Entry{Type: "d", RunID: "run_a", Payload: payloadOf(2)}); !errors.Is(err, hotwindow.ErrActiveRunQuotaExceeded) {
		t.Fatalf("pending commands count against the run's events, got %v", err)
	}
	if cmds, win := readLog(t, s, w.id, true, 1); len(cmds) != 2 || cmds[0].Seq != 2 || win.EarliestSeq != 1 || win.LatestSeq != 3 {
		t.Fatalf("commands after 1 = %+v %+v", cmds, win)
	}

	_, err := s.Append(ctx, w.id, model.Entry{Type: model.TypeRunFinished, RunID: "run_a", Payload: payloadOf(2)})
	if info := metaOf(t, s, w.id); err != nil || info.CommandEarliestSeq != 4 || info.CommandLatestSeq != 3 {
		t.Fatalf("the end of a run must drop its commands and keep the counter: %+v err=%v", info, err)
	}
	if cmds, _ := readLog(t, s, w.id, true, 0); len(cmds) != 0 {
		t.Fatalf("commands of a finished run must be gone: %+v", cmds)
	}
	if _, err := command(model.TypeCancel, "run_a"); !errors.Is(err, hotwindow.ErrNoActiveRun) {
		t.Fatalf("want hotwindow.ErrNoActiveRun after the run ended, got %v", err)
	}
	w.must(model.TypeRunStarted, 2)
	if ev, err := command(model.TypeCancel, ""); err != nil || ev.Seq != 4 || ev.RunID != "" {
		t.Fatalf("next run's command must continue the counter: %+v err=%v", ev, err)
	}
}

func testApprovalGate(t *testing.T, b Backend) {
	ctx := context.Background()
	s := b.open(t, Options{Retention: hotwindow.Retention{MaxActiveRunBytes: 700}})
	w := newWriter(t, s, "gate")
	appendEvent := func(e model.Entry) model.SessionMeta {
		t.Helper()
		if _, err := s.Append(ctx, w.id, e); err != nil {
			t.Fatalf("append %s %s: %v", e.Type, e.InterruptID, err)
		}
		return metaOf(t, s, w.id)
	}
	request := func(runID, id string) model.SessionMeta {
		t.Helper()
		return appendEvent(model.Entry{Type: model.TypeApprovalRequested, RunID: runID, InterruptID: id})
	}
	resolve := func(id string) (model.SessionMeta, error) {
		_, err := s.AppendCommand(ctx, w.id, model.Entry{Type: model.TypeApprovalResolved, InterruptID: id, Payload: payloadOf(200)})
		return metaOf(t, s, w.id), err
	}

	appendEvent(model.Entry{Type: model.TypeRunStarted, RunID: "run_a"})
	request("run_a", "call_1")
	request("run_a", "call_2")
	info := request("run_a", "call_1")
	if info.State != model.StateWaitingApproval || !slices.Equal(info.PendingInterruptIDs, []string{"call_1", "call_2"}) {
		t.Fatalf("parallel gates must all be pending and a re-request must change nothing: %+v", info)
	}
	info.PendingInterruptIDs[0] = "mutated"
	if again, _, _ := s.Stream(ctx, w.id); again.PendingInterruptIDs[0] != "call_1" {
		t.Fatalf("meta must not alias the pending set: %+v", again)
	}
	if _, err := s.AppendCommand(ctx, w.id, model.Entry{Type: model.TypeSteer, Payload: payloadOf(400)}); !errors.Is(err, hotwindow.ErrActiveRunQuotaExceeded) {
		t.Fatalf("want the quota to reject a steer, got %v", err)
	}
	if info, err := resolve("call_1"); err != nil || info.State != model.StateWaitingApproval || !slices.Equal(info.PendingInterruptIDs, []string{"call_2"}) {
		t.Fatalf("approval_resolved must be exempt from the quota and release only its gate: %+v err=%v", info, err)
	}
	for _, id := range []string{"call_1", "call_9"} {
		if _, err := resolve(id); !errors.Is(err, hotwindow.ErrApprovalNotPending) {
			t.Fatalf("resolve %s: want hotwindow.ErrApprovalNotPending, got %v", id, err)
		}
	}
	if info, err := resolve("call_2"); err != nil || info.State != model.StateRunning || len(info.PendingInterruptIDs) != 0 || info.CommandLatestSeq != 2 {
		t.Fatalf("the last resolution must return the run to running: %+v err=%v", info, err)
	}

	appendEvent(model.Entry{Type: model.TypeRunFinished, RunID: "run_a"})
	appendEvent(model.Entry{Type: model.TypeRunStarted, RunID: "run_b"})
	request("run_b", "call_1")
	if info := appendEvent(model.Entry{Type: model.TypeRunFailed, RunID: "run_b"}); info.State != model.StateFailed || len(info.PendingInterruptIDs) != 0 {
		t.Fatalf("the end of a run must clear its pending approvals: %+v", info)
	}
	if _, err := resolve("call_1"); !errors.Is(err, hotwindow.ErrNoActiveRun) {
		t.Fatalf("a late resolution must find no run, got %v", err)
	}
	if _, err := s.Append(ctx, w.id, model.Entry{Type: model.TypeApprovalRequested, InterruptID: "call_x"}); !errors.Is(err, hotwindow.ErrNoActiveRun) {
		t.Fatalf("approval_requested outside a run must be rejected with hotwindow.ErrNoActiveRun, got %v", err)
	}
}

func testLeaseRenewal(t *testing.T, b Backend) {
	ctx := context.Background()
	t0 := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)
	clock := newTestClock(t0)
	s := b.open(t, Options{Clock: clock.Now})
	w := newWriter(t, s, "lease")
	renew := func(runID string) (model.Lease, error) {
		return s.RenewLease(ctx, w.id, runID, 30*time.Second)
	}
	publish := func(eventType, runID string) model.SessionMeta {
		t.Helper()
		if _, err := s.Append(ctx, w.id, model.Entry{Type: eventType, RunID: runID}); err != nil {
			t.Fatalf("append %s: %v", eventType, err)
		}
		return metaOf(t, s, w.id)
	}
	expiresAt := func(info model.SessionMeta) time.Time {
		t.Helper()
		if info.Lease == nil {
			t.Fatalf("want a leased run: %+v", info)
		}
		return info.Lease.ExpiresAt
	}

	if _, err := renew("run_a"); !errors.Is(err, hotwindow.ErrNoActiveRun) {
		t.Fatalf("want hotwindow.ErrNoActiveRun, got %v", err)
	}
	if info := publish(model.TypeRunStarted, "run_a"); info.Lease != nil {
		t.Fatalf("a run has no lease before its first heartbeat: %+v", info)
	}
	if _, err := renew("run_b"); !errors.Is(err, hotwindow.ErrRunMismatch) {
		t.Fatalf("want hotwindow.ErrRunMismatch, got %v", err)
	}
	clock.Set(t0.Add(time.Second))
	lease, err := renew("run_a")
	if info := metaOf(t, s, w.id); err != nil || lease.TTLMs != 30000 || !lease.ExpiresAt.Equal(t0.Add(31*time.Second)) ||
		!expiresAt(info).Equal(lease.ExpiresAt) || info.LatestSeq != 1 || !info.UpdatedAt.Equal(t0) {
		t.Fatalf("a heartbeat must lease the run without a seq or an updated_at change: %+v %+v err=%v", lease, info, err)
	}
	clock.Set(t0.Add(10 * time.Second))
	if _, err := s.Append(ctx, w.id, model.Entry{Type: "note"}); !errors.Is(err, hotwindow.ErrRunMismatch) {
		t.Fatalf("an unfenced event on a fenced run must be rejected with hotwindow.ErrRunMismatch, got %v", err)
	}
	if again, _, _ := s.Stream(ctx, w.id); !expiresAt(again).Equal(t0.Add(31 * time.Second)) {
		t.Fatalf("a rejected unfenced event must not renew the lease: %+v", again.Lease)
	}
	if info := publish("assistant_delta", "run_a"); !expiresAt(info).Equal(t0.Add(40 * time.Second)) {
		t.Fatalf("an event of the lease holder must renew the lease: %+v", info.Lease)
	}
	if info := publish(model.TypeRunFinished, "run_a"); info.Lease != nil {
		t.Fatalf("the end of a run must drop its lease: %+v", info.Lease)
	}
}

func testSealExpiredRuns(t *testing.T, b Backend) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	clock := newTestClock(t0)
	s := b.open(t, Options{Clock: clock.Now})
	idle, leased := newWriter(t, s, "idle"), newWriter(t, s, "leased")
	seal := func(at time.Duration) {
		t.Helper()
		clock.Set(t0.Add(at))
		if err := s.SealExpiredRuns(ctx, time.Minute); err != nil {
			t.Fatalf("SealExpiredRuns: %v", err)
		}
	}
	lastEvent := func(w *writer) model.Event {
		t.Helper()
		evs, _ := readLog(t, s, w.id, false, 0)
		return lastOf(evs)
	}

	idle.must(model.TypeRunStarted, 2)
	if _, err := s.Append(ctx, leased.id, model.Entry{Type: model.TypeRunStarted, RunID: "run_l"}); err != nil {
		t.Fatalf("run_started: %v", err)
	}
	clock.Set(t0.Add(30 * time.Second))
	idle.must("delta", 2)
	if _, err := s.RenewLease(ctx, leased.id, "run_l", 2*time.Minute); err != nil {
		t.Fatalf("RenewLease: %v", err)
	}
	clock.Set(t0.Add(80 * time.Second))
	if _, err := s.AppendCommand(ctx, idle.id, model.Entry{Type: model.TypeSteer}); err != nil {
		t.Fatalf("steer: %v", err)
	}

	seal(89 * time.Second)
	if info := metaOf(t, s, idle.id); info.State != model.StateRunning {
		t.Fatalf("a run must stay until its last event plus the idle timeout, commands not counted: %+v", info)
	}
	seal(90 * time.Second)
	if ev := lastEvent(idle); ev.Seq != 3 || ev.Type != model.TypeRunFailed || string(ev.Payload) != `{"reason":"idle_timeout"}` {
		t.Fatalf("a silent run must be sealed with idle_timeout: %+v (%s)", ev, ev.Payload)
	}
	if info := metaOf(t, s, idle.id); info.State != model.StateFailed || info.CommandEarliestSeq != info.CommandLatestSeq+1 {
		t.Fatalf("the sealed run must be failed with its commands dropped: %+v", info)
	}
	if info := metaOf(t, s, leased.id); info.State != model.StateRunning {
		t.Fatalf("a lease must replace the idle deadline: %+v", info)
	}

	seal(149 * time.Second)
	if info := metaOf(t, s, leased.id); info.State != model.StateRunning {
		t.Fatalf("a run must stay until its lease expires: %+v", info)
	}
	seal(150 * time.Second)
	if ev := lastEvent(leased); ev.Seq != 2 || ev.RunID != "run_l" || string(ev.Payload) != `{"reason":"worker_lost"}` {
		t.Fatalf("an expired lease must be sealed with worker_lost: %+v (%s)", ev, ev.Payload)
	}
	if _, err := s.RenewLease(ctx, leased.id, "run_l", time.Minute); !errors.Is(err, hotwindow.ErrNoActiveRun) {
		t.Fatalf("the lost worker must be fenced, got %v", err)
	}

	idle.must("note", 2)
	seal(time.Hour)
	if a, b := metaOf(t, s, idle.id), metaOf(t, s, leased.id); a.LatestSeq != 4 || b.LatestSeq != 2 || b.Lease != nil {
		t.Fatalf("sealing must be once per run and never touch events outside a run: %+v %+v", a, b)
	}
}

func renderEvents(t *testing.T, s hotwindow.Storage, id string, commands bool, after uint64) []string {
	t.Helper()
	evs, _ := readLog(t, s, id, commands, after)
	out := make([]string, len(evs))
	for i, ev := range evs {
		out[i] = strings.TrimSpace(fmt.Sprintf("%d %s %s/%s %s%s", ev.Seq, ev.Type, ev.ParentRunID, ev.RunID, ev.InterruptID, string(ev.Payload)))
	}
	return out
}

func subRun(runID, parent string) model.Entry {
	return model.Entry{Type: model.TypeRunStarted, RunID: runID, ParentRunID: parent}
}

func testSubRunFencingAndBottomUpCascade(t *testing.T, b Backend) {
	ctx := context.Background()
	s := b.open(t, Options{})
	w := newWriter(t, s, "tree")
	publish := func(e model.Entry) (uint64, error) {
		res, err := s.Append(ctx, w.id, e)
		return res.Seq, err
	}
	must := func(entries ...model.Entry) {
		t.Helper()
		for _, e := range entries {
			if _, err := publish(e); err != nil {
				t.Fatalf("append %s %s: %v", e.Type, e.RunID, err)
			}
		}
	}

	if _, err := publish(subRun("a", "root")); !errors.Is(err, hotwindow.ErrNoActiveRun) {
		t.Fatalf("a sub-run needs an active parent, got %v", err)
	}
	must(subRun("root", ""), subRun("a", "root"), subRun("b", "a"), subRun("c", "root"))
	refusals := []struct {
		e   model.Entry
		err error
	}{
		{subRun("x", "gone"), hotwindow.ErrRunMismatch},
		{subRun("b", "c"), hotwindow.ErrActiveRunExists},
		{subRun("root", "a"), hotwindow.ErrActiveRunExists},
		{model.Entry{Type: "delta"}, hotwindow.ErrRunMismatch},
		{model.Entry{Type: "delta", RunID: "x"}, hotwindow.ErrRunMismatch},
	}
	for _, rf := range refusals {
		if _, err := publish(rf.e); !errors.Is(err, rf.err) {
			t.Fatalf("%s run_id=%q parent=%q: want %v, got %v", rf.e.Type, rf.e.RunID, rf.e.ParentRunID, rf.err, err)
		}
	}
	must(model.Entry{Type: "delta", RunID: "b"})
	wantSubs := []model.SubRun{{RunID: "a", ParentRunID: "root", StartSeq: 2}, {RunID: "b", ParentRunID: "a", StartSeq: 3}, {RunID: "c", ParentRunID: "root", StartSeq: 4}}
	if info := metaOf(t, s, w.id); info.ActiveRunID != "root" || info.ActiveRunStartSeq != 1 || info.LatestSeq != 5 || !slices.Equal(info.SubRuns, wantSubs) {
		t.Fatalf("the tree must be listed in start order without touching the root fields: %+v", info)
	}

	if seq, err := publish(model.Entry{Type: model.TypeRunFinished, RunID: "a"}); err != nil || seq != 7 {
		t.Fatalf("ending a sub-run must return its own terminal seq: %d err=%v", seq, err)
	}
	if _, err := publish(model.Entry{Type: "delta", RunID: "b"}); !errors.Is(err, hotwindow.ErrRunMismatch) {
		t.Fatalf("a cascaded sub-run must be fenced, got %v", err)
	}
	must(subRun("d", "c"))
	if info := metaOf(t, s, w.id); info.State != model.StateRunning || len(info.SubRuns) != 2 || info.SubRuns[1].RunID != "d" {
		t.Fatalf("a sub-run's end must leave the root and its siblings running: %+v", info)
	}
	if seq, err := publish(model.Entry{Type: model.TypeRunFinished, RunID: "root"}); err != nil || seq != 11 {
		t.Fatalf("the root's terminal must be the last event of the tree: %d err=%v", seq, err)
	}
	want := []string{
		`6 run_interrupted /b {"reason":"parent_ended"}`,
		`7 run_finished /a`,
		`8 run_started c/d`,
		`9 run_interrupted /d {"reason":"parent_ended"}`,
		`10 run_interrupted /c {"reason":"parent_ended"}`,
		`11 run_finished /root`,
	}
	if got := renderEvents(t, s, w.id, false, 5); !slices.Equal(got, want) {
		t.Fatalf("descendants must end bottom-up before their ancestor:\ngot  %q\nwant %q", got, want)
	}
	if info := metaOf(t, s, w.id); info.State != model.StateCompleted || info.ActiveRunID != "" || info.SubRuns != nil {
		t.Fatalf("the root's end must end the whole tree: %+v", info)
	}

	must(subRun("r2", ""), subRun("e", "r2"), model.Entry{Type: model.TypeRunStarted, RunID: "r3", RunPolicy: model.RunPolicyInterrupt})
	want = []string{
		`14 run_interrupted /e {"reason":"parent_ended"}`,
		`15 run_interrupted /r2 {"reason":"preempted"}`,
		`16 run_started /r3`,
	}
	if got := renderEvents(t, s, w.id, false, 13); !slices.Equal(got, want) {
		t.Fatalf("a preemption must end the old tree in the same commit:\ngot  %q\nwant %q", got, want)
	}
}

func testSubRunsSealIndependently(t *testing.T, b Backend) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	clock := newTestClock(t0)
	s := b.open(t, Options{Clock: clock.Now})
	w := newWriter(t, s, "subseal")
	at := func(d time.Duration, e model.Entry) {
		t.Helper()
		clock.Set(t0.Add(d))
		if _, err := s.Append(ctx, w.id, e); err != nil {
			t.Fatalf("append %s %s: %v", e.Type, e.RunID, err)
		}
	}
	seal := func(d time.Duration) []string {
		t.Helper()
		before := metaOf(t, s, w.id).LatestSeq
		clock.Set(t0.Add(d))
		if err := s.SealExpiredRuns(ctx, 2*time.Minute); err != nil {
			t.Fatalf("SealExpiredRuns: %v", err)
		}
		return renderEvents(t, s, w.id, false, before)
	}

	at(0, subRun("root", ""))
	at(0, subRun("a", "root"))
	at(0, subRun("b", "a"))
	if _, err := s.RenewLease(ctx, w.id, "a", time.Minute); err != nil {
		t.Fatalf("RenewLease(a): %v", err)
	}
	if info := metaOf(t, s, w.id); info.Lease != nil || info.SubRuns[0].Lease == nil || info.SubRuns[1].Lease != nil {
		t.Fatalf("a lease must belong to its own run: %+v", info)
	}
	at(30*time.Second, model.Entry{Type: "delta", RunID: "b"})
	if got := seal(59 * time.Second); len(got) != 0 {
		t.Fatalf("nothing has expired yet: %q", got)
	}
	want := []string{`5 run_interrupted /b {"reason":"parent_ended"}`, `6 run_failed /a {"reason":"worker_lost"}`}
	if got := seal(time.Minute); !slices.Equal(got, want) {
		t.Fatalf("a lost sub-run worker must seal only its subtree:\ngot  %q\nwant %q", got, want)
	}
	if _, err := s.RenewLease(ctx, w.id, "b", time.Minute); !errors.Is(err, hotwindow.ErrRunMismatch) {
		t.Fatalf("a sealed sub-run's worker must be fenced, got %v", err)
	}
	at(100*time.Second, subRun("c", "root"))
	if got := seal(119 * time.Second); len(got) != 0 {
		t.Fatalf("the root has not been idle for 2m yet: %q", got)
	}
	want = []string{`8 run_interrupted /c {"reason":"parent_ended"}`, `9 run_failed /root {"reason":"idle_timeout"}`}
	if got := seal(2 * time.Minute); !slices.Equal(got, want) {
		t.Fatalf("sub-run events must not keep the root alive:\ngot  %q\nwant %q", got, want)
	}
}

func testInterleavedSubRuns(t *testing.T, b Backend) {
	ctx := context.Background()
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	clock := newTestClock(now)
	s := b.open(t, Options{Clock: clock.Now})
	w := newWriter(t, s, "interleaved")
	start := func(id, parent string) {
		t.Helper()
		if _, err := s.Append(ctx, w.id, subRun(id, parent)); err != nil {
			t.Fatalf("start %s: %v", id, err)
		}
	}
	start("root", "")
	start("a", "root")
	start("b", "root")
	start("a1", "a")
	start("live", "root")
	start("b1", "b")
	start("a2", "a1")
	start("live1", "live")
	for _, id := range []string{"root", "live", "live1"} {
		if _, err := s.RenewLease(ctx, w.id, id, time.Hour); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.RenewLease(ctx, w.id, "a", time.Minute); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AppendCommand(ctx, w.id, model.Entry{Type: model.TypeCancel, RunID: "a"}); err != nil {
		t.Fatal(err)
	}
	if got := renderEvents(t, s, w.id, true, 0); !slices.Equal(got, []string{"1 cancel /a", "2 cancel /a1", "3 cancel /a2"}) {
		t.Fatalf("cancel order: %q", got)
	}

	clock.Set(now.Add(time.Minute))
	if err := s.SealExpiredRuns(ctx, time.Minute); err != nil {
		t.Fatal(err)
	}
	want := []string{
		`9 run_interrupted /a2 {"reason":"parent_ended"}`,
		`10 run_interrupted /a1 {"reason":"parent_ended"}`,
		`11 run_failed /a {"reason":"worker_lost"}`,
		`12 run_interrupted /b1 {"reason":"parent_ended"}`,
		`13 run_failed /b {"reason":"idle_timeout"}`,
	}
	if got := renderEvents(t, s, w.id, false, 8); !slices.Equal(got, want) {
		t.Fatalf("simultaneous expiry: got %q, want %q", got, want)
	}
	start("a1", "live")
	if got := runTargets(metaOf(t, s, w.id)); !slices.Equal(got, []string{"root", "live", "live1", "a1"}) {
		t.Fatalf("surviving runs and reused ID: %q", got)
	}
	if _, err := s.Append(ctx, w.id, model.Entry{Type: model.TypeRunFinished, RunID: "live"}); err != nil {
		t.Fatal(err)
	}
	want = []string{
		`15 run_interrupted /a1 {"reason":"parent_ended"}`,
		`16 run_interrupted /live1 {"reason":"parent_ended"}`,
		`17 run_finished /live`,
	}
	if got := renderEvents(t, s, w.id, false, 14); !slices.Equal(got, want) {
		t.Fatalf("surviving branch: got %q, want %q", got, want)
	}
}

func testSubRunCommandRoutingAndCancelCascade(t *testing.T, b Backend) {
	ctx := context.Background()
	s := b.open(t, Options{})
	w := newWriter(t, s, "subcmd")
	for _, e := range []model.Entry{
		subRun("root", ""), subRun("a", "root"), subRun("b", "a"), subRun("c", "root"),
		{Type: model.TypeApprovalRequested, RunID: "root", InterruptID: "call_r"},
		{Type: model.TypeApprovalRequested, RunID: "b", InterruptID: "call_b"},
		{Type: model.TypeApprovalRequested, RunID: "b", InterruptID: "call_b"},
	} {
		if _, err := s.Append(ctx, w.id, e); err != nil {
			t.Fatalf("append %s %s: %v", e.Type, e.RunID, err)
		}
	}
	if _, err := s.Append(ctx, w.id, model.Entry{Type: model.TypeApprovalRequested, RunID: "a", InterruptID: "call_b"}); !errors.Is(err, hotwindow.ErrRunMismatch) {
		t.Fatalf("an interrupt_id pending on another run must be refused, got %v", err)
	}
	if info := metaOf(t, s, w.id); info.State != model.StateWaitingApproval || !slices.Equal(info.PendingInterruptIDs, []string{"call_r", "call_b"}) {
		t.Fatalf("pending gates of every run must be listed once each: %+v", info)
	}
	submit := func(cmdType, runID, interruptID, key string) (model.PublishResult, error) {
		return s.AppendCommand(ctx, w.id, model.Entry{Type: cmdType, RunID: runID, InterruptID: interruptID, IdempotencyKey: key})
	}
	refusals := []struct {
		runID, interruptID string
		err                error
	}{
		{"a", "call_b", hotwindow.ErrApprovalNotPending},
		{"gone", "call_b", hotwindow.ErrRunMismatch},
		{"", "call_x", hotwindow.ErrApprovalNotPending},
	}
	for _, rf := range refusals {
		if _, err := submit(model.TypeApprovalResolved, rf.runID, rf.interruptID, ""); !errors.Is(err, rf.err) {
			t.Fatalf("approval_resolved run_id=%q interrupt_id=%q: want %v, got %v", rf.runID, rf.interruptID, rf.err, err)
		}
	}
	steps := []struct{ cmdType, runID, interruptID, key string }{
		{model.TypeApprovalResolved, "", "call_b", ""},
		{model.TypeSteer, "", "", ""},
		{model.TypeCancel, "a", "", "stop-a"},
		{model.TypeCancel, "a", "", "stop-a"},
		{model.TypeCancel, "", "", ""},
	}
	var seqs []uint64
	for _, st := range steps {
		res, err := submit(st.cmdType, st.runID, st.interruptID, st.key)
		if err != nil {
			t.Fatalf("%s run_id=%q: %v", st.cmdType, st.runID, err)
		}
		seqs = append(seqs, res.Seq)
	}
	want := []string{
		"1 approval_resolved /b call_b", "2 steer /root",
		"3 cancel /a", "4 cancel /b",
		"5 cancel /root", "6 cancel /a", "7 cancel /b", "8 cancel /c",
	}
	if got := renderEvents(t, s, w.id, true, 0); !slices.Equal(seqs, []uint64{1, 2, 3, 3, 5}) || !slices.Equal(got, want) {
		t.Fatalf("commands must route by interrupt_id, default to the root and cascade cancel:\nseqs %v\ngot  %q\nwant %q", seqs, got, want)
	}
	if info := metaOf(t, s, w.id); !slices.Equal(info.PendingInterruptIDs, []string{"call_r"}) || len(info.SubRuns) != 3 {
		t.Fatalf("a resolution must release only its gate and cancel must end no run: %+v", info)
	}
}

func testInterruptPreemptsTheActiveRunInOneCommit(t *testing.T, b Backend) {
	ctx := context.Background()
	s := b.open(t, Options{Retention: hotwindow.Retention{MaxActiveRunBytes: 1000}})
	w := newWriter(t, s, "preempt")
	appendEvent := func(e model.Entry) ([]model.Event, model.SessionMeta, error) {
		before := metaOf(t, s, w.id)
		if _, err := s.Append(ctx, w.id, e); err != nil {
			return nil, before, err
		}
		evs, _ := readLog(t, s, w.id, false, before.LatestSeq)
		return evs, metaOf(t, s, w.id), nil
	}
	start := func(runID string, policy model.RunPolicy, payloadLen int) model.Entry {
		return model.Entry{Type: model.TypeRunStarted, RunID: runID, RunPolicy: policy, Payload: payloadOf(payloadLen)}
	}
	mustAppend := func(e model.Entry) []model.Event {
		t.Helper()
		evs, _, err := appendEvent(e)
		if err != nil {
			t.Fatalf("append %s %s: %v", e.Type, e.RunID, err)
		}
		return evs
	}

	mustAppend(model.Entry{Type: model.TypeRunStarted, RunID: "run_a"})
	mustAppend(model.Entry{Type: "d", RunID: "run_a", Payload: payloadOf(300)})
	mustAppend(model.Entry{Type: model.TypeApprovalRequested, RunID: "run_a", InterruptID: "call_1"})
	if _, err := s.AppendCommand(ctx, w.id, model.Entry{Type: model.TypeSteer, Payload: payloadOf(100)}); err != nil {
		t.Fatalf("steer: %v", err)
	}
	if _, err := s.RenewLease(ctx, w.id, "run_a", time.Minute); err != nil {
		t.Fatalf("RenewLease: %v", err)
	}
	if _, _, err := appendEvent(model.Entry{Type: "d", RunID: "run_a", Payload: payloadOf(300)}); !errors.Is(err, hotwindow.ErrActiveRunQuotaExceeded) {
		t.Fatalf("run_a must be near its quota, got %v", err)
	}

	refusals := []struct {
		entry model.Entry
		err   error
	}{
		{start("run_b", "", 2), hotwindow.ErrActiveRunExists},
		{start("run_b", model.RunPolicyReject, 2), hotwindow.ErrActiveRunExists},
		{start("run_a", model.RunPolicyInterrupt, 2), hotwindow.ErrActiveRunExists},
		{start("run_b", model.RunPolicyInterrupt, 1000), hotwindow.ErrActiveRunQuotaExceeded},
	}
	for i, r := range refusals {
		if _, _, err := appendEvent(r.entry); !errors.Is(err, r.err) {
			t.Fatalf("refusal %d (%s %q): want %v, got %v", i+1, r.entry.RunID, r.entry.RunPolicy, r.err, err)
		}
	}
	if info, _, _ := s.Stream(ctx, w.id); info.LatestSeq != 3 || info.ActiveRunID != "run_a" || info.Lease == nil {
		t.Fatalf("a refused interrupt must change nothing: %+v", info)
	}

	evs, info, err := appendEvent(start("run_b", model.RunPolicyInterrupt, 2))
	if err != nil || len(evs) != 2 {
		t.Fatalf("interrupt: %+v err=%v", evs, err)
	}
	if ended := evs[0]; ended.Seq != 4 || ended.Type != model.TypeRunInterrupted || ended.RunID != "run_a" || string(ended.Payload) != `{"reason":"preempted"}` {
		t.Fatalf("the preempted run must end with run_interrupted: %+v (%s)", ended, ended.Payload)
	}
	if started := evs[1]; started.Seq != 5 || started.Type != model.TypeRunStarted || started.RunID != "run_b" {
		t.Fatalf("the new run must start right after: %+v", started)
	}
	if info.State != model.StateRunning || info.ActiveRunStartSeq != 5 || info.ActiveRunID != "run_b" || len(info.PendingInterruptIDs) != 0 ||
		info.Lease != nil || info.CommandEarliestSeq != 2 || info.CommandLatestSeq != 1 {
		t.Fatalf("the new run must start without the old run's commands, gates or lease: %+v", info)
	}
	mustAppend(model.Entry{Type: "d", RunID: "run_b", Payload: payloadOf(300)})
	if _, _, err := appendEvent(model.Entry{Type: "d", RunID: "run_a"}); !errors.Is(err, hotwindow.ErrRunMismatch) {
		t.Fatalf("the preempted worker must be fenced, got %v", err)
	}
	if got, _ := w.window(); got != "1,2,3,4,5,6" {
		t.Fatalf("window = %s", got)
	}

	mustAppend(model.Entry{Type: model.TypeRunFinished, RunID: "run_b"})
	mustAppend(model.Entry{Type: model.TypeRunStarted})
	if _, _, err := appendEvent(start("run_c", model.RunPolicyInterrupt, 2)); !errors.Is(err, hotwindow.ErrRunNotInterruptible) {
		t.Fatalf("an unfenced run must not be interruptible, got %v", err)
	}
}

func testActiveRunIsNeverEvicted(t *testing.T, b Backend) {
	now := time.Now()
	clock := newTestClock(now)
	s := b.open(t, Options{Clock: clock.Now, Retention: hotwindow.Retention{MaxHistoryBytes: 3 * size("msg", 100), HistoryTTL: time.Minute}})
	w := newWriter(t, s, "pin")

	w.must("msg", 100)
	w.must(model.TypeRunStarted, 100)
	for i := 0; i < 10; i++ {
		w.must("assistant_delta", 100)
	}
	if got, info := w.window(); !strings.HasPrefix(got, "1,2,") || info.ActiveRunStartSeq != 2 || info.State != model.StateRunning {
		t.Fatalf("active run must not push anything out: window=%s info=%+v", got, info)
	}

	clock.Set(now.Add(time.Hour))
	sweep(t, s)
	got, info := w.window()
	if !strings.HasPrefix(got, "2,3,") || info.EarliestSeq != 2 {
		t.Fatalf("expired history must go but the active run must stay: window=%s info=%+v", got, info)
	}
}

func testLatestFinishedRunIsProtected(t *testing.T, b Backend) {
	t0 := time.Date(2026, 11, 24, 10, 0, 0, 0, time.UTC)
	ttl := 15 * time.Minute
	clock := newTestClock(t0)
	s := b.open(t, Options{Clock: clock.Now, Retention: hotwindow.Retention{MaxHistoryBytes: 2 * size("d", 100), HistoryTTL: ttl}})
	w := newWriter(t, s, "last")

	w.must(model.TypeRunStarted, 10)
	for i := 0; i < 5; i++ {
		clock.Set(t0.Add(time.Duration(i) * 5 * time.Minute))
		w.must("d", 100)
	}
	endA := t0.Add(20 * time.Minute)
	clock.Set(endA)
	w.must(model.TypeRunFinished, 10)
	if got, info := w.window(); got != "1,2,3,4,5,6,7" || info.ActiveRunStartSeq != 0 || info.State != model.StateCompleted {
		t.Fatalf("finished run must survive both the byte limit and per-event TTL at its end: window=%s info=%+v", got, info)
	}

	clock.Set(endA.Add(ttl - time.Second))
	sweep(t, s)
	if got, _ := w.window(); got != "1,2,3,4,5,6,7" {
		t.Fatalf("latest run evicted before HistoryTTL after its end: window=%s", got)
	}

	endB := endA.Add(time.Minute)
	clock.Set(endB)
	w.must(model.TypeRunStarted, 10)
	w.must("d", 100)
	w.must(model.TypeRunFinished, 10)
	if got, _ := w.window(); got != "8,9,10" {
		t.Fatalf("previous run must become evictable once a newer run finished: window=%s", got)
	}
	clock.Set(endB.Add(ttl))
	sweep(t, s)
	if got, info := w.window(); got != "" || info.EarliestSeq != 11 || info.LatestSeq != 10 {
		t.Fatalf("latest run must expire HistoryTTL after its end: window=%q info=%+v", got, info)
	}
}

func testActiveRunQuota(t *testing.T, b Backend) {
	s := b.open(t, Options{Retention: hotwindow.Retention{MaxActiveRunBytes: size(model.TypeRunStarted, 10) + 2*size("d", 100)}})
	w := newWriter(t, s, "quota")

	w.must(model.TypeRunStarted, 10)
	w.must("d", 100)
	w.must("d", 100)
	if _, err := w.append("d", 100); !errors.Is(err, hotwindow.ErrActiveRunQuotaExceeded) {
		t.Fatalf("want hotwindow.ErrActiveRunQuotaExceeded, got %v", err)
	}
	if _, info := w.window(); info.LatestSeq != 3 || info.ActiveRunStartSeq != 1 {
		t.Fatalf("rejected append must not change the stream: %+v", info)
	}
	if info := w.must(model.TypeRunFailed, 1000); info.ActiveRunStartSeq != 0 || info.State != model.StateFailed {
		t.Fatalf("terminal event must end the run: %+v", info)
	}
	w.must(model.TypeRunStarted, 10)
	w.must("d", 100)
}

func testHistoryTTLKeepsEpochAndSeq(t *testing.T, b Backend) {
	t0 := time.Date(2026, 11, 24, 10, 0, 0, 0, time.UTC)
	clock := newTestClock(t0)
	s := b.open(t, Options{Epochs: fixedEpochs("ep-ttl"), Clock: clock.Now, Retention: hotwindow.Retention{HistoryTTL: 5 * time.Minute, MetaTTL: time.Hour}})
	w := newWriter(t, s, "ttl")
	w.must("msg", 1)
	clock.Set(t0.Add(4 * time.Minute))
	w.must("msg", 1)

	clock.Set(t0.Add(6 * time.Minute))
	sweep(t, s)
	if got, info := w.window(); got != "2" || info.EarliestSeq != 2 {
		t.Fatalf("expected only seq 2 after TTL, got %s (%+v)", got, info)
	}
	clock.Set(t0.Add(30 * time.Minute))
	sweep(t, s)
	got, info := w.window()
	if got != "" || info.Epoch != "ep-ttl" || info.LatestSeq != 2 || info.EarliestSeq != 3 {
		t.Fatalf("empty window must keep epoch and seq counter: window=%q info=%+v", got, info)
	}
	clock.Set(t0.Add(31 * time.Minute))
	if info := w.must("msg", 1); info.LatestSeq != 3 {
		t.Fatalf("seq must continue at 3, got %d", info.LatestSeq)
	}
}

func testMetaTTLDropsIdleStreamAndRotatesEpoch(t *testing.T, b Backend) {
	ctx := context.Background()
	t0 := time.Date(2026, 11, 24, 10, 0, 0, 0, time.UTC)
	clock := newTestClock(t0)
	s := b.open(t, Options{Epochs: fixedEpochs("ep-1", "ep-2", "ep-3", "ep-4"), Clock: clock.Now, Retention: hotwindow.Retention{MetaTTL: time.Hour}})
	idle := newWriter(t, s, "idle")
	newWriter(t, s, "kept")
	idle.must("msg", 1)

	clock.Set(t0.Add(50 * time.Minute))
	if err := s.Touch(ctx, "kept", "missing", ""); err != nil {
		t.Fatalf("Touch: %v", err)
	}
	clock.Set(t0.Add(61 * time.Minute))
	sweep(t, s)
	if _, ok, _ := s.Stream(ctx, "idle"); ok {
		t.Fatalf("stream idle beyond MetaTTL must be dropped")
	}
	if kept, ok, _ := s.Stream(ctx, "kept"); !ok || kept.Epoch != "ep-2" {
		t.Fatalf("touched stream must survive: ok=%v %+v", ok, kept)
	}
	if list, _ := s.List(ctx); len(list) != 1 || list[0].SessionID != "kept" {
		t.Fatalf("List after sweep: %+v", list)
	}
	info, err := s.EnsureStream(ctx, "idle")
	if err != nil || info.Epoch != "ep-3" || info.LatestSeq != 0 {
		t.Fatalf("recreated stream must start a new epoch at seq 0: %+v err=%v", info, err)
	}
	newWriter(t, s, "another")
	list, err := s.List(ctx)
	if err != nil || len(list) != 3 || list[0].SessionID != "kept" || list[1].SessionID != "another" || list[2].SessionID != "idle" {
		t.Fatalf("List must order by creation time, then ID: %+v err=%v", list, err)
	}
}

func testAppendCopiesPayload(t *testing.T, b Backend) {
	ctx := context.Background()
	s := b.open(t, Options{})
	if _, err := s.EnsureStream(ctx, "copy"); err != nil {
		t.Fatalf("EnsureStream: %v", err)
	}
	payload := json.RawMessage(`{"text":"original"}`)
	if _, err := s.Append(ctx, "copy", model.Entry{Type: model.TypeRunStarted, Payload: payload}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	payload[0] = 'X'
	got, _ := readLog(t, s, "copy", false, 0)
	if string(got[0].Payload) != `{"text":"original"}` {
		t.Fatalf("stored payload mutated via input buffer: %s", got[0].Payload)
	}
	cmdPayload := json.RawMessage(`{"text":"steer"}`)
	if _, err := s.AppendCommand(ctx, "copy", model.Entry{Type: model.TypeSteer, Payload: cmdPayload}); err != nil {
		t.Fatalf("AppendCommand: %v", err)
	}
	cmdPayload[0] = 'Y'
	cmds, _ := readLog(t, s, "copy", true, 0)
	if string(cmds[0].Payload) != `{"text":"steer"}` {
		t.Fatalf("stored command payload mutated via input buffer: %s", cmds[0].Payload)
	}
}

func testConcurrentRace(t *testing.T, b Backend) {
	s := b.open(t, Options{Retention: hotwindow.Retention{MaxHistoryBytes: 2048}})
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		w := newWriter(t, s, fmt.Sprintf("s-%d", i))
		wg.Add(2)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				typ := "d"
				switch j % 20 {
				case 0:
					typ = model.TypeRunStarted
				case 19:
					typ = model.TypeRunFinished
				}
				if _, err := w.append(typ, 20); err != nil {
					t.Errorf("append: %v", err)
					return
				}
			}
		}()
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				win, events, _, err := s.Read(context.Background(), w.id, false, 0, 1<<20, nil)
				if err != nil {
					t.Errorf("Read: %v", err)
					return
				}
				for k := 1; k < len(events); k++ {
					if events[k].Seq != events[k-1].Seq+1 {
						t.Errorf("non-contiguous window: %d then %d", events[k-1].Seq, events[k].Seq)
						return
					}
				}
				if n := len(events); n > 0 && (events[0].Seq != win.EarliestSeq || events[n-1].Seq != win.LatestSeq) {
					t.Errorf("entries/window mismatch: [%d..%d] vs %+v", events[0].Seq, events[n-1].Seq, win)
					return
				}
				if j%10 == 0 {
					_, _ = s.List(context.Background())
					_ = s.Sweep(context.Background())
				}
			}
		}()
	}
	wg.Wait()
}

func testOversizedNewestEventIsKept(t *testing.T, b Backend) {
	s := b.open(t, Options{Retention: hotwindow.Retention{MaxHistoryBytes: size("msg", 100)}})
	w := newWriter(t, s, "big")

	w.must("msg", 1000)
	if got, info := w.window(); got != "1" || info.EarliestSeq != 1 {
		t.Fatalf("the newest event must be kept even when it exceeds MaxHistoryBytes: window=%q info=%+v", got, info)
	}
	w.must("msg", 10)
	if got, _ := w.window(); got != "2" {
		t.Fatalf("an older oversized event must go once a newer one exists: window=%q", got)
	}
}

func testRingBufferWrapAround(t *testing.T, b Backend) {
	s := b.open(t, Options{Retention: hotwindow.Retention{MaxHistoryBytes: 10 * size("msg", 10)}})
	w := newWriter(t, s, "wrap")
	for i := 1; i <= 50; i++ {
		w.must("msg", 10)
	}
	if got, win := w.window(); got != "41,42,43,44,45,46,47,48,49,50" || win.EarliestSeq != 41 || win.LatestSeq != 50 {
		t.Fatalf("wrapped window = %s %+v", got, win)
	}
	_, part, wait, err := s.Read(context.Background(), "wrap", false, 43, 3, nil)
	if err != nil || len(part) != 3 || part[0].Seq != 44 || part[2].Seq != 46 || wait != nil {
		t.Fatalf("Read(after=43, limit=3) = %+v wait=%v err=%v", part, wait, err)
	}
}
