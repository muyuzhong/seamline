package storagetest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
		if raw.Seq != out[i].Seq {
			t.Fatalf("Read(%s, after=%d) at index %d: raw seq %d, JSON seq %d", id, after, i, raw.Seq, out[i].Seq)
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
	if _, err := w.s.Append(context.Background(), w.id, model.PublishRequest{Type: eventType, Payload: payloadOf(payloadLen)}); err != nil {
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
	return hotwindow.EntrySize(model.PublishRequest{Type: eventType, Payload: payloadOf(payloadLen)})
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
	s := b(Options{Epochs: fixedEpochs("ep-1"), Clock: func() time.Time { return now }})

	if _, err := s.Append(ctx, "a", model.PublishRequest{Type: "msg"}); !errors.Is(err, hotwindow.ErrStreamNotFound) {
		t.Fatalf("append before EnsureStream: want hotwindow.ErrStreamNotFound, got %v", err)
	}
	info, err := s.EnsureStream(ctx, "a")
	if err != nil || info.Epoch != "ep-1" || info.EarliestSeq != 1 || info.LatestSeq != 0 || info.State != model.StateIdle {
		t.Fatalf("new stream: %+v err=%v", info, err)
	}
	for want := uint64(1); want <= 5; want++ {
		res, err := s.Append(ctx, "a", model.PublishRequest{Type: "msg", Payload: json.RawMessage(`{"n":1}`)})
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
	if _, err := s.AppendCommand(ctx, "a", model.PublishRequest{Type: model.TypeSteer}); !errors.Is(err, hotwindow.ErrNoActiveRun) {
		t.Fatalf("want hotwindow.ErrNoActiveRun, got %v", err)
	}
	select {
	case <-wait:
		t.Fatalf("a refused write must not wake readers")
	default:
	}
	if _, err := s.Append(ctx, "a", model.PublishRequest{Type: "msg"}); err != nil {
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
	w := newWriter(t, b(Options{}), "runs")
	for _, typ := range []string{model.TypeRunFinished, model.TypeRunFailed, model.TypeRunInterrupted} {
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
	w := newWriter(t, b(Options{}), "fence")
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
		res, err := w.s.Append(ctx, w.id, model.PublishRequest{Type: st.eventType, RunID: st.runID})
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
	s := b(Options{Retention: hotwindow.Retention{MaxActiveRunBytes: runSize(model.TypeRunStarted, 2) + 2*runSize(model.TypeSteer, 100)}})
	w := newWriter(t, s, "cmd")
	command := func(cmdType, runID string) (model.Event, error) {
		res, err := s.AppendCommand(ctx, w.id, model.PublishRequest{Type: cmdType, RunID: runID, Payload: payloadOf(100)})
		if err != nil {
			return model.Event{}, err
		}
		cmds, _ := readLog(t, s, w.id, true, res.Seq-1)
		return lastOf(cmds), nil
	}

	if _, err := command(model.TypeCancel, ""); !errors.Is(err, hotwindow.ErrNoActiveRun) {
		t.Fatalf("a command needs an active run, got %v", err)
	}
	if _, err := s.Append(ctx, w.id, model.PublishRequest{Type: model.TypeRunStarted, RunID: "run_a", Payload: payloadOf(2)}); err != nil {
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
	if _, err := s.Append(ctx, w.id, model.PublishRequest{Type: "d", RunID: "run_a", Payload: payloadOf(2)}); !errors.Is(err, hotwindow.ErrActiveRunQuotaExceeded) {
		t.Fatalf("pending commands count against the run's events, got %v", err)
	}
	if cmds, win := readLog(t, s, w.id, true, 1); len(cmds) != 2 || cmds[0].Seq != 2 || win.EarliestSeq != 1 || win.LatestSeq != 3 {
		t.Fatalf("commands after 1 = %+v %+v", cmds, win)
	}

	_, err := s.Append(ctx, w.id, model.PublishRequest{Type: model.TypeRunFinished, RunID: "run_a", Payload: payloadOf(2)})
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

func testIdempotencyWindow(t *testing.T, b Backend) {
	const ttl = 150 * time.Millisecond
	start := time.Unix(1, 0)
	clock := newTestClock(start)
	s := b(Options{Clock: clock.Now, Retention: hotwindow.Retention{IdempotencyWindow: ttl}})
	w := newWriter(t, s, "idem")
	meta := w.must(model.TypeRunStarted, 2)
	check := func(elapsed time.Duration, key string, seq uint64, duplicate bool) {
		t.Helper()
		clock.Set(start.Add(elapsed))
		event, err := s.Append(context.Background(), w.id, model.PublishRequest{Type: "delta", IdempotencyKey: key})
		cmd, cmdErr := s.AppendCommand(context.Background(), w.id, model.PublishRequest{Type: model.TypeSteer, IdempotencyKey: key})
		want := model.PublishResult{Epoch: meta.Epoch, Seq: seq, Deduplicated: duplicate}
		if cmdErr != nil || cmd != want {
			t.Fatalf("command at %s: got %+v err=%v, want %+v", elapsed, cmd, cmdErr, want)
		}
		want.Seq++ // The event log also contains run_started.
		if err != nil || event != want {
			t.Fatalf("event at %s: got %+v err=%v, want %+v", elapsed, event, err, want)
		}
	}
	check(0, "a", 1, false)
	check(ttl/2, "b", 2, false)
	check(ttl-time.Millisecond, "a", 1, true)
	check(ttl, "a", 3, false) // The retry must not extend the original window.
	check(ttl+time.Millisecond, "b", 2, true)
	check(ttl+ttl/2, "b", 4, false)
	check(ttl+ttl/2, "a", 3, true)
}

func testLeaseRenewal(t *testing.T, b Backend) {
	ctx := context.Background()
	t0 := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)
	clock := newTestClock(t0)
	s := b(Options{Clock: clock.Now})
	w := newWriter(t, s, "lease")
	renew := func(runID string) (model.Lease, error) {
		return s.RenewLease(ctx, w.id, runID, 30*time.Second)
	}
	publish := func(eventType, runID string) model.SessionMeta {
		t.Helper()
		if _, err := s.Append(ctx, w.id, model.PublishRequest{Type: eventType, RunID: runID}); err != nil {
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
	if _, err := s.Append(ctx, w.id, model.PublishRequest{Type: "note"}); !errors.Is(err, hotwindow.ErrRunMismatch) {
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
	s := b(Options{Clock: clock.Now})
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
	if _, err := s.Append(ctx, leased.id, model.PublishRequest{Type: model.TypeRunStarted, RunID: "run_l"}); err != nil {
		t.Fatalf("run_started: %v", err)
	}
	clock.Set(t0.Add(30 * time.Second))
	idle.must("delta", 2)
	if _, err := s.RenewLease(ctx, leased.id, "run_l", 2*time.Minute); err != nil {
		t.Fatalf("RenewLease: %v", err)
	}
	clock.Set(t0.Add(80 * time.Second))
	if _, err := s.AppendCommand(ctx, idle.id, model.PublishRequest{Type: model.TypeSteer}); err != nil {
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

	// A positive server lease can round down to zero milliseconds.
	if _, err := s.Append(ctx, leased.id, model.PublishRequest{Type: model.TypeRunStarted, RunID: "short"}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.RenewLease(ctx, leased.id, "short", time.Microsecond); err != nil {
		t.Fatal(err)
	}
	seal(time.Hour + time.Millisecond)
	if ev := lastEvent(leased); ev.Type != model.TypeRunFailed || ev.RunID != "short" || string(ev.Payload) != `{"reason":"worker_lost"}` {
		t.Fatalf("a sub-millisecond lease must still expire: %+v (%s)", ev, ev.Payload)
	}
}

func testInterruptPreemptsTheActiveRunInOneCommit(t *testing.T, b Backend) {
	ctx := context.Background()
	s := b(Options{Retention: hotwindow.Retention{MaxActiveRunBytes: 1000}})
	w := newWriter(t, s, "preempt")
	appendEvent := func(e model.PublishRequest) ([]model.Event, model.SessionMeta, error) {
		before := metaOf(t, s, w.id)
		if _, err := s.Append(ctx, w.id, e); err != nil {
			return nil, before, err
		}
		evs, _ := readLog(t, s, w.id, false, before.LatestSeq)
		return evs, metaOf(t, s, w.id), nil
	}
	start := func(runID string, policy model.RunPolicy, payloadLen int) model.PublishRequest {
		return model.PublishRequest{Type: model.TypeRunStarted, RunID: runID, RunPolicy: policy, Payload: payloadOf(payloadLen)}
	}
	mustAppend := func(e model.PublishRequest) []model.Event {
		t.Helper()
		evs, _, err := appendEvent(e)
		if err != nil {
			t.Fatalf("append %s %s: %v", e.Type, e.RunID, err)
		}
		return evs
	}

	mustAppend(model.PublishRequest{Type: model.TypeRunStarted, RunID: "run_a"})
	mustAppend(model.PublishRequest{Type: "d", RunID: "run_a", Payload: payloadOf(300)})
	mustAppend(model.PublishRequest{Type: "progress", RunID: "run_a"})
	if _, err := s.AppendCommand(ctx, w.id, model.PublishRequest{Type: model.TypeSteer, Payload: payloadOf(100)}); err != nil {
		t.Fatalf("steer: %v", err)
	}
	if _, err := s.RenewLease(ctx, w.id, "run_a", time.Minute); err != nil {
		t.Fatalf("RenewLease: %v", err)
	}
	if _, _, err := appendEvent(model.PublishRequest{Type: "d", RunID: "run_a", Payload: payloadOf(300)}); !errors.Is(err, hotwindow.ErrActiveRunQuotaExceeded) {
		t.Fatalf("run_a must be near its quota, got %v", err)
	}

	refusals := []struct {
		entry model.PublishRequest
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

	interrupt := start("run_b", model.RunPolicyInterrupt, 2)
	interrupt.IdempotencyKey = "run_b:1"
	_, _, wake, err := s.Read(ctx, w.id, false, 3, 2, nil)
	if err != nil || wake == nil {
		t.Fatalf("wait for interrupt: wake=%v err=%v", wake, err)
	}
	evs, info, err := appendEvent(interrupt)
	if err != nil || len(evs) != 2 {
		t.Fatalf("interrupt: %+v err=%v", evs, err)
	}
	recv(t, wake, "interrupt must wake the event reader")
	if ended := evs[0]; ended.Seq != 4 || ended.Type != model.TypeRunInterrupted || ended.RunID != "run_a" || string(ended.Payload) != `{"reason":"preempted"}` {
		t.Fatalf("the preempted run must end with run_interrupted: %+v (%s)", ended, ended.Payload)
	}
	if started := evs[1]; started.Seq != 5 || started.Type != model.TypeRunStarted || started.RunID != "run_b" {
		t.Fatalf("the new run must start right after: %+v", started)
	}
	if info.State != model.StateRunning || info.ActiveRunStartSeq != 5 || info.ActiveRunID != "run_b" ||
		info.Lease != nil || info.CommandEarliestSeq != 2 || info.CommandLatestSeq != 1 {
		t.Fatalf("the new run must start without the old run's commands or lease: %+v", info)
	}
	if retry, err := s.Append(ctx, w.id, interrupt); err != nil || !retry.Deduplicated || retry.Seq != 5 {
		t.Fatalf("a retried interrupt must be deduplicated: %+v err=%v", retry, err)
	}
	mustAppend(model.PublishRequest{Type: "d", RunID: "run_b", Payload: payloadOf(300)})
	if _, _, err := appendEvent(model.PublishRequest{Type: "d", RunID: "run_a"}); !errors.Is(err, hotwindow.ErrRunMismatch) {
		t.Fatalf("the preempted worker must be fenced, got %v", err)
	}
	if _, err := s.RenewLease(ctx, w.id, "run_a", time.Minute); !errors.Is(err, hotwindow.ErrRunMismatch) {
		t.Fatalf("the preempted worker's heartbeat must be fenced, got %v", err)
	}
	if got, _ := w.window(); got != "1,2,3,4,5,6" {
		t.Fatalf("window = %s", got)
	}

	mustAppend(model.PublishRequest{Type: model.TypeRunFinished, RunID: "run_b"})
	mustAppend(model.PublishRequest{Type: model.TypeRunStarted})
	if _, _, err := appendEvent(start("run_c", model.RunPolicyInterrupt, 2)); !errors.Is(err, hotwindow.ErrRunNotInterruptible) {
		t.Fatalf("an unfenced run must not be interruptible, got %v", err)
	}
}

func testActiveRunIsNeverEvicted(t *testing.T, b Backend) {
	now := time.Now()
	clock := newTestClock(now)
	s := b(Options{Clock: clock.Now, Retention: hotwindow.Retention{MaxHistoryBytes: 3 * size("msg", 100), HistoryTTL: time.Minute}})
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
	s := b(Options{Clock: clock.Now, Retention: hotwindow.Retention{MaxHistoryBytes: 2 * size("d", 100), HistoryTTL: ttl}})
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
	s := b(Options{Retention: hotwindow.Retention{MaxActiveRunBytes: size(model.TypeRunStarted, 10) + 2*size("d", 100)}})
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
	s := b(Options{Epochs: fixedEpochs("ep-ttl"), Clock: clock.Now, Retention: hotwindow.Retention{HistoryTTL: 5 * time.Minute, MetaTTL: time.Hour}})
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

func testMetaTTLStartsAfterRun(t *testing.T, b Backend) {
	ctx, start := context.Background(), time.Unix(100, 0)
	clock := newTestClock(start)
	s := b(Options{Clock: clock.Now, Retention: hotwindow.Retention{MetaTTL: 5 * time.Second}})
	anon, leased := newWriter(t, s, "anonymous"), newWriter(t, s, "leased")
	anon.must(model.TypeRunStarted, 2)
	if _, err := s.Append(ctx, leased.id, model.PublishRequest{Type: model.TypeRunStarted, RunID: "r"}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.RenewLease(ctx, leased.id, "r", 90*time.Second); err != nil {
		t.Fatal(err)
	}
	clock.Set(start.Add(time.Minute))
	sweep(t, s)
	for _, w := range []*writer{anon, leased} {
		if got, m := w.window(); got != "1" || m.State != model.StateRunning {
			t.Fatalf("MetaTTL truncated active session %s: %s %+v", w.id, got, m)
		}
	}
	clock.Set(start.Add(90 * time.Second))
	if err := s.SealExpiredRuns(ctx, 75*time.Second); err != nil {
		t.Fatal(err)
	}
	clock.Set(start.Add(94 * time.Second))
	sweep(t, s)
	for id, reason := range map[string]string{anon.id: "idle_timeout", leased.id: "worker_lost"} {
		evs, _ := readLog(t, s, id, false, 0)
		if last := lastOf(evs); len(evs) != 2 || last.Type != model.TypeRunFailed || string(last.Payload) != `{"reason":"`+reason+`"}` {
			t.Fatalf("%s must retain its %s event after sealing: %+v", id, reason, evs)
		}
	}
	clock.Set(start.Add(96 * time.Second))
	sweep(t, s)
	if list, err := s.List(ctx); err != nil || len(list) != 0 {
		t.Fatalf("sessions must expire after MetaTTL from sealing: %+v err=%v", list, err)
	}
}

func testMetaTTLDropsIdleStreamAndRotatesEpoch(t *testing.T, b Backend) {
	ctx := context.Background()
	t0 := time.Date(2026, 11, 24, 10, 0, 0, 0, time.UTC)
	clock := newTestClock(t0)
	s := b(Options{Epochs: fixedEpochs("ep-1", "ep-2", "ep-3", "ep-4"), Clock: clock.Now, Retention: hotwindow.Retention{MetaTTL: time.Hour}})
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
	s := b(Options{})
	if _, err := s.EnsureStream(ctx, "copy"); err != nil {
		t.Fatalf("EnsureStream: %v", err)
	}
	payload := json.RawMessage(`{"text":"original"}`)
	if _, err := s.Append(ctx, "copy", model.PublishRequest{Type: model.TypeRunStarted, Payload: payload}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	payload[0] = 'X'
	got, _ := readLog(t, s, "copy", false, 0)
	if string(got[0].Payload) != `{"text":"original"}` {
		t.Fatalf("stored payload mutated via input buffer: %s", got[0].Payload)
	}
	cmdPayload := json.RawMessage(`{"text":"steer"}`)
	if _, err := s.AppendCommand(ctx, "copy", model.PublishRequest{Type: model.TypeSteer, Payload: cmdPayload}); err != nil {
		t.Fatalf("AppendCommand: %v", err)
	}
	cmdPayload[0] = 'Y'
	cmds, _ := readLog(t, s, "copy", true, 0)
	if string(cmds[0].Payload) != `{"text":"steer"}` {
		t.Fatalf("stored command payload mutated via input buffer: %s", cmds[0].Payload)
	}
}

func testConcurrentRace(t *testing.T, b Backend) {
	s := b(Options{Retention: hotwindow.Retention{MaxHistoryBytes: 2048}})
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
	s := b(Options{Retention: hotwindow.Retention{MaxHistoryBytes: size("msg", 100)}})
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
	s := b(Options{Retention: hotwindow.Retention{MaxHistoryBytes: 10 * size("msg", 10)}})
	w := newWriter(t, s, "wrap")
	for i := 1; i <= 50; i++ {
		w.must("msg", 10)
	}
	const wrapped = "41,42,43,44,45,46,47,48,49,50"
	if got, win := w.window(); got != wrapped || win.EarliestSeq != 41 || win.LatestSeq != 50 {
		t.Fatalf("wrapped window = %s %+v", got, win)
	}
	_, part, wait, err := s.Read(context.Background(), "wrap", false, 43, 3, nil)
	if err != nil || len(part) != 3 || part[0].Seq != 44 || part[2].Seq != 46 || wait != nil {
		t.Fatalf("Read(after=43, limit=3) = %+v wait=%v err=%v", part, wait, err)
	}
	// Active events grow the wrapped ring past 16 slots without displacing history.
	w.must(model.TypeRunStarted, 10)
	for range 6 {
		w.must("msg", 10)
	}
	if got, _ := w.window(); got != wrapped+",51,52,53,54,55,56,57" {
		t.Fatalf("window after growing wrapped ring = %s", got)
	}
}
