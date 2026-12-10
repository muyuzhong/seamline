package broker

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/muyuzhong/seamline/internal/hotwindow"
	"github.com/muyuzhong/seamline/internal/model"
)

func TestPublishAssignsSeqAndFansOutOpaquePayload(t *testing.T) {
	ctx := context.Background()
	store := hotwindow.NewMemoryStorage(hotwindow.WithEpochSource(fixedEpochs("ep-1")))
	b := New(store, Config{})
	closeBroker(t, b)
	if len(b.InstanceID()) != 12 {
		t.Fatalf("expected a 12-char random instance id, got %q", b.InstanceID())
	}

	sub, err := subscribe(ctx, b, "opaque", model.Cursor{})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer sub.Close()

	payloads := []struct{ in, want string }{
		{`{"b": [1, {"c": "x"}],   "a": 1}`, `{"b": [1, {"c": "x"}],   "a": 1}`},
		{`"half a JSON argument: {\"query\": \"sea"`, `"half a JSON argument: {\"query\": \"sea"`},
		{"{\n  \"a\": 1\n}", `{"a":1}`},
		{"", ""},
	}
	for i, p := range payloads {
		res := mustPublish(t, b, "opaque", ev(fmt.Sprintf("type-%d", i), p.in))
		if res.Epoch != "ep-1" || res.Seq != uint64(i+1) || res.Deduplicated {
			t.Fatalf("publish %d: %+v", i, res)
		}
	}
	for i, p := range payloads {
		got := recvEvent(t, sub)
		if got.Seq != uint64(i+1) || got.Epoch != "ep-1" || got.Type != fmt.Sprintf("type-%d", i) || string(got.Payload) != p.want {
			t.Fatalf("event %d delivered as %+v (payload %q), want %q: bytes verbatim unless a line break forces compaction", i, got, got.Payload, p.want)
		}
	}
	stored, err := readLog(ctx, store, "opaque", false, 0)
	if err != nil || len(stored) != len(payloads) || string(stored[0].Payload) != payloads[0].want {
		t.Fatalf("stored events: %+v err=%v", stored, err)
	}
}

func TestPublishValidation(t *testing.T) {
	ctx := context.Background()
	b := New(hotwindow.NewMemoryStorage(), Config{MaxEventBytes: 64})
	closeBroker(t, b)

	cases := []struct {
		name string
		sid  string
		req  model.PublishRequest
		want error
	}{
		{"empty session", "", ev("x", ""), ErrInvalidInput},
		{"empty type", "s", ev("", `{}`), ErrInvalidInput},
		{"invalid JSON", "s", ev("x", `{broken`), ErrInvalidInput},
		{"too large", "s", ev("x", `"`+strings.Repeat("x", 63)+`"`), ErrEventTooLarge},
	}
	for _, tc := range cases {
		if _, err := b.Publish(ctx, tc.sid, tc.req); !errors.Is(err, tc.want) {
			t.Fatalf("%s: want %v, got %v", tc.name, tc.want, err)
		}
	}
	if _, err := subscribe(ctx, b, "", model.Cursor{}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("Subscribe with empty session: want ErrInvalidInput, got %v", err)
	}
	if res := mustPublish(t, b, "s", ev("x", `"`+strings.Repeat("x", 62)+`"`)); res.Seq != 1 {
		t.Fatalf("a payload of exactly MaxEventBytes must be accepted: %+v", res)
	}
}

func TestAppendFailureLeavesNoTrace(t *testing.T) {
	ctx := context.Background()
	st := &flakyStore{MemoryStorage: hotwindow.NewMemoryStorage()}
	b := New(st, Config{})
	closeBroker(t, b)

	sub, err := subscribe(ctx, b, "s", model.Cursor{})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer sub.Close()

	mustPublish(t, b, "s", ev(model.TypeRunStarted, ""))
	st.failNextAppend.Store(true)
	if _, err := b.Publish(ctx, "s", ev(model.TypeRunFinished, "")); !errors.Is(err, errInjectedStorage) {
		t.Fatalf("want injected failure, got %v", err)
	}

	if meta := mustInspect(t, b, "s"); meta.LatestSeq != 1 || meta.State != model.StateRunning || meta.ActiveRunStartSeq != 1 {
		t.Fatalf("failed append changed the session: %+v", meta)
	}
	if res := mustPublish(t, b, "s", ev(model.TypeRunFinished, "")); res.Seq != 2 {
		t.Fatalf("retry must take the seq the failed append did not consume: %+v", res)
	}
	for _, want := range []uint64{1, 2} {
		if got := recvEvent(t, sub); got.Seq != want {
			t.Fatalf("subscriber got seq %d, want %d", got.Seq, want)
		}
	}
	if meta := mustInspect(t, b, "s"); meta.State != model.StateCompleted || meta.ActiveRunStartSeq != 0 {
		t.Fatalf("retried run_finished must end the run: %+v", meta)
	}
}

type subscriberClient struct {
	epoch string
	seq   uint64
	texts map[uint64]string
}

func (c *subscriberClient) apply(t *testing.T, d delivery) {
	t.Helper()
	if d.reset != nil {
		t.Errorf("unexpected cursor reset %+v", d.reset)
		return
	}
	if d.event.Seq != c.seq+1 {
		t.Errorf("got seq %d after %d (gap or duplicate)", d.event.Seq, c.seq)
		return
	}
	c.epoch, c.seq = d.event.Epoch, d.event.Seq
	c.texts[d.event.Seq] = string(d.event.Payload)
}

func Test50ConcurrentSubscribersZeroGapZeroDuplicate(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	b := New(hotwindow.NewMemoryStorage(), Config{})
	closeBroker(t, b)
	const sid = "concurrent-50"

	var want []string
	for r := 0; r < 2; r++ {
		want = append(want, `{"run":"`+fmt.Sprint(r)+`"}`)
		for i := 0; i < 150; i++ {
			want = append(want, textPayload(fmt.Sprintf("r%d-%03d ", r, i)))
		}
		want = append(want, `{"done":true}`)
	}
	total := uint64(len(want))

	var ready, done sync.WaitGroup
	for i := 0; i < 50; i++ {
		if i < 10 {
			ready.Add(1)
		}
		done.Add(1)
		go func(idx int) {
			defer done.Done()
			c := runConcurrentSubscriber(ctx, t, b, sid, idx, total, &ready)
			for seq := uint64(1); c != nil && seq <= total; seq++ {
				if c.texts[seq] != want[seq-1] {
					t.Errorf("sub %d seq %d payload %q, want %q", idx, seq, c.texts[seq], want[seq-1])
					return
				}
			}
		}(i)
	}
	ready.Wait()

	for i, p := range want {
		typ := "assistant_delta"
		switch {
		case strings.HasPrefix(p, `{"run"`):
			typ = model.TypeRunStarted
		case strings.HasPrefix(p, `{"done"`):
			typ = model.TypeRunFinished
		}
		mustPublish(t, b, sid, ev(typ, p))
		if i%5 == 0 {
			time.Sleep(time.Millisecond)
		}
	}
	done.Wait()
}

func runConcurrentSubscriber(ctx context.Context, t *testing.T, b *Broker, sid string, idx int, total uint64, ready *sync.WaitGroup) *subscriberClient {
	rng := rand.New(rand.NewSource(int64(1000 + idx)))
	c := &subscriberClient{texts: make(map[uint64]string)}
	if idx >= 10 {
		time.Sleep(time.Duration(rng.Intn(40)) * time.Millisecond)
	}
	drops := 0
	if idx >= 30 {
		drops = 2
	}
	for c.seq < total {
		sub, err := subscribe(ctx, b, sid, model.Cursor{Epoch: c.epoch, Seq: c.seq})
		if idx < 10 && c.seq == 0 {
			ready.Done()
		}
		if err != nil {
			t.Errorf("sub %d Subscribe: %v", idx, err)
			return nil
		}
		dropAfter := rng.Intn(60) + 10
		for n := 0; c.seq < total; n++ {
			d, ok := sub.next(ctx)
			if !ok {
				t.Errorf("sub %d ended at seq %d (err=%v)", idx, c.seq, sub.err)
				sub.Close()
				return nil
			}
			c.apply(t, d)
			if drops > 0 && n >= dropAfter {
				drops--
				break
			}
		}
		sub.Close()
	}
	return c
}

func TestSlowSubscriberIsNeverEvicted(t *testing.T) {
	ctx := context.Background()
	b := New(hotwindow.NewMemoryStorage(), Config{})
	closeBroker(t, b)

	slow, err := subscribe(ctx, b, "slow", model.Cursor{})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer slow.Close()
	const burst = 1000
	for i := 1; i <= burst; i++ {
		mustPublish(t, b, "slow", ev("assistant_delta", textPayload(fmt.Sprint(i))))
	}
	for want := uint64(1); want <= burst; want++ {
		if got := recvEvent(t, slow); got.Seq != want {
			t.Fatalf("slow subscriber got seq %d, want %d", got.Seq, want)
		}
	}
}

func TestStreamBehindRetainedHistoryEndsWithInsufficientState(t *testing.T) {
	ctx := context.Background()
	size := int64(len(textPayload("x")) + len("msg") + 64)
	b := New(hotwindow.NewMemoryStorage(hotwindow.WithRetention(hotwindow.Retention{MaxHistoryBytes: 2 * size})), Config{})
	closeBroker(t, b)

	sub, err := subscribe(ctx, b, "behind", model.Cursor{})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer sub.Close()
	for i := 0; i < 5; i++ {
		mustPublish(t, b, "behind", ev("msg", textPayload("x")))
	}
	if d, ok := sub.next(ctx); ok || !errors.Is(sub.err, ErrInsufficientState) {
		t.Fatalf("a cursor behind the retained history must end the stream: got %+v err=%v", d, sub.err)
	}
}

func TestIdleSessionEvictionAndTransparentReload(t *testing.T) {
	ctx := context.Background()
	b := New(hotwindow.NewMemoryStorage(), Config{IdleSessionTTL: 25 * time.Millisecond, SweepInterval: 8 * time.Millisecond})
	closeBroker(t, b)

	mustPublish(t, b, "idle", ev("msg", textPayload("first")))
	mustPublish(t, b, "idle", ev("msg", textPayload("second")))
	busy, err := subscribe(ctx, b, "busy", model.Cursor{})
	if err != nil {
		t.Fatalf("Subscribe busy: %v", err)
	}
	defer busy.Close()

	waitFor(t, "idle actor eviction", func() bool { return b.activeActorCount() == 1 })

	sessions, err := b.ListSessions(ctx)
	if err != nil || len(sessions) != 2 {
		t.Fatalf("evicted sessions must still be listed: %+v err=%v", sessions, err)
	}
	if meta := mustInspect(t, b, "idle"); meta.LatestSeq != 2 || meta.State != model.StateIdle {
		t.Fatalf("Inspect after eviction: %+v", meta)
	}
	if res := mustPublish(t, b, "idle", ev("msg", textPayload("third"))); res.Seq != 3 {
		t.Fatalf("seq must continue after reload: %+v", res)
	}
	sub, err := subscribe(ctx, b, "idle", model.Cursor{})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer sub.Close()
	var got []string
	for len(got) < 3 {
		got = append(got, payloadText(t, recvEvent(t, sub)))
	}
	if strings.Join(got, ",") != "first,second,third" {
		t.Fatalf("replay after reload: %v", got)
	}
}

func TestCreateSessionInspectAndClose(t *testing.T) {
	ctx := context.Background()
	b := New(hotwindow.NewMemoryStorage(), Config{SweepInterval: 20 * time.Millisecond})

	auto, err := b.CreateSession(ctx, "")
	if err != nil || auto.SessionID == "" || auto.Epoch == "" || auto.State != model.StateIdle {
		t.Fatalf("CreateSession auto ID: %+v err=%v", auto, err)
	}
	if meta, err := b.CreateSession(ctx, "explicit-1"); err != nil || meta.SessionID != "explicit-1" || meta.EarliestSeq != 1 {
		t.Fatalf("CreateSession explicit: %+v err=%v", meta, err)
	}
	if _, ok, err := b.Inspect(ctx, "does-not-exist"); err != nil || ok {
		t.Fatalf("unknown session: ok=%v err=%v", ok, err)
	}

	var open []*Stream
	for i := 0; i < 20; i++ {
		st, err := b.OpenStream(ctx, "explicit-1", model.Cursor{})
		if err != nil {
			t.Fatalf("OpenStream %d: %v", i, err)
		}
		defer st.Close()
		if i%3 == 2 {
			open = append(open, st)
		} else {
			st.Close()
		}
	}
	if snap, _, _ := b.Inspect(ctx, "explicit-1"); snap.SubscriberCount != len(open) {
		t.Fatalf("Inspect must count open streams: got %d, want %d", snap.SubscriberCount, len(open))
	}

	closed := make(chan error, 1)
	go func() { closed <- b.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("Close must return once the sweeper exited")
	}
	if err := b.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	for _, st := range open {
		select {
		case <-st.Done():
		case <-time.After(2 * time.Second):
			t.Fatalf("Close must wake every open stream")
		}
		if _, _, _, err := st.Next(ctx); !errors.Is(err, ErrBrokerClosed) {
			t.Fatalf("want ErrBrokerClosed, got %v", err)
		}
	}
	if _, err := b.Publish(ctx, "explicit-1", ev("x", "")); !errors.Is(err, ErrBrokerClosed) {
		t.Fatalf("Publish after Close: %v", err)
	}
	if _, err := subscribe(ctx, b, "explicit-1", model.Cursor{}); !errors.Is(err, ErrBrokerClosed) {
		t.Fatalf("Subscribe after Close: %v", err)
	}
}

func TestSlowStorageOnSessionADoesNotBlockOtherSessions(t *testing.T) {
	ctx := context.Background()
	st := &flakyStore{
		MemoryStorage: hotwindow.NewMemoryStorage(),
		slowSessionID: "slow-A",
		enteredAppend: make(chan struct{}, 1),
		releaseAppend: make(chan struct{}),
	}
	b := New(st, Config{IdleSessionTTL: 15 * time.Millisecond, SweepInterval: 5 * time.Millisecond})
	closeBroker(t, b)

	mustPublish(t, b, "idle-C", ev("msg", ""))
	slowDone := make(chan error, 1)
	go func() {
		_, err := b.Publish(ctx, "slow-A", ev("msg", ""))
		slowDone <- err
	}()
	select {
	case <-st.enteredAppend:
	case <-time.After(2 * time.Second):
		t.Fatalf("slow-A did not enter Append")
	}

	inspectA := make(chan struct{})
	go func() {
		_, _, _ = b.Inspect(ctx, "slow-A")
		close(inspectA)
	}()
	listDone := make(chan error, 1)
	go func() {
		_, err := b.ListSessions(ctx)
		listDone <- err
	}()
	time.Sleep(10 * time.Millisecond)

	fast := make(chan error, 1)
	go func() {
		if _, err := b.Publish(ctx, "fast-B", ev("msg", "")); err != nil {
			fast <- err
			return
		}
		sub, err := subscribe(ctx, b, "fast-B", model.Cursor{})
		if err != nil {
			fast <- err
			return
		}
		d, ok := sub.next(ctx)
		sub.Close()
		if !ok || d.event.Seq != 1 {
			fast <- fmt.Errorf("unexpected fast-B delivery %+v (err=%v)", d, sub.err)
			return
		}
		fast <- nil
	}()
	select {
	case err := <-fast:
		if err != nil {
			close(st.releaseAppend)
			t.Fatalf("fast-B failed while slow-A blocked: %v", err)
		}
	case <-time.After(500 * time.Millisecond):
		close(st.releaseAppend)
		t.Fatalf("fast-B was blocked by slow-A's storage I/O")
	}

	evicted := false
	for deadline := time.Now().Add(500 * time.Millisecond); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if b.activeActorCount() == 1 {
			evicted = true
			break
		}
	}
	close(st.releaseAppend)
	if !evicted {
		t.Fatalf("sweeper must evict idle-C and fast-B while slow-A is blocked; active=%d", b.activeActorCount())
	}
	if err := <-slowDone; err != nil {
		t.Fatalf("slow-A Publish: %v", err)
	}
	<-inspectA
	if err := <-listDone; err != nil {
		t.Fatalf("ListSessions: %v", err)
	}
}

func TestCommandSubscriberPreventsIdleEviction(t *testing.T) {
	ctx := context.Background()
	b := New(hotwindow.NewMemoryStorage(), Config{IdleSessionTTL: 20 * time.Millisecond, SweepInterval: 5 * time.Millisecond})
	closeBroker(t, b)

	cmdSub, err := subscribeCommands(ctx, b, "cmd-only", model.Cursor{})
	if err != nil {
		t.Fatalf("SubscribeCommands: %v", err)
	}
	mustPublish(t, b, "idle", ev("msg", ""))
	waitFor(t, "idle actor evicted while command subscriber stays", func() bool { return b.activeActorCount() == 1 })
	time.Sleep(50 * time.Millisecond)
	if b.activeActorCount() != 1 {
		t.Fatalf("actor with command subscriber must not be evicted")
	}
	cmdSub.Close()
	waitFor(t, "actor evicted after command subscriber leaves", func() bool { return b.activeActorCount() == 0 })
}

func TestStorageIsAuthoritativeForReads(t *testing.T) {
	ctx := context.Background()
	store := hotwindow.NewMemoryStorage()
	b := New(store, Config{})
	closeBroker(t, b)

	mustPublish(t, b, "auth", ev("msg", ""))
	if _, _, err := store.Append(ctx, "auth", model.Entry{Type: "external"}); err != nil {
		t.Fatalf("direct store.Append: %v", err)
	}
	if meta := mustInspect(t, b, "auth"); meta.LatestSeq != 2 {
		t.Fatalf("Inspect must read storage directly, got LatestSeq=%d", meta.LatestSeq)
	}
	sessions, err := b.ListSessions(ctx)
	if err != nil || len(sessions) != 1 || sessions[0].Meta.LatestSeq != 2 {
		t.Fatalf("ListSessions must read storage directly: %+v err=%v", sessions, err)
	}
}

func TestEventAndCommandIdempotencyNamespacesIsolated(t *testing.T) {
	b := New(hotwindow.NewMemoryStorage(), Config{})
	closeBroker(t, b)

	start := ev(model.TypeRunStarted, "")
	start.IdempotencyKey = "shared-key"
	evRes := mustPublish(t, b, "ns", start)
	cmd := command(model.TypeSteer, "", "shared-key")
	cmdRes := mustSubmit(t, b, "ns", cmd)
	if evRes.Seq != 1 || evRes.Deduplicated || cmdRes.Seq != 1 || cmdRes.Deduplicated {
		t.Fatalf("event and command idempotency namespaces must not collide: ev=%+v cmd=%+v", evRes, cmdRes)
	}
}
