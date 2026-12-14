//go:build !race

// sync.Pool drops items at random under -race, so these budgets only hold without it.

package seamline_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/muyuzhong/seamline/internal/broker"
	"github.com/muyuzhong/seamline/internal/hotwindow"
	"github.com/muyuzhong/seamline/internal/model"
	"github.com/muyuzhong/seamline/internal/server"
)

var delta = model.PublishRequest{Type: "assistant_delta", Payload: json.RawMessage(`{"text":"hello world token delta"}`)}

type sink struct {
	hdr    http.Header
	want   int64
	seen   atomic.Int64
	ready  chan struct{}
	once   sync.Once
	cancel context.CancelFunc
}

func newSink(want int64, cancel context.CancelFunc) *sink {
	return &sink{hdr: http.Header{}, want: want, ready: make(chan struct{}), cancel: cancel}
}

func (s *sink) Header() http.Header { return s.hdr }
func (s *sink) WriteHeader(int)     {}
func (s *sink) Flush()              {}
func (s *sink) Write(p []byte) (int, error) {
	if s.seen.Add(int64(bytes.Count(p, []byte("id: ")))) >= s.want {
		s.once.Do(func() {
			close(s.ready)
			if s.cancel != nil {
				s.cancel()
			}
		})
	}
	return len(p), nil
}

func subscribe(t *testing.T, h http.Handler, wg *sync.WaitGroup, session string, want int64) (*sink, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	s := newSink(want, nil)
	wg.Add(1)
	go func() {
		defer wg.Done()
		h.ServeHTTP(s, httptest.NewRequest(http.MethodGet, "/v1/sessions/"+session+"/stream", nil).WithContext(ctx))
	}()
	select {
	case <-s.ready:
	case <-time.After(5 * time.Second):
		t.Fatalf("stream of %s not ready within 5s", session)
	}
	return s, cancel
}

func publish(t *testing.T, brk *broker.Broker, session string, n int, req model.PublishRequest) {
	t.Helper()
	for range n {
		if _, err := brk.Publish(context.Background(), session, req); err != nil {
			t.Fatalf("publish to %s: %v", session, err)
		}
	}
}

func liveHeap() (uint64, int) {
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc, runtime.NumGoroutine()
}

func TestAllocationBudgets(t *testing.T) {
	ctx := context.Background()
	store := hotwindow.NewMemoryStorage()
	brk := broker.New(store, broker.Config{})
	defer func() { _ = brk.Close() }()
	h := server.NewHandler(brk, server.Config{KeepaliveInterval: time.Hour})

	body := []byte(`{"type":"assistant_delta","payload":{"text":"hello world token delta"}}`)
	rd := bytes.NewReader(body)
	post, w := httptest.NewRequest(http.MethodPost, "/v1/sessions/http/events", rd), newSink(1<<62, nil)

	publish(t, brk, "lease", 1, model.PublishRequest{Type: model.TypeRunStarted, RunID: "r"})
	for i := range 1000 {
		publish(t, brk, fmt.Sprint("idle-", i), 1, delta)
	}
	capped := hotwindow.NewMemoryStorage(hotwindow.WithRetention(hotwindow.Retention{MaxHistoryBytes: 64 << 10}))
	if _, err := capped.EnsureStream(ctx, "capped"); err != nil {
		t.Fatal(err)
	}
	for range 1000 {
		if _, err := capped.Append(ctx, "capped", model.Entry{Type: delta.Type, Payload: delta.Payload}); err != nil {
			t.Fatal(err)
		}
	}
	publish(t, brk, "replay", 1000, delta)
	get := httptest.NewRequest(http.MethodGet, "/v1/sessions/replay/stream", nil)

	var wg sync.WaitGroup
	defer wg.Wait()
	sinks := make([]*sink, 100)
	for i := range sinks {
		s, cancel := subscribe(t, h, &wg, "fan", 0)
		sinks[i] = s
		defer cancel()
	}
	var sent int64

	for _, tc := range []struct {
		name   string
		budget float64
		run    func()
	}{
		{"broker publish", 1, func() { _, _ = brk.Publish(ctx, "pub", delta) }},
		{"HTTP publish", 12, func() { rd.Reset(body); h.ServeHTTP(w, post) }},
		{"heartbeat", 0, func() { _, _ = brk.Heartbeat(ctx, "lease", model.HeartbeatRequest{RunID: "r"}) }},
		{"seal tick over 1000 idle sessions", 0, func() { _ = store.SealExpiredRuns(ctx, time.Minute) }},
		{"append at the history byte cap", 1, func() { _, _ = capped.Append(ctx, "capped", model.Entry{Type: delta.Type, Payload: delta.Payload}) }},
		{"SSE replay of 1000 events", 20, func() {
			rctx, cancel := context.WithCancel(ctx)
			h.ServeHTTP(newSink(1000, cancel), get.WithContext(rctx))
		}},
		{"one event to 100 live subscribers", 2, func() {
			_, _ = brk.Publish(ctx, "fan", delta)
			sent++
			for _, s := range sinks {
				for s.seen.Load() < sent {
					runtime.Gosched()
				}
			}
		}},
	} {
		got := testing.AllocsPerRun(200, tc.run)
		if got > tc.budget {
			t.Errorf("%s: %v allocations, budget %v", tc.name, got, tc.budget)
		}
	}
}

func TestMemoryFootprintBudgets(t *testing.T) {
	// Timers and goroutines spread over every P otherwise, and per-P structures keep growing for several waves.
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	const conns = 500
	for _, tc := range []struct {
		name   string
		events int
		budget float64
	}{{"idle SSE connection", 0, 2000}, {"SSE connection idle after replaying 1000 events", 1000, 4550}} {
		t.Run(tc.name, func(t *testing.T) {
			brk := broker.New(hotwindow.NewMemoryStorage(), broker.Config{})
			defer func() { _ = brk.Close() }()
			h := server.NewHandler(brk, server.Config{KeepaliveInterval: time.Hour})
			publish(t, brk, "s", tc.events, delta)
			var wg sync.WaitGroup
			base := runtime.NumGoroutine()
			settle := func() {
				for deadline := time.Now().Add(5 * time.Second); runtime.NumGoroutine() > base; time.Sleep(10 * time.Millisecond) {
					if time.Now().After(deadline) {
						t.Fatalf("%s: %d goroutines left after closing every connection", tc.name, runtime.NumGoroutine()-base)
					}
				}
			}
			cancels := make([]context.CancelFunc, conns)
			wave := func() {
				for i := range cancels {
					_, cancels[i] = subscribe(t, h, &wg, "s", int64(tc.events))
				}
			}
			closeAll := func() {
				for _, cancel := range cancels {
					cancel()
				}
				wg.Wait()
				settle()
			}
			// The first wave allocates the runtime's goroutine descriptors, which later waves reuse.
			wave()
			closeAll()
			heap0, g0 := liveHeap()
			wave()
			heap1, g1 := liveHeap()
			closeAll()
			per := float64(int64(heap1)-int64(heap0)) / conns
			if per > tc.budget {
				t.Errorf("%s: %.0f heap bytes per connection, budget %.0f", tc.name, per, tc.budget)
			}
			if g1-g0 != conns {
				t.Errorf("%s: %d goroutines for %d connections, want only the one serving each", tc.name, g1-g0, conns)
			}
		})
	}
	t.Run("idle session with 10 events", func(t *testing.T) {
		brk := broker.New(hotwindow.NewMemoryStorage(), broker.Config{})
		defer func() { _ = brk.Close() }()
		const sessions = 10000
		heap0, _ := liveHeap()
		for i := range sessions {
			publish(t, brk, fmt.Sprint("idle-", i), 10, delta)
		}
		heap1, _ := liveHeap()
		per := float64(int64(heap1)-int64(heap0)) / sessions
		if budget := 3950.0; per > budget {
			t.Errorf("%.0f heap bytes per idle session, budget %.0f", per, budget)
		}
	})
}
