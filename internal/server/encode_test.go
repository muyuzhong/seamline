package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/muyuzhong/seamline/internal/broker"
	"github.com/muyuzhong/seamline/internal/hotwindow"
	"github.com/muyuzhong/seamline/internal/model"
)

func TestFastSSEEventEncodingMatchesStdlibJSON(t *testing.T) {
	jst := time.FixedZone("JST", 9*3600)
	base := time.Date(2026, 12, 6, 9, 50, 29, 0, time.UTC)

	events := []model.Event{
		{Seq: 1, Epoch: "9f8e7d6c5b4a", Type: "assistant_delta", Payload: json.RawMessage(`{"text":"hello world"}`), CreatedAt: base},
		{Seq: 2, Epoch: "9f8e7d6c5b4a", Type: "assistant_delta", RunID: "run_1", InterruptID: "call_1", Payload: json.RawMessage(`{"text":"quote \" and slash \\ end"}`), CreatedAt: base.Add(5 * time.Nanosecond)},
		{Seq: 3, Epoch: "9f8e7d6c5b4a", Type: "html<>&\"type", RunID: "run<1>", InterruptID: "id&2", Payload: json.RawMessage(`{"html":"<b>a & b</b>"}`), CreatedAt: base.Add(120 * time.Millisecond)},
		{Seq: 4, Epoch: "9f8e7d6c5b4a", Type: "pretty", Payload: json.RawMessage("{\n  \"b\": [1, 2],\n  \"a\": \"中文\u2028\u2029\"\n}"), CreatedAt: base.Add(999999999 * time.Nanosecond)},
		{Seq: 5, Epoch: "9f8e7d6c5b4a", Type: "empty_payload", CreatedAt: base.Add(time.Second).In(jst)},
		{Seq: 6, Epoch: strings.Repeat("a", 50), Type: "long_epoch", Payload: json.RawMessage(`null`), CreatedAt: base.Add(2 * time.Second)},
	}

	for _, ev := range events {
		rec := httptest.NewRecorder()
		w, err := newSSEWriter(rec)
		if err != nil {
			t.Fatalf("newSSEWriter: %v", err)
		}
		w.openHeaders(ev.Epoch)
		w.buf = w.buf[:0]
		got := string(w.appendEventTo(nil, &ev))
		w.release()

		raw, err := json.Marshal(ev)
		if err != nil {
			t.Fatalf("json.Marshal: %v", err)
		}
		want := "id: " + ev.Cursor().String() + "\ndata: " + string(raw) + "\n\n"
		if got != want {
			t.Fatalf("seq %d mismatch:\ngot:  %q\nwant: %q", ev.Seq, got, want)
		}
	}
}

func TestSSEReplayCacheEvictionAndLargeFallback(t *testing.T) {
	ctx := context.Background()
	store := hotwindow.NewMemoryStorage(hotwindow.WithRetention(hotwindow.Retention{
		MaxHistoryBytes: 2 << 20,
	}))
	brk := broker.New(store, broker.Config{})
	defer func() { _ = brk.Close() }()
	h := NewHandler(brk, Config{KeepaliveInterval: time.Hour})

	// 1. Fill cache with 10 events, replay twice (cache fill + cache hit), then append 5 more (incremental tail).
	for i := 1; i <= 10; i++ {
		if _, err := brk.Publish(ctx, "cached", model.PublishRequest{Type: "msg", Payload: json.RawMessage(fmt.Sprintf(`{"n":%d}`, i))}); err != nil {
			t.Fatalf("Publish %d: %v", i, err)
		}
	}
	assertReplaySeqs(t, h, "/v1/sessions/cached/stream", 1, 10)
	assertReplaySeqs(t, h, "/v1/sessions/cached/stream", 1, 10)

	for i := 11; i <= 15; i++ {
		if _, err := brk.Publish(ctx, "cached", model.PublishRequest{Type: "msg", Payload: json.RawMessage(fmt.Sprintf(`{"n":%d}`, i))}); err != nil {
			t.Fatalf("Publish %d: %v", i, err)
		}
	}
	assertReplaySeqs(t, h, "/v1/sessions/cached/stream", 1, 15)

	// 2. Large replay (> 2048 events) exercises the chunked fallback path.
	for i := 1; i <= 2100; i++ {
		if _, err := brk.Publish(ctx, "large", model.PublishRequest{Type: "d", Payload: json.RawMessage(`{"t":"x"}`)}); err != nil {
			t.Fatalf("Publish large %d: %v", i, err)
		}
	}
	assertReplaySeqs(t, h, "/v1/sessions/large/stream", 1, 2100)
}

func assertReplaySeqs(t *testing.T, h http.Handler, path string, wantFirst, wantLast int) {
	t.Helper()
	rctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := httptest.NewRequest(http.MethodGet, path, nil).WithContext(rctx)
	w := &seqCollector{wantCount: wantLast - wantFirst + 1, cancel: cancel}
	h.ServeHTTP(w, r)

	lines := strings.Split(w.buf.String(), "\n")
	var seqs []uint64
	for _, line := range lines {
		if strings.HasPrefix(line, "data: {") {
			var ev model.Event
			if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &ev); err != nil {
				t.Fatalf("decode %q: %v", line, err)
			}
			seqs = append(seqs, ev.Seq)
		}
	}
	if len(seqs) != wantLast-wantFirst+1 || seqs[0] != uint64(wantFirst) || seqs[len(seqs)-1] != uint64(wantLast) {
		t.Fatalf("%s: got %d seqs [%v..%v], want [%d..%d]", path, len(seqs), firstOrZero(seqs), lastOrZero(seqs), wantFirst, wantLast)
	}
}

func firstOrZero(s []uint64) uint64 {
	if len(s) == 0 {
		return 0
	}
	return s[0]
}

func lastOrZero(s []uint64) uint64 {
	if len(s) == 0 {
		return 0
	}
	return s[len(s)-1]
}

type seqCollector struct {
	hdr       http.Header
	buf       strings.Builder
	seen      int
	wantCount int
	cancel    context.CancelFunc
}

func (c *seqCollector) Header() http.Header {
	if c.hdr == nil {
		c.hdr = make(http.Header)
	}
	return c.hdr
}
func (c *seqCollector) Write(p []byte) (int, error) {
	c.buf.Write(p)
	c.seen += strings.Count(string(p), "\ndata: ")
	if c.seen >= c.wantCount {
		c.cancel()
	}
	return len(p), nil
}
func (c *seqCollector) WriteHeader(int) {}
func (c *seqCollector) Flush()          {}
