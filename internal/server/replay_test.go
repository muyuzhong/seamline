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

func TestSSELargeReplaySpansReadBatches(t *testing.T) {
	ctx := context.Background()
	brk := broker.New(hotwindow.NewMemoryStorage(), broker.Config{})
	defer func() { _ = brk.Close() }()
	h := NewHandler(brk, Config{KeepaliveInterval: time.Hour})
	for i := 1; i <= 2100; i++ {
		if _, err := brk.Publish(ctx, "large", model.PublishRequest{Type: "d", Payload: json.RawMessage(`{"t":"x"}`)}); err != nil {
			t.Fatalf("Publish %d: %v", i, err)
		}
	}
	assertReplaySeqs(t, h, "/v1/sessions/large/stream", 1, 2100)
}

func TestSSEReplayDrainsWholeFramesWithinOneBatch(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store := hotwindow.NewMemoryStorage()
	brk := broker.New(store, broker.Config{})
	defer func() { _ = brk.Close() }()
	sizes := []int{1, 16 << 10, 16 << 10, 64 << 10, 7}
	for _, n := range sizes {
		req := model.PublishRequest{Type: "msg", Payload: json.RawMessage(`"` + strings.Repeat("x", n) + `"`)}
		if _, err := brk.Publish(ctx, "mixed", req); err != nil {
			t.Fatal(err)
		}
	}
	win, events, _, err := store.Read(ctx, "mixed", false, 0, len(sizes), nil)
	if err != nil {
		t.Fatal(err)
	}
	var want strings.Builder
	fmt.Fprintf(&want, ": connected epoch=%s\n\n", win.Epoch)
	for _, ev := range events {
		fmt.Fprintf(&want, "id: %s:%d\ndata: %s\n\n", win.Epoch, ev.Seq, ev.JSON)
	}
	w := &seqCollector{wantCount: len(sizes), cancel: cancel}
	r := httptest.NewRequest(http.MethodGet, "/v1/sessions/mixed/stream", nil).WithContext(ctx)
	NewHandler(brk, Config{}).ServeHTTP(w, r)
	if w.buf.String() != want.String() || w.writes < 2 || w.flushes != 1 {
		t.Fatalf("got %d bytes in %d writes and %d flushes, want %d bytes in multiple writes and one flush", w.buf.Len(), w.writes, w.flushes, want.Len())
	}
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
	hdr             http.Header
	buf             strings.Builder
	seen            int
	writes, flushes int
	wantCount       int
	cancel          context.CancelFunc
}

func (c *seqCollector) Header() http.Header {
	if c.hdr == nil {
		c.hdr = make(http.Header)
	}
	return c.hdr
}
func (c *seqCollector) Write(p []byte) (int, error) {
	c.writes++
	c.buf.Write(p)
	c.seen += strings.Count(string(p), "\ndata: ")
	if c.seen >= c.wantCount {
		c.cancel()
	}
	return len(p), nil
}
func (c *seqCollector) WriteHeader(int) {}
func (c *seqCollector) Flush()          { c.flushes++ }
