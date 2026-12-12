package server_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/muyuzhong/seamline/internal/broker"
	"github.com/muyuzhong/seamline/internal/hotwindow"
	"github.com/muyuzhong/seamline/internal/model"
	"github.com/muyuzhong/seamline/internal/server"
)

func BenchmarkPublishSingleSession(b *testing.B) {
	store := hotwindow.NewMemoryStorage()
	brk := broker.New(store, broker.Config{})
	defer func() { _ = brk.Close() }()
	ctx := context.Background()
	req := model.PublishRequest{Type: "assistant_delta", Payload: json.RawMessage(`{"text":"hello world"}`)}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := brk.Publish(ctx, "s1", req); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPublishParallel32Sessions(b *testing.B) {
	store := hotwindow.NewMemoryStorage()
	brk := broker.New(store, broker.Config{})
	defer func() { _ = brk.Close() }()
	ctx := context.Background()
	req := model.PublishRequest{Type: "assistant_delta", Payload: json.RawMessage(`{"text":"hello world"}`)}
	var idGen atomic.Uint64
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		sid := fmt.Sprintf("sess-%d", idGen.Add(1))
		for pb.Next() {
			if _, err := brk.Publish(ctx, sid, req); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func BenchmarkHotwindowAppendEvict(b *testing.B) {
	store := hotwindow.NewMemoryStorage(hotwindow.WithRetention(hotwindow.Retention{
		MaxHistoryBytes: 64 << 10,
	}))
	ctx := context.Background()
	if _, err := store.EnsureStream(ctx, "evict"); err != nil {
		b.Fatal(err)
	}
	entry := model.Entry{Type: "assistant_delta", Payload: json.RawMessage(`{"text":"some streaming token chunk payload here"}`)}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := store.Append(ctx, "evict", entry); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSSELiveFanout(b *testing.B) {
	for _, n := range []int{1, 10, 100, 1000} {
		b.Run(fmt.Sprintf("subs=%d", n), func(b *testing.B) {
			brk := broker.New(hotwindow.NewMemoryStorage(), broker.Config{})
			defer func() { _ = brk.Close() }()
			h := server.NewHandler(brk, server.Config{KeepaliveInterval: time.Hour})
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			recs := make([]*fanRecorder, n)
			var wg sync.WaitGroup
			for i := range recs {
				rec := &fanRecorder{connected: make(chan struct{})}
				recs[i] = rec
				rctx, rcancel := context.WithCancel(ctx)
				defer rcancel()
				r := httptest.NewRequest(http.MethodGet, "/v1/sessions/fan/stream", nil).WithContext(rctx)
				wg.Add(1)
				go func() { defer wg.Done(); h.ServeHTTP(rec, r) }()
				<-rec.connected
			}
			req := model.PublishRequest{Type: "assistant_delta", Payload: json.RawMessage(`{"text":"hello world token delta"}`)}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := brk.Publish(context.Background(), "fan", req); err != nil {
					b.Fatal(err)
				}
				if (i+1)%32 == 0 || i == b.N-1 {
					for _, rec := range recs {
						for rec.seen.Load() < int64(i+1) {
							runtime.Gosched()
						}
					}
				}
			}
			b.StopTimer()
			cancel()
			wg.Wait()
		})
	}
}

func BenchmarkSSEReplay1000Events(b *testing.B) {
	benchmarkSSEReplay(b, 1000, json.RawMessage(`{"text":"hello world token delta"}`))
}

func BenchmarkSSEReplayLargePayloads(b *testing.B) {
	benchmarkSSEReplay(b, 64, json.RawMessage(`"`+strings.Repeat("x", 64<<10)+`"`))
}

func benchmarkSSEReplay(b *testing.B, count int, payload json.RawMessage) {
	store := hotwindow.NewMemoryStorage()
	brk := broker.New(store, broker.Config{})
	defer func() { _ = brk.Close() }()
	ctx := context.Background()
	req := model.PublishRequest{Type: "assistant_delta", Payload: payload}
	for range count {
		if _, err := brk.Publish(ctx, "replay-s", req); err != nil {
			b.Fatal(err)
		}
	}
	h := server.NewHandler(brk, server.Config{KeepaliveInterval: time.Hour})
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rctx, cancel := context.WithCancel(ctx)
		r := httptest.NewRequest(http.MethodGet, "/v1/sessions/replay-s/stream", nil).WithContext(rctx)
		w := &eventCountRecorder{wantEvents: count, cancel: cancel}
		h.ServeHTTP(w, r)
		cancel()
	}
}

func BenchmarkSSEReplay1000EventsTCP(b *testing.B) {
	store := hotwindow.NewMemoryStorage()
	brk := broker.New(store, broker.Config{})
	defer func() { _ = brk.Close() }()
	ctx := context.Background()
	req := model.PublishRequest{Type: "assistant_delta", Payload: json.RawMessage(`{"text":"hello world token delta"}`)}
	for i := 0; i < 1000; i++ {
		if _, err := brk.Publish(ctx, "replay-tcp", req); err != nil {
			b.Fatal(err)
		}
	}
	ts := httptest.NewServer(server.NewHandler(brk, server.Config{KeepaliveInterval: time.Hour}))
	defer ts.Close()
	client := ts.Client()
	url := ts.URL + "/v1/sessions/replay-tcp/stream"
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rctx, cancel := context.WithCancel(ctx)
		httpReq, _ := http.NewRequestWithContext(rctx, http.MethodGet, url, nil)
		resp, err := client.Do(httpReq)
		if err != nil {
			cancel()
			b.Fatal(err)
		}
		sc := bufio.NewScanner(resp.Body)
		seen := 0
		for sc.Scan() {
			if strings.HasPrefix(sc.Text(), "id:") {
				seen++
				if seen == 1000 {
					cancel()
					break
				}
			}
		}
		_ = resp.Body.Close()
		cancel()
		if seen != 1000 {
			b.Fatalf("expected 1000 events, got %d", seen)
		}
	}
}

func BenchmarkHTTPPublish(b *testing.B) {
	store := hotwindow.NewMemoryStorage()
	brk := broker.New(store, broker.Config{})
	defer func() { _ = brk.Close() }()
	ts := httptest.NewServer(server.NewHandler(brk, server.Config{}))
	defer ts.Close()
	client := ts.Client()
	body := []byte(`{"type":"assistant_delta","payload":{"text":"hello world"}}`)
	url := ts.URL + "/v1/sessions/http-s1/events"
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		resp, err := client.Post(url, "application/json", bytes.NewReader(body))
		if err != nil {
			b.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}
}

func BenchmarkHTTPPublishParallel32Sessions(b *testing.B) {
	store := hotwindow.NewMemoryStorage()
	brk := broker.New(store, broker.Config{})
	defer func() { _ = brk.Close() }()
	ts := httptest.NewServer(server.NewHandler(brk, server.Config{}))
	defer ts.Close()
	tr := &http.Transport{MaxIdleConnsPerHost: 64, MaxConnsPerHost: 64}
	client := &http.Client{Transport: tr}
	defer tr.CloseIdleConnections()
	body := []byte(`{"type":"assistant_delta","payload":{"text":"hello world"}}`)
	var idGen atomic.Uint64
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		url := fmt.Sprintf("%s/v1/sessions/http-p-%d/events", ts.URL, idGen.Add(1))
		for pb.Next() {
			resp, err := client.Post(url, "application/json", bytes.NewReader(body))
			if err != nil {
				b.Error(err)
				return
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
	})
}

type fanRecorder struct {
	hdr       http.Header
	seen      atomic.Int64
	connected chan struct{}
	once      sync.Once
}

func (c *fanRecorder) Header() http.Header {
	if c.hdr == nil {
		c.hdr = make(http.Header)
	}
	return c.hdr
}
func (c *fanRecorder) Write(p []byte) (int, error) {
	c.once.Do(func() { close(c.connected) })
	c.seen.Add(int64(bytes.Count(p, []byte("id: "))))
	return len(p), nil
}
func (c *fanRecorder) WriteHeader(int) {}
func (c *fanRecorder) Flush()          {}

type eventCountRecorder struct {
	hdr        http.Header
	wantEvents int
	seen       int
	cancel     context.CancelFunc
}

func (c *eventCountRecorder) Header() http.Header {
	if c.hdr == nil {
		c.hdr = make(http.Header)
	}
	return c.hdr
}
func (c *eventCountRecorder) Write(p []byte) (int, error) {
	c.seen += bytes.Count(p, []byte("id: "))
	if c.seen >= c.wantEvents {
		c.cancel()
	}
	return len(p), nil
}
func (c *eventCountRecorder) WriteHeader(int) {}
func (c *eventCountRecorder) Flush()          {}
