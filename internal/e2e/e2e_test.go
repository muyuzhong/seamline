package e2e

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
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

type (
	reply struct {
		model.PublishResult
		Code string `json:"code"`
	}
	frame struct {
		id, event, data string
	}
	sse struct {
		frames chan frame
		close  func()
	}
)

func sessionURL(t *testing.T, id string) string {
	t.Helper()
	b := broker.New(hotwindow.NewMemoryStorage(), broker.Config{})
	srv := httptest.NewServer(server.NewHandler(b, server.Config{KeepaliveInterval: time.Hour}))
	t.Cleanup(func() {
		b.Close()
		srv.Close()
	})
	return srv.URL + "/v1/sessions/" + id
}

func send(url, body string) (int, reply, error) {
	resp, err := http.Post(url, "application/json", strings.NewReader(body))
	if err != nil {
		return 0, reply{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	var r reply
	err = json.NewDecoder(resp.Body).Decode(&r)
	return resp.StatusCode, r, err
}

func post(tb testing.TB, url, body string) reply {
	tb.Helper()
	status, r, err := send(url, body)
	if err != nil || status/100 != 2 {
		tb.Fatalf("POST %s %s: status=%d reply=%+v err=%v", url, body, status, r, err)
	}
	return r
}

func meta(tb testing.TB, url string) model.SessionMeta {
	tb.Helper()
	resp, err := http.Get(url)
	if err != nil {
		tb.Fatalf("GET %s: %v", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	var snap model.SessionSnapshot
	if err := json.NewDecoder(resp.Body).Decode(&snap); err != nil {
		tb.Fatalf("decode %s: %v", url, err)
	}
	return snap.Meta
}

func subscribe(tb testing.TB, url, lastID string) *sse {
	tb.Helper()
	req, _ := http.NewRequest(http.MethodGet, url, nil)
	if lastID != "" {
		req.Header.Set("Last-Event-ID", lastID)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		tb.Fatalf("GET %s: resp=%v err=%v", url, resp, err)
	}
	closeStream := func() { _ = resp.Body.Close() }
	tb.Cleanup(closeStream)
	s := &sse{frames: make(chan frame, 8), close: closeStream}
	go func() {
		defer close(s.frames)
		scan(resp.Body, func(f frame) { s.frames <- f })
	}()
	return s
}

func scan(r io.Reader, emit func(frame)) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64<<10), 1<<20)
	var f frame
	for sc.Scan() {
		line := sc.Text()
		switch {
		case line == "" && f.data != "":
			emit(f)
			f = frame{}
		case strings.HasPrefix(line, "id: "):
			f.id = line[4:]
		case strings.HasPrefix(line, "event: "):
			f.event = line[7:]
		case strings.HasPrefix(line, "data: "):
			f.data = line[6:]
		}
	}
}

func (s *sse) next(tb testing.TB) (frame, model.Event) {
	tb.Helper()
	select {
	case f, ok := <-s.frames:
		if !ok {
			tb.Fatal("SSE stream ended")
		}
		var ev model.Event
		_ = json.Unmarshal([]byte(f.data), &ev)
		return f, ev
	case <-time.After(5 * time.Second):
		tb.Fatal("no SSE frame within 5s")
	}
	return frame{}, model.Event{}
}

func TestConcurrentPublishRetry(t *testing.T) {
	url := sessionURL(t, "retry")
	var clients [3]*sse
	for i := range clients {
		clients[i] = subscribe(t, url+"/stream", "")
	}
	start := post(t, url+"/events", `{"type":"run_started","run_id":"r"}`)
	var wg sync.WaitGroup
	var committed atomic.Int32
	for range clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			status, r, err := send(url+"/events", `{"type":"delta","run_id":"r","payload":42,"idempotency_key":"retry"}`)
			if err != nil || status != 200 || r.Seq != 2 || r.Epoch != start.Epoch {
				t.Errorf("concurrent retry: status=%d reply=%+v err=%v", status, r, err)
			} else if !r.Deduplicated {
				committed.Add(1)
			}
		}()
	}
	wg.Wait()
	if committed.Load() != 1 {
		t.Fatalf("a single retry key committed %d times", committed.Load())
	}
	post(t, url+"/events", `{"type":"run_finished","run_id":"r"}`)
	for i, client := range clients {
		for j, typ := range []string{"run_started", "delta", "run_finished"} {
			f, ev := client.next(t)
			if f.event != "" || ev.Type != typ || ev.Seq != uint64(j+1) || ev.Epoch != start.Epoch || ev.RunID != "r" || (j == 1 && string(ev.Payload) != "42") {
				t.Fatalf("subscriber %d expected %s at %d, got %+v", i, typ, j+1, f)
			}
		}
	}
}

func TestResumableRun(t *testing.T) {
	url := sessionURL(t, "resume")
	client := subscribe(t, url+"/stream", "")
	start := post(t, url+"/events", `{"type":"run_started","run_id":"r"}`)
	wantFrame := func(s *sse, seq uint64, typ, payload string) string {
		t.Helper()
		f, ev := s.next(t)
		id := fmt.Sprintf("%s:%d", start.Epoch, seq)
		if f.event != "" || f.id != id || ev.Cursor().String() != id || ev.RunID != "r" || ev.Type != typ || string(ev.Payload) != payload {
			t.Fatalf("want %s %s %s for r, got %+v", id, typ, payload, f)
		}
		return id
	}
	wantFrame(client, 1, "run_started", "")
	post(t, url+"/events", `{"type":"delta","run_id":"r","payload":1}`)
	last := wantFrame(client, 2, "delta", "1")
	client.close()

	const chunk = `{"type":"delta","run_id":"r","payload":2,"idempotency_key":"x"}`
	ack := post(t, url+"/events", chunk)
	if retry := post(t, url+"/events", chunk); !retry.Deduplicated || retry.Cursor() != ack.Cursor() || ack.Seq != 3 {
		t.Fatalf("retry allocated a new event: first=%+v retry=%+v", ack, retry)
	}
	client = subscribe(t, url+"/stream", last)
	wantFrame(client, 3, "delta", "2")
	post(t, url+"/heartbeat", `{"run_id":"r"}`)
	post(t, url+"/events", `{"type":"delta","run_id":"r","payload":3}`)
	wantFrame(client, 4, "delta", "3")

	post(t, url+"/commands", `{"type":"steer","payload":{"text":"go"},"idempotency_key":"x"}`)
	worker := subscribe(t, url+"/commands/stream", "")
	cmdID := wantFrame(worker, 1, "steer", `{"text":"go"}`)
	const cancel = `{"type":"cancel","run_id":"r","idempotency_key":"stop"}`
	post(t, url+"/commands", cancel)
	wantFrame(worker, 2, "cancel", "")
	worker.close()
	wantFrame(subscribe(t, url+"/commands/stream", cmdID), 2, "cancel", "")
	if m := meta(t, url); m.ActiveRunID != "r" || m.Lease == nil || m.LatestSeq != 4 {
		t.Fatalf("cancel must leave the worker in control of its run: %+v", m)
	}
	post(t, url+"/events", `{"type":"run_interrupted","run_id":"r"}`)
	wantFrame(client, 5, "run_interrupted", "")

	post(t, url+"/events", `{"type":"run_started","run_id":"next"}`)
	if retry := post(t, url+"/commands", cancel); !retry.Deduplicated || retry.Seq != 2 || retry.Epoch != start.Epoch {
		t.Fatalf("retry of a previous run's cancel lost its receipt: %+v", retry)
	}
	if status, r, err := send(url+"/events", `{"type":"delta","run_id":"r"}`); err != nil || status != 409 || r.Code != "run_mismatch" {
		t.Fatalf("stale worker: status=%d reply=%+v err=%v", status, r, err)
	}
	if m := meta(t, url); m.LatestSeq != 6 || m.ActiveRunID != "next" || m.Lease != nil || m.CommandEarliestSeq != 3 || m.CommandLatestSeq != 2 {
		t.Fatalf("new run inherited stale state: %+v", m)
	}
}
