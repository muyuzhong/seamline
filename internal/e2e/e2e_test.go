package e2e

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/muyuzhong/seamline/internal/broker"
	"github.com/muyuzhong/seamline/internal/hotwindow"
	"github.com/muyuzhong/seamline/internal/model"
	"github.com/muyuzhong/seamline/internal/redisstore"
	"github.com/muyuzhong/seamline/internal/server"
)

var prefixes atomic.Int64

type (
	node struct {
		url string
		srv *httptest.Server
	}
	reply struct {
		Epoch string `json:"epoch"`
		Seq   uint64 `json:"seq"`
		Code  string `json:"code"`
	}
	frame struct {
		id, event, data string
		at              time.Time
	}
	sse struct{ frames chan frame }
)

func redisURL(tb testing.TB) (string, bool) {
	tb.Helper()
	url := os.Getenv("SEAMLINE_TEST_REDIS_URL")
	if url == "" {
		tb.Skip("set SEAMLINE_TEST_REDIS_URL to run the multi-instance tests against Redis or Valkey")
	}
	return url, os.Getenv("SEAMLINE_TEST_REDIS_CLUSTER") != ""
}

func startNodes(tb testing.TB, n int, wrap func(hotwindow.Storage) hotwindow.Storage) []*node {
	tb.Helper()
	url, cluster := redisURL(tb)
	return nodesAt(tb, url, cluster, n, wrap)
}

func nodesAt(tb testing.TB, url string, cluster bool, n int, wrap func(hotwindow.Storage) hotwindow.Storage) []*node {
	tb.Helper()
	prefix := fmt.Sprintf("e2e-%d-%d", time.Now().UnixNano(), prefixes.Add(1))
	nodes := make([]*node, n)
	for i := range nodes {
		s, err := redisstore.Open(url, cluster, redisstore.WithPrefix(prefix))
		if err != nil {
			tb.Fatalf("Open(%s): %v", url, err)
		}
		var store hotwindow.Storage = s
		if wrap != nil {
			store = wrap(s)
		}
		b := broker.New(store, broker.Config{InstanceID: fmt.Sprint("node-", i)})
		srv := httptest.NewServer(server.NewHandler(b, server.Config{KeepaliveInterval: time.Hour}))
		nodes[i] = &node{url: srv.URL + "/v1/sessions/", srv: srv}
		tb.Cleanup(func() {
			_ = b.Close()
			srv.Close()
			_ = s.Close()
		})
	}
	return nodes
}

func send(url, body string) (int, reply, error) {
	resp, err := http.Post(url, "application/json", strings.NewReader(body))
	if err != nil {
		return 0, reply{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	var r reply
	_ = json.NewDecoder(resp.Body).Decode(&r)
	return resp.StatusCode, r, nil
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

func until(d time.Duration, ok func() bool) bool {
	for deadline := time.Now().Add(d); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			return false
		}
	}
	return true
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
	tb.Cleanup(func() { _ = resp.Body.Close() })
	s := &sse{frames: make(chan frame, 4096)}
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
			f.at = time.Now()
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

func (s *sse) render(tb testing.TB, n int) []string {
	tb.Helper()
	out := make([]string, n)
	for i := range out {
		f, ev := s.next(tb)
		out[i] = fmt.Sprint(ev.Seq, " ", f.event, " ", ev.Type, " ", ev.RunID, " ", string(ev.Payload))
	}
	return out
}

func TestNonStickyPublishWithSubRunsAcrossInstances(t *testing.T) {
	nodes := startNodes(t, 3, nil)
	id := "sticky"
	var subs []*sse
	for _, n := range nodes {
		subs = append(subs, subscribe(t, n.url+id+"/stream", ""))
	}
	for i, body := range []string{
		`{"type":"run_started","run_id":"root"}`,
		`{"type":"run_started","run_id":"a","parent_run_id":"root"}`,
		`{"type":"run_started","run_id":"b","parent_run_id":"a"}`,
		`{"type":"delta","run_id":"a","payload":1}`,
		`{"type":"delta","run_id":"b","payload":2}`,
		`{"type":"delta","run_id":"root","payload":3}`,
		`{"type":"run_finished","run_id":"root"}`,
	} {
		post(t, nodes[i%len(nodes)].url+id+"/events", body)
	}
	want := []string{
		"1  run_started root ", "2  run_started a ", "3  run_started b ", "4  delta a 1", "5  delta b 2", "6  delta root 3",
		`7  run_interrupted b {"reason":"parent_ended"}`, `8  run_interrupted a {"reason":"parent_ended"}`, "9  run_finished root ",
	}
	for i, s := range subs {
		if got := s.render(t, len(want)); !slices.Equal(got, want) {
			t.Fatalf("subscriber on node %d saw\n%s\nwant\n%s", i, strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
	}
}

func TestSSEResumesOnAnotherInstance(t *testing.T) {
	nodes := startNodes(t, 2, nil)
	id := "drift"
	first := subscribe(t, nodes[0].url+id+"/stream", "")
	post(t, nodes[1].url+id+"/events", `{"type":"run_started","run_id":"r"}`)
	post(t, nodes[1].url+id+"/events", `{"type":"delta","run_id":"r","payload":1}`)
	first.next(t)
	last, _ := first.next(t)
	nodes[0].srv.CloseClientConnections()
	post(t, nodes[1].url+id+"/events", `{"type":"delta","run_id":"r","payload":2}`)
	moved := subscribe(t, nodes[1].url+id+"/stream", last.id)
	post(t, nodes[0].url+id+"/events", `{"type":"delta","run_id":"r","payload":3}`)
	want := []string{"3  delta r 2", "4  delta r 3"}
	if got := moved.render(t, len(want)); !slices.Equal(got, want) {
		t.Fatalf("resume after %s on another instance saw %q, want %q", last.id, got, want)
	}
}

func TestApprovalCASAndCancelCascadeAcrossInstances(t *testing.T) {
	nodes := startNodes(t, 3, nil)
	id := "control"
	at := func(i int, path string) string { return nodes[i%len(nodes)].url + id + path }
	post(t, at(0, "/events"), `{"type":"run_started","run_id":"root"}`)
	post(t, at(1, "/events"), `{"type":"run_started","run_id":"a","parent_run_id":"root"}`)
	post(t, at(2, "/events"), `{"type":"run_started","run_id":"b","parent_run_id":"a"}`)
	post(t, at(0, "/events"), `{"type":"approval_requested","run_id":"b","interrupt_id":"gate"}`)

	var wg sync.WaitGroup
	var mu sync.Mutex
	statuses := map[string]int{}
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			status, r, err := send(at(i, "/commands"), `{"type":"approval_resolved","interrupt_id":"gate","payload":{"by":`+fmt.Sprint(i)+`}}`)
			mu.Lock()
			defer mu.Unlock()
			statuses[fmt.Sprint(status, " ", r.Code, " ", err)]++
		}()
	}
	wg.Wait()
	if len(statuses) != 2 || statuses["200  <nil>"] != 1 || statuses["409 approval_not_pending <nil>"] != 5 {
		t.Fatalf("six concurrent resolutions across instances must have exactly one winner: %v", statuses)
	}
	runs := []string{"root", "a", "b"}
	workers := make([]*sse, len(runs))
	for i := range workers {
		workers[i] = subscribe(t, at(i, "/commands/stream"), "")
		if _, ev := workers[i].next(t); ev.Seq != 1 || ev.Type != model.TypeApprovalResolved || ev.RunID != "b" {
			t.Fatalf("command stream on node %d opened with %+v, want the approval routed to b", i, ev)
		}
	}
	post(t, at(1, "/commands"), `{"type":"cancel"}`)
	for i, run := range runs {
		var mine []string
		for range runs {
			if _, ev := workers[i].next(t); ev.RunID == run {
				mine = append(mine, ev.Type)
			}
		}
		if !slices.Equal(mine, []string{model.TypeCancel}) {
			t.Fatalf("live worker of %s on node %d got %v, want one cancel", run, i, mine)
		}
	}
	if m := meta(t, at(2, "")); len(m.PendingInterruptIDs) != 0 || len(m.SubRuns) != 2 {
		t.Fatalf("meta after cross-instance control = %+v", m)
	}
}
