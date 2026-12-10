package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/muyuzhong/seamline/internal/model"
)

type (
	proc struct {
		url  string
		cmd  *exec.Cmd
		out  bytes.Buffer
		done chan struct{}
		err  error
	}
	result struct {
		status int
		reply  model.PublishResult
		code   string
		err    error
	}
)

func TestMain(m *testing.M) {
	if os.Getenv("SEAMLINE_TEST_RUN_MAIN") != "" {
		main()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func spawn(t *testing.T, extra ...string) *proc {
	t.Helper()
	url := os.Getenv("SEAMLINE_TEST_REDIS_URL")
	if url == "" {
		t.Skip("set SEAMLINE_TEST_REDIS_URL to run the multi-process tests against Redis or Valkey")
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve a port: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	args := append([]string{"--addr", addr, "--redis-url", url}, extra...)
	if os.Getenv("SEAMLINE_TEST_REDIS_CLUSTER") != "" {
		args = append(args, "--redis-cluster")
	}
	p := &proc{url: "http://" + addr + "/v1/sessions/", cmd: exec.Command(os.Args[0], args...), done: make(chan struct{})}
	p.cmd.Env = append(os.Environ(), "SEAMLINE_TEST_RUN_MAIN=1")
	p.cmd.Stdout, p.cmd.Stderr = &p.out, &p.out
	if err := p.cmd.Start(); err != nil {
		t.Fatalf("start %s: %v", addr, err)
	}
	go func() {
		p.err = p.cmd.Wait()
		close(p.done)
	}()
	t.Cleanup(func() {
		_ = p.cmd.Process.Kill()
		<-p.done
		if t.Failed() {
			t.Logf("instance %s output:\n%s", addr, p.out.String())
		}
	})
	within(t, 10*time.Second, addr+" ready", func() bool {
		resp, err := http.Get("http://" + addr + "/healthz")
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	})
	return p
}

func (p *proc) exit(t *testing.T) error {
	t.Helper()
	select {
	case <-p.done:
		return p.err
	case <-time.After(10 * time.Second):
		t.Fatal("instance did not exit within 10s")
	}
	return nil
}

func within(t *testing.T, d time.Duration, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(d); !ok(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("%s: not reached within %v", what, d)
		}
	}
}

func send(url, body string) result {
	resp, err := http.Post(url, "application/json", strings.NewReader(body))
	if err != nil {
		return result{err: err}
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(resp.Body)
	r := result{status: resp.StatusCode}
	_ = json.Unmarshal(raw, &r.reply)
	var e struct{ Code string }
	_ = json.Unmarshal(raw, &e)
	r.code = e.Code
	return r
}

func post(t *testing.T, url, body string) model.PublishResult {
	t.Helper()
	r := send(url, body)
	if r.err != nil || r.status/100 != 2 {
		t.Fatalf("POST %s %s: %+v", url, body, r)
	}
	return r.reply
}

func meta(t *testing.T, url string) model.SessionMeta {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	var snap model.SessionSnapshot
	if err := json.NewDecoder(resp.Body).Decode(&snap); err != nil {
		t.Fatalf("decode %s: %v", url, err)
	}
	return snap.Meta
}

func stream(t *testing.T, ctx context.Context, url, lastID string) *bufio.Scanner {
	t.Helper()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	req.Header.Set("Last-Event-ID", lastID)
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s: resp=%v err=%v", url, resp, err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	return bufio.NewScanner(resp.Body)
}

func next(t *testing.T, sc *bufio.Scanner) (string, model.Event) {
	t.Helper()
	var id string
	for sc.Scan() {
		switch line := sc.Text(); {
		case strings.HasPrefix(line, "id: "):
			id = line[4:]
		case strings.HasPrefix(line, "data: "):
			var ev model.Event
			_ = json.Unmarshal([]byte(line[6:]), &ev)
			return id, ev
		}
	}
	t.Fatalf("SSE ended before the next event: %v", sc.Err())
	return "", model.Event{}
}

func TestSIGTERMDrainsAndWithdrawsQueuedCallers(t *testing.T) {
	a, b := spawn(t), spawn(t)
	id := fmt.Sprint("sigterm-", time.Now().UnixNano())
	post(t, a.url+id+"/events", `{"type":"run_started","run_id":"r1"}`)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	onB := stream(t, ctx, b.url+id+"/stream", "")
	lastID, _ := next(t, onB)

	queued := make(chan result, 1)
	go func() {
		queued <- send(b.url+id+"/events", `{"type":"run_started","run_id":"r2","run_policy":"enqueue"}`)
	}()
	within(t, 5*time.Second, "r2 queued", func() bool { return slices.Equal(meta(t, a.url+id).QueuedRunIDs, []string{"r2"}) })
	if err := b.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("SIGTERM: %v", err)
	}
	select {
	case r := <-queued:
		if r.status != http.StatusServiceUnavailable || r.code != "broker_closed" {
			t.Fatalf("queued caller on the draining instance got %+v, want 503 broker_closed", r)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("queued caller was not released within 5s of SIGTERM")
	}
	if m := meta(t, a.url+id); len(m.QueuedRunIDs) != 0 {
		t.Fatalf("withdrawn ticket still queued: %v", m.QueuedRunIDs)
	}
	for onB.Scan() {
	}
	if ctx.Err() != nil {
		t.Fatal("SSE on the draining instance did not end")
	}
	if err := b.exit(t); err != nil {
		t.Fatalf("draining instance exited with %v, want 0", err)
	}

	post(t, a.url+id+"/events", `{"type":"run_finished","run_id":"r1"}`)
	if m := meta(t, a.url+id); m.ActiveRunID != "" || m.LatestSeq != 2 {
		t.Fatalf("withdrawn run must never start: %+v", m)
	}
	if _, ev := next(t, stream(t, ctx, a.url+id+"/stream", lastID)); ev.Seq != 2 || ev.Type != model.TypeRunFinished {
		t.Fatalf("resume after %s on the surviving instance got %+v", lastID, ev)
	}
}

func TestKilledInstanceLeavesNoStuckSession(t *testing.T) {
	a, b := spawn(t, "--run-idle-timeout", "2s"), spawn(t, "--run-idle-timeout", "2s")
	base := fmt.Sprint("kill-", time.Now().UnixNano())
	ids := []string{base + "-orphan", base + "-retry"}
	enqueue := `{"type":"run_started","run_id":"r2","run_policy":"enqueue","idempotency_key":"k"}`
	for _, id := range ids {
		post(t, a.url+id+"/events", `{"type":"run_started","run_id":"r1"}`)
		go send(b.url+id+"/events", enqueue)
		within(t, 5*time.Second, id+" r2 queued", func() bool { return slices.Equal(meta(t, a.url+id).QueuedRunIDs, []string{"r2"}) })
	}
	_ = b.cmd.Process.Kill()
	_ = b.exit(t)
	for _, id := range ids {
		if m := meta(t, a.url+id); !slices.Equal(m.QueuedRunIDs, []string{"r2"}) {
			t.Fatalf("%s: the dead caller's ticket must survive the kill, queued=%v", id, m.QueuedRunIDs)
		}
	}

	retried := make(chan result, 1)
	go func() { retried <- send(a.url+ids[1]+"/events", enqueue) }()
	for _, id := range ids {
		post(t, a.url+id+"/events", `{"type":"run_finished","run_id":"r1"}`)
	}
	select {
	case r := <-retried:
		if r.status/100 != 2 || r.reply.Seq != 3 {
			t.Fatalf("idempotent retry on the surviving instance got %+v, want the hand-off at seq 3", r)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("idempotent retry was not handed off within 5s")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, id := range ids {
		sc := stream(t, ctx, a.url+id+"/stream", "")
		var got []string
		for range 4 {
			_, ev := next(t, sc)
			got = append(got, fmt.Sprint(ev.Seq, " ", ev.Type, " ", ev.RunID, " ", string(ev.Payload)))
		}
		want := []string{"1 run_started r1 ", "2 run_finished r1 ", "3 run_started r2 ", `4 run_failed r2 {"reason":"idle_timeout"}`}
		if !slices.Equal(got, want) {
			t.Fatalf("%s healed as %q, want %q", id, got, want)
		}
		if m := meta(t, a.url+id); m.ActiveRunID != "" || len(m.QueuedRunIDs) != 0 {
			t.Fatalf("%s is still stuck: %+v", id, m)
		}
	}
}
