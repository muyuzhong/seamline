package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/muyuzhong/seamline/internal/model"
)

type proc struct {
	url  string
	cmd  *exec.Cmd
	out  bytes.Buffer
	done chan struct{}
	err  error
}

func TestMain(m *testing.M) {
	if os.Getenv("SEAMLINE_TEST_RUN_MAIN") != "" {
		main()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func spawn(t *testing.T) *proc {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve a port: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	p := &proc{url: "http://" + addr + "/v1/sessions/", cmd: exec.Command(os.Args[0], "--addr", addr), done: make(chan struct{})}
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

func post(t *testing.T, url, body string) model.PublishResult {
	t.Helper()
	resp, err := http.Post(url, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var r model.PublishResult
	if err := json.NewDecoder(resp.Body).Decode(&r); err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("POST %s %s: status=%d err=%v", url, body, resp.StatusCode, err)
	}
	return r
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

func TestSIGTERMDrainsAndRestartResetsCursor(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("os.Process.Signal does not support SIGTERM on Windows")
	}
	p := spawn(t)
	const id = "restart"
	first := post(t, p.url+id+"/events", `{"type":"run_started","run_id":"r1"}`)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	sc := stream(t, ctx, p.url+id+"/stream", "")
	lastID, _ := next(t, sc)
	if lastID != first.Cursor().String() {
		t.Fatalf("got cursor %q, want %s", lastID, first.Cursor().String())
	}

	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	for sc.Scan() {
	}
	if ctx.Err() != nil || sc.Err() != nil {
		t.Fatalf("SSE did not drain cleanly: context=%v scanner=%v", ctx.Err(), sc.Err())
	}
	if err := p.exit(t); err != nil {
		t.Fatalf("shutdown: %v", err)
	}

	fresh := spawn(t)
	second := post(t, fresh.url+id+"/events", `{"type":"run_started","run_id":"r2"}`)
	if second.Seq != 1 || second.Epoch == first.Epoch {
		t.Fatalf("unexpected cursor after restart: first=%+v second=%+v", first, second)
	}
	sc = stream(t, ctx, fresh.url+id+"/stream", lastID)
	for sc.Scan() {
		if line := sc.Text(); line != "" && !strings.HasPrefix(line, ":") {
			break
		}
	}
	if sc.Text() != "event: cursor_reset" || !sc.Scan() {
		t.Fatalf("expected cursor_reset after restart, got %q (%v)", sc.Text(), sc.Err())
	}
	var reset model.CursorReset
	if err := json.Unmarshal([]byte(strings.TrimPrefix(sc.Text(), "data: ")), &reset); err != nil ||
		reset.Reason != model.ResetEpochMismatch || reset.RequestedEpoch != first.Epoch || reset.CurrentEpoch != second.Epoch {
		t.Fatalf("invalid cursor reset: %s (%v)", sc.Text(), err)
	}
	if cursor, ev := next(t, sc); cursor != second.Cursor().String() || ev.RunID != "r2" {
		t.Fatalf("unexpected replay after reset: %s %+v", cursor, ev)
	}
}

func TestLostWorkerIsSealed(t *testing.T) {
	p := spawn(t)
	const id = "lost-worker"
	const start = `{"type":"run_started","run_id":"r","idempotency_key":"r:1"}`
	first := post(t, p.url+id+"/events", start)
	post(t, p.url+id+"/heartbeat", `{"run_id":"r","lease_ttl_ms":500}`)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, ev := next(t, stream(t, ctx, p.url+id+"/stream", first.Cursor().String()))
	if ev.Seq != 2 || ev.Type != model.TypeRunFailed || ev.RunID != "r" || string(ev.Payload) != `{"reason":"worker_lost"}` {
		t.Fatalf("expected worker_lost after lease expiry, got %+v", ev)
	}
	if r := post(t, p.url+id+"/events", `{"type":"run_started","run_id":"next"}`); r.Seq != 3 {
		t.Fatalf("session did not admit the next run: %+v", r)
	}
}
