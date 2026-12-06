package main

import (
	"bufio"
	"errors"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/muyuzhong/seamline/internal/broker"
	"github.com/muyuzhong/seamline/internal/hotwindow"
	"github.com/muyuzhong/seamline/internal/server"
)

func TestHTTPServerLeavesWriteTimeoutUnset(t *testing.T) {
	srv := newHTTPServer(":0", http.NewServeMux())
	if srv.WriteTimeout != 0 {
		t.Fatalf("WriteTimeout must stay 0 for SSE and enqueued run_started calls, got %v", srv.WriteTimeout)
	}
	if srv.ReadHeaderTimeout <= 0 {
		t.Fatalf("ReadHeaderTimeout must be positive, got %v", srv.ReadHeaderTimeout)
	}
}

func TestShutdownClosesBrokerBeforeHTTPServer(t *testing.T) {
	brk := broker.New(hotwindow.NewMemoryStorage(), broker.Config{})
	srv := newHTTPServer("127.0.0.1:0", server.NewHandler(brk, server.Config{KeepaliveInterval: time.Hour}))
	ln, err := net.Listen("tcp", srv.Addr)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	served := make(chan error, 1)
	go func() { served <- srv.Serve(ln) }()

	resp, err := http.Get("http://" + ln.Addr().String() + "/v1/sessions/shut/stream")
	if err != nil {
		t.Fatalf("open SSE stream: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	line, err := bufio.NewReader(resp.Body).ReadString('\n')
	if err != nil || !strings.HasPrefix(line, ": connected ") {
		t.Fatalf("expected connected comment, got %q err=%v", line, err)
	}

	start := time.Now()
	if err := shutdownServer(brk, srv, 2*time.Second); err != nil {
		t.Fatalf("shutdownServer with open SSE stream failed: %v", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("shutdown took %v; broker must close before HTTP server so SSE streams exit promptly", elapsed)
	}
	if err := <-served; err != nil && !errors.Is(err, http.ErrServerClosed) {
		t.Fatalf("Serve returned unexpected error: %v", err)
	}
}
