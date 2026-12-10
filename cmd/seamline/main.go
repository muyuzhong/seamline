package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/muyuzhong/seamline/internal/broker"
	"github.com/muyuzhong/seamline/internal/hotwindow"
	"github.com/muyuzhong/seamline/internal/redisstore"
	"github.com/muyuzhong/seamline/internal/server"
)

func main() {
	var (
		addr, redisURL string
		redisCluster   bool
		ret            hotwindow.Retention
		bCfg           broker.Config
		sCfg           server.Config
	)
	flag.StringVar(&addr, "addr", ":8080", "HTTP listen address")
	flag.DurationVar(&sCfg.KeepaliveInterval, "keepalive", server.DefaultKeepaliveInterval, "SSE keepalive comment interval")
	flag.IntVar(&bCfg.MaxEventBytes, "max-event-bytes", broker.DefaultMaxEventBytes, "maximum payload bytes of one published event")
	flag.DurationVar(&bCfg.ActiveRunIdleTimeout, "run-idle-timeout", broker.DefaultActiveRunIdleTimeout, "end an active run with run_failed after this long without events")
	flag.DurationVar(&bCfg.LeaseTTL, "lease-ttl", broker.DefaultLeaseTTL, "default worker lease TTL of a heartbeat, capped at --run-idle-timeout")
	flag.DurationVar(&ret.HistoryTTL, "history-ttl", hotwindow.DefaultHistoryTTL, "evict finished-run history older than this")
	flag.Int64Var(&ret.MaxHistoryBytes, "max-history-bytes", hotwindow.DefaultMaxHistoryBytes, "per-session byte limit of finished-run history")
	flag.Int64Var(&ret.MaxActiveRunBytes, "max-active-run-bytes", hotwindow.DefaultMaxActiveRunBytes, "per-session byte limit of the active run")
	flag.DurationVar(&ret.MetaTTL, "meta-ttl", hotwindow.DefaultMetaTTL, "drop a session stream (and its epoch) after this long idle")
	flag.StringVar(&redisURL, "redis-url", "", "share sessions across instances through Redis or Valkey at this URL (empty: in-process memory)")
	flag.BoolVar(&redisCluster, "redis-cluster", false, "treat --redis-url as a Redis Cluster seed")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	store, err := openStorage(redisURL, redisCluster, ret)
	if err != nil {
		logger.Error("open storage", "error", err)
		os.Exit(1)
	}
	brk := broker.New(store, bCfg)
	httpSrv := newHTTPServer(addr, server.NewHandler(brk, sCfg))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		logger.Info("seamline server listening", "addr", addr, "instance_id", brk.InstanceID())
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server failed", "error", err)
			_ = brk.Close()
			os.Exit(1)
		}
	}()
	<-ctx.Done()
	if err := shutdownServer(brk, httpSrv, 5*time.Second); err != nil {
		logger.Error("graceful http shutdown error", "error", err)
	}
	if c, ok := store.(io.Closer); ok {
		_ = c.Close()
	}
}

func openStorage(redisURL string, cluster bool, ret hotwindow.Retention) (hotwindow.Storage, error) {
	if redisURL == "" {
		return hotwindow.NewMemoryStorage(hotwindow.WithRetention(ret)), nil
	}
	return redisstore.Open(redisURL, cluster, redisstore.WithRetention(ret))
}

func newHTTPServer(addr string, handler http.Handler) *http.Server {
	return &http.Server{Addr: addr, Handler: handler, ReadHeaderTimeout: 10 * time.Second}
}

func shutdownServer(brk *broker.Broker, srv *http.Server, timeout time.Duration) error {
	shutdownCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	_ = brk.Close()
	return srv.Shutdown(shutdownCtx)
}
