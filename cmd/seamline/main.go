package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/muyuzhong/seamline/internal/broker"
	"github.com/muyuzhong/seamline/internal/hotwindow"
	"github.com/muyuzhong/seamline/internal/server"
)

const (
	readHeaderTimeout = 10 * time.Second
	shutdownTimeout   = 5 * time.Second
)

func main() {
	var (
		addr      = flag.String("addr", ":8080", "HTTP listen address")
		subBuffer = flag.Int("sub-buffer", broker.DefaultSubscriberBufferSize, "per-subscriber live event channel buffer size")
		idleTTL   = flag.Duration("idle-ttl", broker.DefaultIdleSessionTTL, "idle session actor eviction TTL")
		keepalive = flag.Duration("keepalive", server.DefaultKeepaliveInterval, "SSE keepalive comment interval")

		maxEventBytes  = flag.Int("max-event-bytes", broker.DefaultMaxEventBytes, "maximum payload bytes of one published event")
		runIdleTimeout = flag.Duration("run-idle-timeout", broker.DefaultActiveRunIdleTimeout, "end an active run with run_failed after this long without events")
		leaseTTL       = flag.Duration("lease-ttl", broker.DefaultLeaseTTL, "default worker lease TTL of a heartbeat, capped at --run-idle-timeout")
		historyTTL     = flag.Duration("history-ttl", hotwindow.DefaultHistoryTTL, "evict finished-run history older than this")
		maxHistory     = flag.Int64("max-history-bytes", hotwindow.DefaultMaxHistoryBytes, "per-session byte limit of finished-run history")
		maxActiveRun   = flag.Int64("max-active-run-bytes", hotwindow.DefaultMaxActiveRunBytes, "per-session byte limit of the active run")
		metaTTL        = flag.Duration("meta-ttl", hotwindow.DefaultMetaTTL, "drop a session stream (and its epoch) after this long idle")
	)
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))

	store := hotwindow.NewMemoryStorage(hotwindow.WithRetention(hotwindow.Retention{
		HistoryTTL:        *historyTTL,
		MaxHistoryBytes:   *maxHistory,
		MaxActiveRunBytes: *maxActiveRun,
		MetaTTL:           *metaTTL,
	}))
	brk := broker.New(store, broker.Config{
		SubscriberBufferSize: *subBuffer,
		IdleSessionTTL:       *idleTTL,
		MaxEventBytes:        *maxEventBytes,
		ActiveRunIdleTimeout: *runIdleTimeout,
		LeaseTTL:             *leaseTTL,
	})

	httpHandler := server.NewHandler(brk, server.Config{
		KeepaliveInterval: *keepalive,
	})

	// No WriteTimeout: SSE streams and enqueued run_started calls stay open for as long as they wait.
	httpServer := &http.Server{
		Addr:              *addr,
		Handler:           httpHandler,
		ReadHeaderTimeout: readHeaderTimeout,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		logger.Info("seamline server listening",
			"addr", *addr,
			"instance_id", brk.InstanceID(),
			"sub_buffer", *subBuffer,
			"idle_ttl", idleTTL.String(),
		)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		if err != nil {
			logger.Error("http server failed", "error", err)
			_ = brk.Close()
			os.Exit(1)
		}
	case <-ctx.Done():
		logger.Info("shutting down seamline server...")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()

		// Close the broker first so open SSE handlers return before Shutdown waits on them.
		if err := brk.Close(); err != nil {
			logger.Error("broker close error", "error", err)
		}
		if err := httpServer.Shutdown(shutdownCtx); err != nil {
			logger.Error("graceful http shutdown error", "error", err)
		}
		logger.Info("seamline server stopped cleanly")
	}
}
