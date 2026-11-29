package main

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/muyuzhong/seamline/internal/model"
)

type heartbeater struct {
	client   *http.Client
	endpoint string
	req      model.HeartbeatRequest
	fence    context.CancelCauseFunc
	logger   *slog.Logger
}

func (h *heartbeater) run(ctx context.Context) {
	wait := reconnectDelay
	for {
		var lease model.Lease
		err := postJSON(ctx, h.client, h.endpoint, h.req, &lease)
		switch {
		case err == nil:
			wait = max(time.Duration(lease.TTLMs)*time.Millisecond/3, time.Millisecond)
		case fenced(err):
			h.fence(err)
			return
		case ctx.Err() == nil:
			h.logger.Warn("heartbeat failed", "error", err)
		}
		if !sleepWithContext(ctx, wait) {
			return
		}
	}
}
