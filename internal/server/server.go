package server

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/muyuzhong/seamline/internal/broker"
	"github.com/muyuzhong/seamline/internal/model"
)

const DefaultKeepaliveInterval = 15 * time.Second

const (
	publishEnvelopeBytes = 16 << 10
	createBodyLimit      = 1 << 20
)

type Config struct {
	KeepaliveInterval time.Duration
}

type publishFunc func(ctx context.Context, sessionID string, req model.PublishRequest) (model.PublishResult, error)

type subscribeFunc func(ctx context.Context, sessionID string, after model.Cursor) (*broker.Subscription, error)

type handler struct {
	broker         *broker.Broker
	keepalive      time.Duration
	maxPublishBody int64
}

func NewHandler(b *broker.Broker, cfg Config) http.Handler {
	h := &handler{
		broker:         b,
		keepalive:      cfg.KeepaliveInterval,
		maxPublishBody: int64(b.MaxEventBytes()) + publishEnvelopeBytes,
	}
	if h.keepalive <= 0 {
		h.keepalive = DefaultKeepaliveInterval
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", h.handleHealthz)
	mux.HandleFunc("POST /v1/sessions", h.handleCreateSession)
	mux.HandleFunc("GET /v1/sessions", h.handleListSessions)
	mux.HandleFunc("GET /v1/sessions/{id}", h.handleInspectSession)
	mux.HandleFunc("POST /v1/sessions/{id}/events", h.publishWith(b.Publish))
	mux.HandleFunc("GET /v1/sessions/{id}/stream", h.streamWith(b.Subscribe))
	mux.HandleFunc("POST /v1/sessions/{id}/commands", h.publishWith(b.Submit))
	mux.HandleFunc("GET /v1/sessions/{id}/commands/stream", h.streamWith(b.SubscribeCommands))
	mux.HandleFunc("POST /v1/sessions/{id}/heartbeat", h.handleHeartbeat)
	return withCORS(mux)
}

func withCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Last-Event-ID")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (h *handler) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{
		"status":      "ok",
		"instance_id": h.broker.InstanceID(),
	})
}

func (h *handler) handleCreateSession(w http.ResponseWriter, r *http.Request) {
	var req struct {
		SessionID string `json:"session_id"`
	}
	if err := decodeOptionalJSON(w, r, createBodyLimit, &req); err != nil {
		writeErr(w, r, err)
		return
	}
	meta, err := h.broker.CreateSession(r.Context(), strings.TrimSpace(req.SessionID))
	if err != nil {
		writeErr(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, meta)
}

func (h *handler) handleListSessions(w http.ResponseWriter, r *http.Request) {
	sessions, err := h.broker.ListSessions(r.Context())
	if err != nil {
		writeErr(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, sessions)
}

func (h *handler) handleInspectSession(w http.ResponseWriter, r *http.Request) {
	snap, ok, err := h.broker.Inspect(r.Context(), r.PathValue("id"))
	if err == nil && !ok {
		err = errSessionNotFound
	}
	if err != nil {
		writeErr(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, snap)
}

func (h *handler) handleHeartbeat(w http.ResponseWriter, r *http.Request) {
	var req model.HeartbeatRequest
	if err := decodeJSON(w, r, publishEnvelopeBytes, &req); err != nil {
		writeErr(w, r, err)
		return
	}
	lease, err := h.broker.Heartbeat(r.Context(), r.PathValue("id"), req)
	if err != nil {
		writeErr(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, lease)
}

func (h *handler) publishWith(publish publishFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req model.PublishRequest
		if err := decodeJSON(w, r, h.maxPublishBody, &req); err != nil {
			writeErr(w, r, err)
			return
		}
		res, err := publish(r.Context(), r.PathValue("id"), req)
		if err != nil {
			writeErr(w, r, err)
			return
		}
		writeJSON(w, http.StatusOK, res)
	}
}

func (h *handler) streamWith(subscribe subscribeFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		sse, err := newSSEWriter(w)
		if err != nil {
			writeErr(w, r, err)
			return
		}
		after, err := streamCursor(r)
		if err != nil {
			writeErr(w, r, err)
			return
		}
		sub, err := subscribe(r.Context(), r.PathValue("id"), after)
		if err != nil {
			writeErr(w, r, err)
			return
		}
		defer sub.Cancel()

		if sse.open(sub.Epoch) == nil {
			sse.stream(r.Context(), sub, h.keepalive)
		}
	}
}

func streamCursor(r *http.Request) (model.Cursor, error) {
	raw := strings.TrimSpace(r.Header.Get("Last-Event-ID"))
	if raw == "" {
		raw = strings.TrimSpace(r.URL.Query().Get("after_seq"))
	}
	return model.ParseCursor(raw)
}
