package server

import (
	"context"
	"encoding/json"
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

var (
	hdrCORSOrigin  = []string{"*"}
	hdrCORSMethods = []string{"GET, POST, OPTIONS"}
	hdrCORSHeaders = []string{"Content-Type, Last-Event-ID"}
)

type Config struct {
	KeepaliveInterval time.Duration
}

type publishFunc func(ctx context.Context, sessionID string, req model.PublishRequest) (model.PublishResult, error)

type openStreamFunc func(ctx context.Context, sessionID string, after model.Cursor) (*broker.Stream, error)

type handler struct {
	broker         *broker.Broker
	keepalive      time.Duration
	maxPublishBody int64
	healthzBody    []byte
}

func NewHandler(b *broker.Broker, cfg Config) http.Handler {
	healthz, _ := json.Marshal(map[string]string{
		"status":      "ok",
		"instance_id": b.InstanceID(),
	})
	h := &handler{
		broker:         b,
		keepalive:      cfg.KeepaliveInterval,
		maxPublishBody: int64(b.MaxEventBytes()) + publishEnvelopeBytes,
		healthzBody:    append(healthz, '\n'),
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
	mux.HandleFunc("GET /v1/sessions/{id}/stream", h.streamWith(b.OpenStream))
	mux.HandleFunc("POST /v1/sessions/{id}/commands", h.publishWith(b.Submit))
	mux.HandleFunc("GET /v1/sessions/{id}/commands/stream", h.streamWith(b.OpenCommandStream))
	mux.HandleFunc("POST /v1/sessions/{id}/heartbeat", h.handleHeartbeat)
	return withCORS(mux)
}

func withCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h["Access-Control-Allow-Origin"] = hdrCORSOrigin
		h["Access-Control-Allow-Methods"] = hdrCORSMethods
		h["Access-Control-Allow-Headers"] = hdrCORSHeaders
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (h *handler) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	w.Header()["Content-Type"] = hdrContentTypeJSON
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(h.healthzBody)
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
	release, err := decodeJSON(w, r, publishEnvelopeBytes, &req)
	if err != nil {
		writeErr(w, r, err)
		return
	}
	defer release()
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
		release, err := decodeJSON(w, r, h.maxPublishBody, &req)
		if err != nil {
			writeErr(w, r, err)
			return
		}
		defer release()
		res, err := publish(r.Context(), r.PathValue("id"), req)
		if err != nil {
			writeErr(w, r, err)
			return
		}
		writePublishResult(w, res)
	}
}

func (h *handler) streamWith(open openStreamFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		sse, err := newSSEWriter(w)
		if err != nil {
			writeErr(w, r, err)
			return
		}
		defer sse.release()
		after, err := streamCursor(r)
		if err != nil {
			writeErr(w, r, err)
			return
		}
		st, err := open(r.Context(), r.PathValue("id"), after)
		if err != nil {
			writeErr(w, r, err)
			return
		}
		defer st.Close()
		sse.stream(r.Context(), st, h.keepalive)
	}
}

func streamCursor(r *http.Request) (model.Cursor, error) {
	raw := strings.TrimSpace(r.Header.Get("Last-Event-ID"))
	if raw == "" {
		raw = strings.TrimSpace(r.URL.Query().Get("after_seq"))
	}
	return model.ParseCursor(raw)
}
