package server

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/muyuzhong/seamline/internal/broker"
	"github.com/muyuzhong/seamline/internal/model"
)

const (
	DefaultKeepaliveInterval = 15 * time.Second
	publishEnvelopeBytes     = 16 << 10
	createBodyLimit          = 1 << 20
	bodyMaxPoolCap           = 64 << 10
	sseInitCap               = 4 << 10
	sseMaxPoolCap            = 256 << 10
	sseFlushThreshold        = 32 << 10
	sseMaxLiveBatch          = 64
)

type Config struct{ KeepaliveInterval time.Duration }

var (
	errInvalidBody          = errors.New("invalid JSON request body")
	errBodyTooLarge         = errors.New("request body exceeds the maximum event size")
	errSessionNotFound      = errors.New("session not found")
	errStreamingUnsupported = errors.New("streaming unsupported by response writer")

	hdrCORSOrigin  = []string{"*"}
	hdrCORSMethods = []string{"GET, POST, OPTIONS"}
	hdrCORSHeaders = []string{"Content-Type, Last-Event-ID"}
	hdrJSON        = []string{"application/json; charset=utf-8"}
	hdrSSE         = []string{"text/event-stream"}
	hdrNoCache     = []string{"no-cache"}
	hdrKeepAlive   = []string{"keep-alive"}
	hdrNoBuffer    = []string{"no"}

	bodyBufPool = sync.Pool{New: func() any { return bytes.NewBuffer(make([]byte, 0, 512)) }}
	sseBufPool  = sync.Pool{New: func() any { b := make([]byte, 0, sseInitCap); return &b }}

	errorCodes = []struct {
		err    error
		status int
		code   string
	}{
		{errInvalidBody, http.StatusBadRequest, "invalid_request"},
		{model.ErrInvalidCursor, http.StatusBadRequest, "invalid_request"},
		{broker.ErrInvalidInput, http.StatusBadRequest, "invalid_request"},
		{errSessionNotFound, http.StatusNotFound, "not_found"},
		{errBodyTooLarge, http.StatusRequestEntityTooLarge, "event_too_large"},
		{broker.ErrEventTooLarge, http.StatusRequestEntityTooLarge, "event_too_large"},
		{broker.ErrActiveRunQuotaExceeded, http.StatusRequestEntityTooLarge, "active_run_quota_exceeded"},
		{broker.ErrActiveRunExists, http.StatusConflict, "active_run_exists"},
		{broker.ErrNoActiveRun, http.StatusConflict, "no_active_run"},
		{broker.ErrRunMismatch, http.StatusConflict, "run_mismatch"},
		{broker.ErrApprovalNotPending, http.StatusConflict, "approval_not_pending"},
		{broker.ErrRunNotInterruptible, http.StatusConflict, "run_not_interruptible"},
		{broker.ErrBrokerClosed, http.StatusServiceUnavailable, "broker_closed"},
	}
)

func NewHandler(b *broker.Broker, cfg Config) http.Handler {
	keepalive := cfg.KeepaliveInterval
	if keepalive <= 0 {
		keepalive = DefaultKeepaliveInterval
	}
	maxBody := int64(b.MaxEventBytes()) + publishEnvelopeBytes
	healthz, _ := json.Marshal(map[string]string{"status": "ok", "instance_id": b.InstanceID()})
	healthz = append(healthz, '\n')

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header()["Content-Type"] = hdrJSON
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(healthz)
	})
	mux.HandleFunc("POST /v1/sessions", postEndpoint(http.StatusCreated, createBodyLimit, true,
		func(ctx context.Context, _ string, req struct {
			SessionID string `json:"session_id"`
		}) (model.SessionMeta, error) {
			return b.CreateSession(ctx, strings.TrimSpace(req.SessionID))
		}))
	mux.HandleFunc("GET /v1/sessions", func(w http.ResponseWriter, r *http.Request) {
		v, err := b.ListSessions(r.Context())
		writeResult(w, r, http.StatusOK, v, err)
	})
	mux.HandleFunc("GET /v1/sessions/{id}", func(w http.ResponseWriter, r *http.Request) {
		snap, ok, err := b.Inspect(r.Context(), r.PathValue("id"))
		if err == nil && !ok {
			err = errSessionNotFound
		}
		writeResult(w, r, http.StatusOK, snap, err)
	})
	mux.HandleFunc("POST /v1/sessions/{id}/events", publishEndpoint(maxBody, b.Publish))
	mux.HandleFunc("POST /v1/sessions/{id}/commands", publishEndpoint(maxBody, b.Submit))
	mux.HandleFunc("POST /v1/sessions/{id}/heartbeat", postEndpoint(http.StatusOK, publishEnvelopeBytes, false, b.Heartbeat))
	mux.HandleFunc("GET /v1/sessions/{id}/stream", streamEndpoint(keepalive, b.OpenStream))
	mux.HandleFunc("GET /v1/sessions/{id}/commands/stream", streamEndpoint(keepalive, b.OpenCommandStream))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h["Access-Control-Allow-Origin"] = hdrCORSOrigin
		h["Access-Control-Allow-Methods"] = hdrCORSMethods
		h["Access-Control-Allow-Headers"] = hdrCORSHeaders
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func publishEndpoint(limit int64, fn func(context.Context, string, model.PublishRequest) (model.PublishResult, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req model.PublishRequest
		release, err := decodeJSON(w, r, limit, false, &req)
		if err != nil {
			writeErr(w, r, err)
			return
		}
		defer release()
		res, err := fn(r.Context(), r.PathValue("id"), req)
		if err != nil {
			writeErr(w, r, err)
			return
		}
		writePublishResult(w, res)
	}
}

func postEndpoint[Req, Resp any](status int, limit int64, optional bool, fn func(context.Context, string, Req) (Resp, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req Req
		release, err := decodeJSON(w, r, limit, optional, &req)
		if err != nil {
			writeErr(w, r, err)
			return
		}
		defer release()
		resp, err := fn(r.Context(), r.PathValue("id"), req)
		writeResult(w, r, status, resp, err)
	}
}

func streamEndpoint(keepalive time.Duration, open func(context.Context, string, model.Cursor) (*broker.Stream, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		sse, err := newSSEWriter(w)
		var after model.Cursor
		if err == nil {
			after, err = model.ParseCursor(cmp.Or(strings.TrimSpace(r.Header.Get("Last-Event-ID")), strings.TrimSpace(r.URL.Query().Get("after_seq"))))
		}
		var st *broker.Stream
		if err == nil {
			st, err = open(r.Context(), r.PathValue("id"), after)
		}
		if err != nil {
			if sse != nil {
				sse.release()
			}
			writeErr(w, r, err)
			return
		}
		defer sse.release()
		defer st.Close()
		sse.stream(r.Context(), st, keepalive)
	}
}

func decodeJSON(w http.ResponseWriter, r *http.Request, limit int64, optional bool, dst any) (func(), error) {
	if optional && (r.Body == nil || r.Body == http.NoBody) {
		return func() {}, nil
	}
	buf, _ := bodyBufPool.Get().(*bytes.Buffer)
	buf.Reset()
	release := func() {
		if buf.Cap() <= bodyMaxPoolCap {
			buf.Reset()
			bodyBufPool.Put(buf)
		}
	}
	// Reading to EOF starts net/http's background read, which cancels r.Context() when the client goes away.
	_, err := buf.ReadFrom(http.MaxBytesReader(w, r.Body, limit))
	var tooLarge *http.MaxBytesError
	switch {
	case errors.As(err, &tooLarge):
		release()
		return nil, errBodyTooLarge
	case err != nil:
		release()
		return nil, errInvalidBody
	case optional && len(bytes.TrimSpace(buf.Bytes())) == 0:
		return release, nil
	case json.Unmarshal(buf.Bytes(), dst) != nil:
		release()
		return nil, errInvalidBody
	}
	return release, nil
}

func writeResult(w http.ResponseWriter, r *http.Request, status int, v any, err error) {
	if err != nil {
		writeErr(w, r, err)
		return
	}
	writeJSON(w, status, v)
}

func writeErr(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(r.Context().Err(), context.Canceled) {
		return
	}
	status, code := http.StatusInternalServerError, "internal_error"
	for _, m := range errorCodes {
		if errors.Is(err, m.err) {
			status, code = m.status, m.code
			break
		}
	}
	writeJSON(w, status, map[string]string{"error": err.Error(), "code": code})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header()["Content-Type"] = hdrJSON
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func appendJSONString(dst []byte, s string) []byte {
	for i := 0; i < len(s); i++ {
		if c := s[i]; c < 0x20 || c >= 0x80 || c == '"' || c == '\\' || c == '<' || c == '>' || c == '&' {
			raw, _ := json.Marshal(s)
			return append(dst, raw...)
		}
	}
	return append(append(append(dst, '"'), s...), '"')
}

func writePublishResult(w http.ResponseWriter, res model.PublishResult) {
	var stack [128]byte
	b := append(stack[:0], `{"epoch":`...)
	b = appendJSONString(b, res.Epoch)
	b = append(b, `,"seq":`...)
	b = strconv.AppendUint(b, res.Seq, 10)
	if res.Deduplicated {
		b = append(b, `,"deduplicated":true`...)
	}
	b = append(b, "}\n"...)
	w.Header()["Content-Type"] = hdrJSON
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(b)
}

type sseWriter struct {
	w   http.ResponseWriter
	f   http.Flusher
	bp  *[]byte
	buf []byte
}

func newSSEWriter(w http.ResponseWriter) (*sseWriter, error) {
	f, ok := w.(http.Flusher)
	if !ok {
		return nil, errStreamingUnsupported
	}
	bp, _ := sseBufPool.Get().(*[]byte)
	return &sseWriter{w: w, f: f, bp: bp, buf: (*bp)[:0]}, nil
}

func (s *sseWriter) release() {
	if s.bp != nil {
		if cap(s.buf) <= sseMaxPoolCap {
			*s.bp = s.buf[:0]
			sseBufPool.Put(s.bp)
		}
		s.bp, s.buf = nil, nil
	}
}

func (s *sseWriter) openHeaders(epoch string) {
	h := s.w.Header()
	h["Content-Type"] = hdrSSE
	h["Cache-Control"] = hdrNoCache
	h["Connection"] = hdrKeepAlive
	h["X-Accel-Buffering"] = hdrNoBuffer
	s.w.WriteHeader(http.StatusOK)
	s.buf = append(s.buf, ": connected epoch="...)
	s.buf = append(s.buf, epoch...)
	s.buf = append(s.buf, "\n\n"...)
}

func (s *sseWriter) stream(ctx context.Context, st *broker.Stream, keepalive time.Duration) {
	s.openHeaders(st.Epoch)
	if !s.writeReplay(ctx, st) || ctx.Err() != nil {
		return
	}
	ticker := time.NewTicker(keepalive)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.buf = append(s.buf, ": keepalive\n\n"...)
			if s.flush() != nil {
				return
			}
		case d, ok := <-st.Live:
			if !ok {
				s.streamError(st.Err())
				return
			}
			if !s.writeLiveBatch(d, st) {
				return
			}
		}
	}
}

func (s *sseWriter) writeReplay(ctx context.Context, st *broker.Stream) bool {
	var resetDone bool
	buf, handled, err := st.ReplayCached(ctx, s.buf,
		func(dst []byte, reset *model.CursorReset) ([]byte, error) {
			resetDone = true
			return appendControlFrame(dst, "cursor_reset", reset)
		},
		s.appendEventTo,
	)
	s.buf = buf
	if !handled {
		return s.writeReplaySlice(ctx, st, resetDone)
	}
	if err != nil {
		s.streamError(err)
		return false
	}
	return s.flush() == nil
}

func (s *sseWriter) writeReplaySlice(ctx context.Context, st *broker.Stream, skipReset bool) bool {
	reset, events, err := st.Replay(ctx)
	if reset != nil && !skipReset {
		var cerr error
		if s.buf, cerr = appendControlFrame(s.buf, "cursor_reset", reset); cerr != nil {
			return false
		}
	}
	for i := range events {
		s.buf = s.appendEventTo(s.buf, &events[i])
		if len(s.buf) >= sseFlushThreshold && s.writeBuf() != nil {
			return false
		}
	}
	if err != nil {
		s.streamError(err)
		return false
	}
	return s.flush() == nil
}

func (s *sseWriter) writeLiveBatch(first model.Delivery, st *broker.Stream) bool {
	s.appendDelivery(&first)
	for i := 0; i < sseMaxLiveBatch && len(s.buf) < sseFlushThreshold; i++ {
		select {
		case d, ok := <-st.Live:
			if !ok {
				s.streamError(st.Err())
				return false
			}
			s.appendDelivery(&d)
		default:
			return s.flush() == nil
		}
	}
	return s.flush() == nil
}

func (s *sseWriter) appendDelivery(d *model.Delivery) {
	if d.Kind != model.DeliveryCursorReset {
		s.buf = s.appendEventTo(s.buf, &d.Event)
		return
	}
	s.buf, _ = appendControlFrame(s.buf, "cursor_reset", d.Reset)
}

func (s *sseWriter) appendEventTo(b []byte, ev *model.Event) []byte {
	raw, _ := json.Marshal(ev)
	b = append(b, "id: "...)
	b = append(b, ev.Epoch...)
	b = append(b, ':')
	b = strconv.AppendUint(b, ev.Seq, 10)
	b = append(b, "\ndata: "...)
	b = append(b, raw...)
	return append(b, "\n\n"...)
}

func appendControlFrame(dst []byte, event string, v any) ([]byte, error) {
	data, err := json.Marshal(v)
	if err != nil {
		return dst, err
	}
	dst = append(dst, "event: "...)
	dst = append(dst, event...)
	dst = append(dst, "\ndata: "...)
	dst = append(dst, data...)
	return append(dst, "\n\n"...), nil
}

func (s *sseWriter) streamError(err error) {
	if errors.Is(err, broker.ErrSlowSubscriber) {
		s.buf = append(s.buf, "event: stream_error\ndata: {\"error\":\"slow_subscriber\"}\n\n"...)
	} else if errors.Is(err, broker.ErrInsufficientState) {
		s.buf = append(s.buf, "event: stream_error\ndata: {\"error\":\"insufficient_state\"}\n\n"...)
	}
	_ = s.flush()
}

func (s *sseWriter) writeBuf() error {
	if len(s.buf) == 0 {
		return nil
	}
	_, err := s.w.Write(s.buf)
	s.buf = s.buf[:0]
	return err
}

func (s *sseWriter) flush() error {
	if err := s.writeBuf(); err != nil {
		return err
	}
	s.f.Flush()
	return nil
}
