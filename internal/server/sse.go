package server

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/muyuzhong/seamline/internal/broker"
	"github.com/muyuzhong/seamline/internal/model"
)

type sseWriter struct {
	w http.ResponseWriter
	f http.Flusher
}

func newSSEWriter(w http.ResponseWriter) (*sseWriter, error) {
	f, ok := w.(http.Flusher)
	if !ok {
		return nil, errStreamingUnsupported
	}
	return &sseWriter{w: w, f: f}, nil
}

func (s *sseWriter) open(epoch string) error {
	h := s.w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("Connection", "keep-alive")
	h.Set("X-Accel-Buffering", "no")
	s.w.WriteHeader(http.StatusOK)
	return s.frame(": connected epoch=" + epoch + "\n\n")
}

func (s *sseWriter) stream(ctx context.Context, sub *broker.Subscription, keepalive time.Duration) {
	ticker := time.NewTicker(keepalive)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if s.frame(": keepalive\n\n") != nil {
				return
			}
		case d, ok := <-sub.Events:
			if !ok {
				s.streamError(sub.Err())
				return
			}
			if s.delivery(d) != nil {
				return
			}
		}
	}
}

// Business events carry no event: line, so producer types never collide with control frame names.
func (s *sseWriter) delivery(d model.Delivery) error {
	if d.Kind == model.DeliveryCursorReset {
		return s.control("cursor_reset", d.Reset)
	}
	data, err := json.Marshal(d.Event)
	if err != nil {
		return err
	}
	return s.frame("id: " + d.Event.Cursor().String() + "\ndata: " + string(data) + "\n\n")
}

// Named stream_error because event: error collides with EventSource's own network error event.
func (s *sseWriter) streamError(err error) {
	var code string
	switch {
	case errors.Is(err, broker.ErrSlowSubscriber):
		code = "slow_subscriber"
	case errors.Is(err, broker.ErrInsufficientState):
		code = "insufficient_state"
	default:
		return
	}
	_ = s.control("stream_error", map[string]string{"error": code})
}

func (s *sseWriter) control(event string, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return s.frame("event: " + event + "\ndata: " + string(data) + "\n\n")
}

func (s *sseWriter) frame(f string) error {
	if _, err := io.WriteString(s.w, f); err != nil {
		return err
	}
	s.f.Flush()
	return nil
}
