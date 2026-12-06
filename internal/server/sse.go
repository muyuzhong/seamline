package server

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/muyuzhong/seamline/internal/broker"
	"github.com/muyuzhong/seamline/internal/model"
)

const (
	sseInitCap        = 4 << 10
	sseMaxPoolCap     = 256 << 10
	sseFlushThreshold = 32 << 10
	sseMaxLiveBatch   = 64
)

var (
	hdrSSE       = []string{"text/event-stream"}
	hdrNoCache   = []string{"no-cache"}
	hdrKeepAlive = []string{"keep-alive"}
	hdrNoBuffer  = []string{"no"}

	sseBufPool = sync.Pool{
		New: func() any {
			b := make([]byte, 0, sseInitCap)
			return &b
		},
	}
)

type sseWriter struct {
	w         http.ResponseWriter
	f         http.Flusher
	bp        *[]byte
	buf       []byte
	idPrefix  [48]byte
	idPrefLen int
	epJSON    [64]byte
	epJSONLen int
	tc        timeCache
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
	if s.bp == nil {
		return
	}
	if cap(s.buf) <= sseMaxPoolCap {
		*s.bp = s.buf[:0]
		sseBufPool.Put(s.bp)
	}
	s.bp, s.buf = nil, nil
}

func (s *sseWriter) openHeaders(epoch string) {
	h := s.w.Header()
	h["Content-Type"] = hdrSSE
	h["Cache-Control"] = hdrNoCache
	h["Connection"] = hdrKeepAlive
	h["X-Accel-Buffering"] = hdrNoBuffer
	s.w.WriteHeader(http.StatusOK)

	idP := append(s.idPrefix[:0], "id: "...)
	idP = append(idP, epoch...)
	idP = append(idP, ':')
	if len(idP) <= len(s.idPrefix) {
		s.idPrefLen = len(idP)
	}
	ep := append(s.epJSON[:0], `,"epoch":`...)
	ep = appendJSONString(ep, epoch)
	ep = append(ep, `,"type":`...)
	if len(ep) <= len(s.epJSON) {
		s.epJSONLen = len(ep)
	}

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
		func(dst []byte, ev *model.Event) []byte {
			return s.appendEventTo(dst, ev)
		},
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
	if reset != nil && !skipReset && s.appendControl("cursor_reset", reset) != nil {
		return false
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
	if s.appendDelivery(&first) != nil {
		return false
	}
	for i := 0; i < sseMaxLiveBatch && len(s.buf) < sseFlushThreshold; i++ {
		select {
		case d, ok := <-st.Live:
			if !ok {
				s.streamError(st.Err())
				return false
			}
			if s.appendDelivery(&d) != nil {
				return false
			}
		default:
			return s.flush() == nil
		}
	}
	return s.flush() == nil
}

// Business events carry no event: line, so producer types never collide with control frame names.
func (s *sseWriter) appendDelivery(d *model.Delivery) error {
	if d.Kind == model.DeliveryCursorReset {
		return s.appendControl("cursor_reset", d.Reset)
	}
	s.buf = s.appendEventTo(s.buf, &d.Event)
	return nil
}

func (s *sseWriter) appendEventTo(b []byte, ev *model.Event) []byte {
	var seqBuf [20]byte
	seq := strconv.AppendUint(seqBuf[:0], ev.Seq, 10)
	if s.idPrefLen > 0 {
		b = append(b, s.idPrefix[:s.idPrefLen]...)
	} else {
		b = append(b, "id: "...)
		b = append(b, ev.Epoch...)
		b = append(b, ':')
	}
	b = append(b, seq...)
	b = append(b, "\ndata: {\"seq\":"...)
	b = append(b, seq...)
	if s.epJSONLen > 0 {
		b = append(b, s.epJSON[:s.epJSONLen]...)
	} else {
		b = append(b, `,"epoch":`...)
		b = appendJSONString(b, ev.Epoch)
		b = append(b, `,"type":`...)
	}
	b = appendJSONString(b, ev.Type)
	if ev.RunID != "" {
		b = append(b, `,"run_id":`...)
		b = appendJSONString(b, ev.RunID)
	}
	if ev.InterruptID != "" {
		b = append(b, `,"interrupt_id":`...)
		b = appendJSONString(b, ev.InterruptID)
	}
	if len(ev.Payload) > 0 {
		b = append(b, `,"payload":`...)
		b = appendJSONPayload(b, ev.Payload)
	}
	b = append(b, `,"created_at":`...)
	b = s.tc.appendJSON(b, ev.CreatedAt)
	return append(b, "}\n\n"...)
}

// Named stream_error because event: error collides with EventSource's own network error event.
func (s *sseWriter) streamError(err error) {
	var frame string
	switch {
	case errors.Is(err, broker.ErrSlowSubscriber):
		frame = "event: stream_error\ndata: {\"error\":\"slow_subscriber\"}\n\n"
	case errors.Is(err, broker.ErrInsufficientState):
		frame = "event: stream_error\ndata: {\"error\":\"insufficient_state\"}\n\n"
	default:
		_ = s.flush()
		return
	}
	s.buf = append(s.buf, frame...)
	_ = s.flush()
}

func (s *sseWriter) appendControl(event string, v any) error {
	var err error
	s.buf, err = appendControlFrame(s.buf, event, v)
	return err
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
