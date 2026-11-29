package hotwindow

import (
	"encoding/json"
	"sort"
	"time"

	"github.com/muyuzhong/seamline/internal/model"
)

const eventOverheadBytes = 64

func eventSize(ev model.Event) int64 {
	return int64(len(ev.Payload)+len(ev.Type)) + eventOverheadBytes
}

type finishedRun struct {
	start   uint64
	end     uint64
	endedAt time.Time
}

func (r finishedRun) contains(seq uint64) bool {
	return r.end != 0 && seq >= r.start && seq <= r.end
}

type runState struct {
	state model.SessionState
	start uint64
	bytes int64
	last  finishedRun
}

func (r runState) active() bool {
	return r.start != 0
}

func (r runState) pins(seq uint64) bool {
	return r.active() && seq >= r.start
}

func (r runState) next(ev model.Event, now time.Time) runState {
	terminal, isTerminal := model.TerminalState(ev.Type)
	switch {
	case !r.active() && ev.Type == model.TypeRunStarted:
		return runState{state: model.StateRunning, start: ev.Seq, bytes: eventSize(ev), last: r.last}
	case r.active() && isTerminal:
		return runState{state: terminal, last: finishedRun{start: r.start, end: ev.Seq, endedAt: now}}
	case r.active():
		r.bytes += eventSize(ev)
	}
	return r
}

type stream struct {
	limits    Retention
	epoch     string
	top       uint64
	events    []model.Event
	bytes     int64
	run       runState
	createdAt time.Time
	updatedAt time.Time
	touchedAt time.Time
}

func newStream(epoch string, now time.Time, limits Retention) *stream {
	created := now.UTC()
	return &stream{limits: limits, epoch: epoch, run: runState{state: model.StateIdle}, createdAt: created, updatedAt: created}
}

func (s *stream) meta(sessionID string) model.SessionMeta {
	earliest := s.top + 1
	if len(s.events) > 0 {
		earliest = s.events[0].Seq
	}
	return model.SessionMeta{
		SessionID:         sessionID,
		Epoch:             s.epoch,
		State:             s.run.state,
		EarliestSeq:       earliest,
		LatestSeq:         s.top,
		ActiveRunStartSeq: s.run.start,
		CreatedAt:         s.createdAt,
		UpdatedAt:         s.updatedAt,
	}
}

func (s *stream) touch(now time.Time) {
	s.touchedAt = now
}

func (s *stream) expired(now time.Time) bool {
	return now.Sub(s.touchedAt) > s.limits.MetaTTL
}

func (s *stream) after(seq uint64) []model.Event {
	i := sort.Search(len(s.events), func(i int) bool { return s.events[i].Seq > seq })
	return append([]model.Event(nil), s.events[i:]...)
}

func (s *stream) append(eventType string, payload json.RawMessage, now time.Time) (model.Event, error) {
	ev := model.Event{Seq: s.top + 1, Epoch: s.epoch, Type: eventType, Payload: payload, CreatedAt: now.UTC()}
	next := s.run.next(ev, now)
	if next.bytes > s.limits.MaxActiveRunBytes {
		return model.Event{}, ErrActiveRunQuotaExceeded
	}
	if payload != nil {
		ev.Payload = append(json.RawMessage(nil), payload...)
	}
	s.events = append(s.events, ev)
	s.bytes += eventSize(ev)
	s.run, s.top, s.updatedAt = next, ev.Seq, ev.CreatedAt
	s.touch(now)
	s.evict(now)
	return ev, nil
}

func (s *stream) evict(now time.Time) {
	n := 0
	for n < len(s.events) && s.evictable(n, now) {
		s.bytes -= eventSize(s.events[n])
		n++
	}
	if n == 0 {
		return
	}
	// Zero evicted slots so their payloads can be collected before the backing array is reallocated.
	clear(s.events[:n])
	s.events = s.events[n:]
	if len(s.events) == 0 {
		s.events = nil
	}
}

func (s *stream) evictable(i int, now time.Time) bool {
	ev := s.events[i]
	if s.run.pins(ev.Seq) {
		return false
	}
	if s.run.last.contains(ev.Seq) {
		return now.Sub(s.run.last.endedAt) >= s.limits.HistoryTTL
	}
	if now.Sub(ev.CreatedAt) >= s.limits.HistoryTTL {
		return true
	}
	return s.bytes-s.run.bytes > s.limits.MaxHistoryBytes && i < len(s.events)-1
}
