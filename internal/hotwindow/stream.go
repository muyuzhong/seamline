package hotwindow

import (
	"time"

	"github.com/muyuzhong/seamline/internal/model"
)

const eventOverheadBytes = 64

func eventSize(ev model.Event) int64 {
	return int64(len(ev.Payload)+len(ev.Type)+len(ev.RunID)) + eventOverheadBytes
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
	id    string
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

func (r runState) admit(e model.Entry) error {
	switch {
	case e.Type == model.TypeRunStarted && r.active():
		return ErrActiveRunExists
	case e.Type == model.TypeRunStarted || e.RunID == "":
		return nil
	default:
		return r.target(e.RunID)
	}
}

func (r runState) target(runID string) error {
	switch {
	case !r.active():
		return ErrNoActiveRun
	case runID != "" && runID != r.id:
		return ErrRunMismatch
	default:
		return nil
	}
}

func (r runState) next(ev model.Event, now time.Time) runState {
	terminal, isTerminal := model.TerminalState(ev.Type)
	switch {
	case !r.active() && ev.Type == model.TypeRunStarted:
		return runState{state: model.StateRunning, id: ev.RunID, start: ev.Seq, bytes: eventSize(ev), last: r.last}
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
	events    orderedLog
	commands  orderedLog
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
	return model.SessionMeta{
		SessionID:          sessionID,
		Epoch:              s.epoch,
		State:              s.run.state,
		EarliestSeq:        s.events.earliest(),
		LatestSeq:          s.events.top,
		ActiveRunStartSeq:  s.run.start,
		ActiveRunID:        s.run.id,
		CommandEarliestSeq: s.commands.earliest(),
		CommandLatestSeq:   s.commands.top,
		CreatedAt:          s.createdAt,
		UpdatedAt:          s.updatedAt,
	}
}

func (s *stream) touch(now time.Time) {
	s.touchedAt = now
}

func (s *stream) expired(now time.Time) bool {
	return now.Sub(s.touchedAt) > s.limits.MetaTTL
}

func (s *stream) append(e model.Entry, now time.Time) (model.Event, error) {
	if err := s.run.admit(e); err != nil {
		return model.Event{}, err
	}
	if s.run.active() {
		e.RunID = s.run.id
	}
	ev := s.events.next(s.epoch, e, now)
	next := s.run.next(ev, now)
	if next.active() && next.bytes+s.commands.bytes > s.limits.MaxActiveRunBytes {
		return model.Event{}, ErrActiveRunQuotaExceeded
	}
	if s.run.active() && !next.active() {
		s.commands.reset()
	}
	ev = s.events.push(ev)
	s.run, s.updatedAt = next, ev.CreatedAt
	s.touch(now)
	s.evict(now)
	return ev, nil
}

func (s *stream) appendCommand(e model.Entry, now time.Time) (model.Event, error) {
	if err := s.run.target(e.RunID); err != nil {
		return model.Event{}, err
	}
	e.RunID = s.run.id
	ev := s.commands.next(s.epoch, e, now)
	if ev.Type != model.TypeCancel && s.run.bytes+s.commands.bytes+eventSize(ev) > s.limits.MaxActiveRunBytes {
		return model.Event{}, ErrActiveRunQuotaExceeded
	}
	ev = s.commands.push(ev)
	s.touch(now)
	return ev, nil
}

func (s *stream) evict(now time.Time) {
	for len(s.events.items) > 0 && s.evictable(s.events.items[0], now) {
		s.events.shift()
	}
}

func (s *stream) evictable(ev model.Event, now time.Time) bool {
	if s.run.pins(ev.Seq) {
		return false
	}
	if s.run.last.contains(ev.Seq) {
		return now.Sub(s.run.last.endedAt) >= s.limits.HistoryTTL
	}
	if now.Sub(ev.CreatedAt) >= s.limits.HistoryTTL {
		return true
	}
	return s.events.bytes-s.run.bytes > s.limits.MaxHistoryBytes && len(s.events.items) > 1
}
