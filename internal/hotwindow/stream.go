package hotwindow

import (
	"encoding/json"
	"slices"
	"sync"
	"time"

	"github.com/muyuzhong/seamline/internal/model"
)

const eventOverheadBytes = 64

var preemptedPayload = json.RawMessage(`{"reason":"preempted"}`)

func eventSize(ev *model.Event) int64 {
	return int64(len(ev.Payload)+len(ev.Type)+len(ev.RunID)+len(ev.InterruptID)) + eventOverheadBytes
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
	state      model.SessionState
	id         string
	start      uint64
	bytes      int64
	pending    []string
	lease      time.Duration
	leaseUntil time.Time
	last       finishedRun
}

func (r runState) active() bool {
	return r.start != 0
}

func (r runState) pins(seq uint64) bool {
	return r.active() && seq >= r.start
}

func (r runState) leased() bool {
	return !r.leaseUntil.IsZero()
}

func (r runState) admit(e model.Entry) error {
	switch {
	case e.Type == model.TypeRunStarted:
		return r.admitStart(e)
	case e.RunID == "":
		return nil
	default:
		return r.target(e.RunID)
	}
}

func (r runState) admitStart(e model.Entry) error {
	switch {
	case !r.active():
		return nil
	case e.RunPolicy != model.RunPolicyInterrupt || e.RunID == r.id:
		return ErrActiveRunExists
	case r.id == "":
		return ErrRunNotInterruptible
	default:
		return nil
	}
}

func (r runState) admitCommand(e model.Entry) error {
	if err := r.target(e.RunID); err != nil {
		return err
	}
	if e.Type == model.TypeApprovalResolved && !slices.Contains(r.pending, e.InterruptID) {
		return ErrApprovalNotPending
	}
	return nil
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

func (r runState) next(ev *model.Event, fenced bool, now time.Time) runState {
	terminal, isTerminal := model.TerminalState(ev.Type)
	switch {
	case !r.active() && ev.Type == model.TypeRunStarted:
		return runState{state: model.StateRunning, id: ev.RunID, start: ev.Seq, bytes: eventSize(ev), last: r.last}
	case r.active() && isTerminal:
		return runState{state: terminal, last: finishedRun{start: r.start, end: ev.Seq, endedAt: now}}
	case !r.active():
		return r
	}
	r.bytes += eventSize(ev)
	if ev.Type == model.TypeApprovalRequested && !slices.Contains(r.pending, ev.InterruptID) {
		r.pending = append(slices.Clip(r.pending), ev.InterruptID)
	}
	if fenced && r.leased() {
		r.leaseUntil = now.Add(r.lease)
	}
	return r
}

func (r runState) status() model.SessionState {
	if len(r.pending) > 0 {
		return model.StateWaitingApproval
	}
	return r.state
}

func (r runState) leaseInfo() *model.Lease {
	if !r.leased() {
		return nil
	}
	return &model.Lease{TTLMs: r.lease.Milliseconds(), ExpiresAt: r.leaseUntil.UTC()}
}

func quotaExempt(commandType string) bool {
	return commandType == model.TypeCancel || commandType == model.TypeApprovalResolved
}

type stream struct {
	mu        sync.RWMutex
	deleted   bool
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
		SessionID:           sessionID,
		Epoch:               s.epoch,
		State:               s.run.status(),
		EarliestSeq:         s.events.earliest(),
		LatestSeq:           s.events.top,
		ActiveRunStartSeq:   s.run.start,
		ActiveRunID:         s.run.id,
		PendingInterruptIDs: slices.Clone(s.run.pending),
		Lease:               s.run.leaseInfo(),
		CommandEarliestSeq:  s.commands.earliest(),
		CommandLatestSeq:    s.commands.top,
		CreatedAt:           s.createdAt,
		UpdatedAt:           s.updatedAt,
	}
}

func (s *stream) touch(now time.Time) {
	s.touchedAt = now
}

func (s *stream) expired(now time.Time) bool {
	return now.Sub(s.touchedAt) > s.limits.MetaTTL
}

func (s *stream) append(e model.Entry, now time.Time) ([]model.Event, error) {
	if err := s.run.admit(e); err != nil {
		return nil, err
	}
	if e.Type == model.TypeRunStarted && s.run.active() {
		return s.preempt(e, now)
	}
	ev, err := s.commit(e, now)
	if err != nil {
		return nil, err
	}
	return []model.Event{ev}, nil
}

func (s *stream) preempt(e model.Entry, now time.Time) ([]model.Event, error) {
	// A run end cannot be rolled back, so the new run's quota is checked first; neither commit can fail after it.
	probe := s.events.next(s.epoch, e, now)
	if eventSize(&probe) > s.limits.MaxActiveRunBytes {
		return nil, ErrActiveRunQuotaExceeded
	}
	ended, _ := s.commit(model.Entry{Type: model.TypeRunInterrupted, RunID: s.run.id, Payload: preemptedPayload}, now)
	started, _ := s.commit(e, now)
	return []model.Event{ended, started}, nil
}

func (s *stream) commit(e model.Entry, now time.Time) (model.Event, error) {
	fenced := e.RunID != ""
	if s.run.active() {
		e.RunID = s.run.id
	}
	ev := s.events.next(s.epoch, e, now)
	next := s.run.next(&ev, fenced, now)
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

func (s *stream) appendCommand(e model.Entry, now time.Time) ([]model.Event, error) {
	if err := s.run.admitCommand(e); err != nil {
		return nil, err
	}
	e.RunID = s.run.id
	ev := s.commands.next(s.epoch, e, now)
	if !quotaExempt(ev.Type) && s.run.bytes+s.commands.bytes+eventSize(&ev) > s.limits.MaxActiveRunBytes {
		return nil, ErrActiveRunQuotaExceeded
	}
	ev = s.commands.push(ev)
	if ev.Type == model.TypeApprovalResolved {
		s.run.pending = slices.DeleteFunc(s.run.pending, func(id string) bool { return id == ev.InterruptID })
	}
	s.touch(now)
	return []model.Event{ev}, nil
}

func (s *stream) renewLease(runID string, ttl time.Duration, now time.Time) error {
	if err := s.run.target(runID); err != nil {
		return err
	}
	s.run.lease, s.run.leaseUntil = ttl, now.Add(ttl)
	s.touch(now)
	return nil
}

func (s *stream) evict(now time.Time) {
	for s.events.count > 0 && s.evictable(s.events.front(), now) {
		s.events.shift()
	}
}

func (s *stream) evictable(ev *model.Event, now time.Time) bool {
	if s.run.pins(ev.Seq) {
		return false
	}
	if s.run.last.contains(ev.Seq) {
		return now.Sub(s.run.last.endedAt) >= s.limits.HistoryTTL
	}
	if now.Sub(ev.CreatedAt) >= s.limits.HistoryTTL {
		return true
	}
	return s.events.bytes-s.run.bytes > s.limits.MaxHistoryBytes && s.events.count > 1
}
