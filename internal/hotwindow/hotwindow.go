package hotwindow

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/muyuzhong/seamline/internal/model"
)

var (
	ErrInvalidSessionID       = errors.New("hotwindow: session_id must not be empty")
	ErrStreamNotFound         = errors.New("hotwindow: session stream not found")
	ErrActiveRunQuotaExceeded = errors.New("hotwindow: active run would exceed MaxActiveRunBytes")
	ErrActiveRunExists        = errors.New("hotwindow: a run is already active")
	ErrNoActiveRun            = errors.New("hotwindow: no active run")
	ErrRunMismatch            = errors.New("hotwindow: run_id is not the active run")
	ErrApprovalNotPending     = errors.New("hotwindow: interrupt_id has no pending approval")
	ErrRunNotInterruptible    = errors.New("hotwindow: the active run has no run_id and cannot be interrupted")
	preemptedPayload          = json.RawMessage(`{"reason":"preempted"}`)
)

const (
	DefaultHistoryTTL        = 15 * time.Minute
	DefaultMaxHistoryBytes   = 8 << 20
	DefaultMaxActiveRunBytes = 16 << 20
	DefaultMetaTTL           = 24 * time.Hour
	DefaultIdempotencyWindow = 5 * time.Minute
	eventOverheadBytes       = 64
	minLogCap                = 16
)

type (
	Retention struct {
		HistoryTTL, MetaTTL, IdempotencyWindow time.Duration
		MaxHistoryBytes, MaxActiveRunBytes     int64
	}
	Option  func(*MemoryStorage)
	Storage interface {
		EnsureStream(ctx context.Context, sessionID string) (model.SessionMeta, error)
		Stream(ctx context.Context, sessionID string) (model.SessionMeta, bool, error)
		Append(ctx context.Context, sessionID string, e model.Entry) (model.PublishResult, []model.Event, model.SessionMeta, error)
		ReadAfter(ctx context.Context, sessionID string, afterSeq uint64) ([]model.Event, model.SessionMeta, error)
		AppendCommand(ctx context.Context, sessionID string, e model.Entry) (model.PublishResult, []model.Event, model.SessionMeta, error)
		ReadCommandsAfter(ctx context.Context, sessionID string, afterSeq uint64) ([]model.Event, model.SessionMeta, error)
		RenewLease(ctx context.Context, sessionID, runID string, ttl time.Duration) (model.SessionMeta, error)
		Touch(ctx context.Context, sessionIDs ...string) error
		Sweep(ctx context.Context) error
		List(ctx context.Context) ([]model.SessionMeta, error)
	}
	idemEntry struct {
		seq       uint64
		expiresAt time.Time
	}
	idemOrder struct {
		key       string
		expiresAt time.Time
	}
	orderedLog struct {
		top                   uint64
		buf                   []model.Event // length is 0 or a power of 2
		head, count, idemHead int
		bytes                 int64
		idem                  map[string]idemEntry
		idemQ                 []idemOrder
	}
	stream struct {
		mu                              sync.RWMutex
		deleted                         bool
		limits                          Retention
		epoch, runID                    string
		events, commands                orderedLog
		state                           model.SessionState
		runStart, lastStart, lastEnd    uint64
		runBytes                        int64
		pending                         []string
		lease                           time.Duration
		leaseUntil, lastEndedAt         time.Time
		createdAt, updatedAt, touchedAt time.Time
	}
	MemoryStorage struct {
		createMu  sync.Mutex // serializes stream creation and MetaTTL deletion; lock order: createMu -> stream.mu
		streams   sync.Map   // map[string]*stream
		retention Retention
		clock     func() time.Time
		newEpoch  func() string
	}
)

func posOr[T int64 | time.Duration](v, def T) T {
	if v <= 0 {
		return def
	}
	return v
}

func (r Retention) normalized() Retention {
	return Retention{
		HistoryTTL: posOr(r.HistoryTTL, DefaultHistoryTTL), MaxHistoryBytes: posOr(r.MaxHistoryBytes, DefaultMaxHistoryBytes),
		MaxActiveRunBytes: posOr(r.MaxActiveRunBytes, DefaultMaxActiveRunBytes), MetaTTL: posOr(r.MetaTTL, DefaultMetaTTL),
		IdempotencyWindow: posOr(r.IdempotencyWindow, DefaultIdempotencyWindow),
	}
}

func sizeOf(typ, runID, intrID string, payload []byte) int64 {
	return int64(len(payload)+len(typ)+len(runID)+len(intrID)) + eventOverheadBytes
}

func (l *orderedLog) earliest() uint64 {
	if l.count > 0 {
		return l.buf[l.head].Seq
	}
	return l.top + 1
}

func (l *orderedLog) push(epoch string, e model.Entry, now time.Time) model.Event {
	ev := model.Event{Seq: l.top + 1, Epoch: epoch, Type: e.Type, RunID: e.RunID, InterruptID: e.InterruptID, CreatedAt: now.UTC()}
	if len(e.Payload) > 0 {
		ev.Payload = slices.Clone(e.Payload)
	}
	if l.count == len(l.buf) {
		l.grow()
	}
	l.buf[(l.head+l.count)&(len(l.buf)-1)] = ev
	l.count++
	l.top = ev.Seq
	l.bytes += sizeOf(ev.Type, ev.RunID, ev.InterruptID, ev.Payload)
	return ev
}

func (l *orderedLog) grow() {
	next := make([]model.Event, max(len(l.buf)*2, minLogCap))
	if l.count > 0 {
		n := min(l.count, len(l.buf)-l.head)
		copy(next, l.buf[l.head:l.head+n])
		if n < l.count {
			copy(next[n:], l.buf[:l.count-n])
		}
	}
	l.buf, l.head = next, 0
}

func (l *orderedLog) shift() {
	ev := &l.buf[l.head]
	l.bytes -= sizeOf(ev.Type, ev.RunID, ev.InterruptID, ev.Payload)
	*ev = model.Event{}
	l.head = (l.head + 1) & (len(l.buf) - 1)
	l.count--
	if l.count == 0 {
		l.head = 0
		if len(l.buf) > 64 {
			l.buf = nil
		}
	}
}

func (l *orderedLog) slicesAfter(seq uint64) ([]model.Event, []model.Event) {
	if l.count == 0 || seq >= l.top {
		return nil, nil
	}
	skip := 0
	if first := l.buf[l.head].Seq; seq >= first {
		skip = int(seq - first + 1)
	}
	n := l.count - skip
	start := (l.head + skip) & (len(l.buf) - 1)
	firstPart := min(n, len(l.buf)-start)
	if firstPart == n {
		return l.buf[start : start+n], nil
	}
	return l.buf[start : start+firstPart], l.buf[:n-firstPart]
}

func (l *orderedLog) lookupIdem(key string, now time.Time) (uint64, bool) {
	if key == "" {
		return 0, false
	}
	e, ok := l.idem[key]
	if !ok || !now.Before(e.expiresAt) {
		return 0, false
	}
	return e.seq, true
}

func (l *orderedLog) pruneIdem(now time.Time) {
	for l.idemHead < len(l.idemQ) && !now.Before(l.idemQ[l.idemHead].expiresAt) {
		old := l.idemQ[l.idemHead]
		l.idemQ[l.idemHead] = idemOrder{}
		l.idemHead++
		if cur, ok := l.idem[old.key]; ok && cur.expiresAt.Equal(old.expiresAt) {
			delete(l.idem, old.key)
		}
	}
	if l.idemHead > 0 && l.idemHead*2 >= len(l.idemQ) {
		n := copy(l.idemQ, l.idemQ[l.idemHead:])
		clear(l.idemQ[n:])
		l.idemQ, l.idemHead = l.idemQ[:n], 0
	}
}

func (l *orderedLog) rememberIdem(key string, seq uint64, now time.Time, ttl time.Duration) {
	if key == "" {
		return
	}
	if l.idem == nil {
		l.idem = make(map[string]idemEntry)
	}
	l.pruneIdem(now)
	exp := now.Add(ttl)
	l.idem[key] = idemEntry{seq: seq, expiresAt: exp}
	l.idemQ = append(l.idemQ, idemOrder{key: key, expiresAt: exp})
}

func (s *stream) meta(id string) model.SessionMeta {
	state := s.state
	if len(s.pending) > 0 {
		state = model.StateWaitingApproval
	}
	var lease *model.Lease
	if !s.leaseUntil.IsZero() {
		lease = &model.Lease{TTLMs: s.lease.Milliseconds(), ExpiresAt: s.leaseUntil.UTC()}
	}
	return model.SessionMeta{
		SessionID: id, Epoch: s.epoch, State: state, EarliestSeq: s.events.earliest(), LatestSeq: s.events.top,
		ActiveRunStartSeq: s.runStart, ActiveRunID: s.runID, PendingInterruptIDs: slices.Clone(s.pending), Lease: lease,
		CommandEarliestSeq: s.commands.earliest(), CommandLatestSeq: s.commands.top, CreatedAt: s.createdAt, UpdatedAt: s.updatedAt,
	}
}

func (s *stream) target(runID string) error {
	if s.runStart == 0 {
		return ErrNoActiveRun
	}
	if runID != "" && runID != s.runID {
		return ErrRunMismatch
	}
	return nil
}

func (s *stream) validateRunStart(e model.Entry) error {
	if s.runStart == 0 {
		return nil
	}
	if e.RunPolicy != model.RunPolicyInterrupt || e.RunID == s.runID {
		return ErrActiveRunExists
	}
	if s.runID == "" {
		return ErrRunNotInterruptible
	}
	if sizeOf(e.Type, e.RunID, e.InterruptID, e.Payload) > s.limits.MaxActiveRunBytes {
		return ErrActiveRunQuotaExceeded
	}
	return nil
}

func (s *stream) validateAppend(e model.Entry) error {
	if e.Type == model.TypeRunStarted {
		return s.validateRunStart(e)
	}
	if s.runStart == 0 {
		if e.RunID != "" || model.IsLifecycleEvent(e.Type) {
			return ErrNoActiveRun
		}
		return nil
	}
	if e.RunID != s.runID {
		return ErrRunMismatch
	}
	return nil
}

func (s *stream) append(e model.Entry, now time.Time) (model.PublishResult, []model.Event, error) {
	if seq, ok := s.events.lookupIdem(e.IdempotencyKey, now); ok {
		s.touchedAt = now
		return model.PublishResult{Epoch: s.epoch, Seq: seq, Deduplicated: true}, nil, nil
	}
	if err := s.validateAppend(e); err != nil {
		return model.PublishResult{}, nil, err
	}
	ttl := posOr(e.IdempotencyTTL, s.limits.IdempotencyWindow)
	if e.Type == model.TypeRunStarted && s.runStart != 0 {
		ended, _ := s.commit(model.Entry{Type: model.TypeRunInterrupted, RunID: s.runID, Payload: preemptedPayload}, now)
		started, _ := s.commit(e, now)
		s.events.rememberIdem(e.IdempotencyKey, started.Seq, now, ttl)
		return model.PublishResult{Epoch: s.epoch, Seq: started.Seq}, []model.Event{ended, started}, nil
	}
	ev, err := s.commit(e, now)
	if err != nil {
		return model.PublishResult{}, nil, err
	}
	s.events.rememberIdem(e.IdempotencyKey, ev.Seq, now, ttl)
	return model.PublishResult{Epoch: s.epoch, Seq: ev.Seq}, []model.Event{ev}, nil
}

func (s *stream) commit(e model.Entry, now time.Time) (model.Event, error) {
	if s.runStart != 0 {
		e.RunID = s.runID
	}
	sz := sizeOf(e.Type, e.RunID, e.InterruptID, e.Payload)
	terminal, isTerminal := model.TerminalState(e.Type)
	over := s.runStart != 0 && !isTerminal && s.runBytes+sz+s.commands.bytes > s.limits.MaxActiveRunBytes
	if over || (s.runStart == 0 && e.Type == model.TypeRunStarted && sz > s.limits.MaxActiveRunBytes) {
		return model.Event{}, ErrActiveRunQuotaExceeded
	}
	ev := s.events.push(s.epoch, e, now)
	switch {
	case s.runStart == 0 && ev.Type == model.TypeRunStarted:
		s.state, s.runID, s.runStart, s.runBytes = model.StateRunning, ev.RunID, ev.Seq, sz
	case s.runStart != 0 && isTerminal:
		s.state, s.lastStart, s.lastEnd, s.lastEndedAt = terminal, s.runStart, ev.Seq, now
		s.runID, s.runStart, s.runBytes, s.pending, s.lease, s.leaseUntil = "", 0, 0, nil, 0, time.Time{}
		s.commands.buf, s.commands.head, s.commands.count, s.commands.bytes = nil, 0, 0, 0
	case s.runStart != 0:
		s.runBytes += sz
		if ev.Type == model.TypeApprovalRequested && !slices.Contains(s.pending, ev.InterruptID) {
			s.pending = append(s.pending, ev.InterruptID)
		}
		if !s.leaseUntil.IsZero() {
			s.leaseUntil = now.Add(s.lease)
		}
	}
	s.updatedAt, s.touchedAt = ev.CreatedAt, now
	s.evict(now)
	return ev, nil
}

func (s *stream) appendCommand(e model.Entry, now time.Time) (model.PublishResult, []model.Event, error) {
	if seq, ok := s.commands.lookupIdem(e.IdempotencyKey, now); ok {
		s.touchedAt = now
		return model.PublishResult{Epoch: s.epoch, Seq: seq, Deduplicated: true}, nil, nil
	}
	if err := s.target(e.RunID); err != nil {
		return model.PublishResult{}, nil, err
	}
	if e.Type == model.TypeApprovalResolved && !slices.Contains(s.pending, e.InterruptID) {
		return model.PublishResult{}, nil, ErrApprovalNotPending
	}
	e.RunID = s.runID
	if e.Type != model.TypeCancel && e.Type != model.TypeApprovalResolved &&
		s.runBytes+s.commands.bytes+sizeOf(e.Type, e.RunID, e.InterruptID, e.Payload) > s.limits.MaxActiveRunBytes {
		return model.PublishResult{}, nil, ErrActiveRunQuotaExceeded
	}
	ev := s.commands.push(s.epoch, e, now)
	if ev.Type == model.TypeApprovalResolved {
		s.pending = slices.DeleteFunc(s.pending, func(id string) bool { return id == ev.InterruptID })
	}
	s.commands.rememberIdem(e.IdempotencyKey, ev.Seq, now, posOr(e.IdempotencyTTL, s.limits.IdempotencyWindow))
	s.touchedAt = now
	return model.PublishResult{Epoch: s.epoch, Seq: ev.Seq}, []model.Event{ev}, nil
}

func (s *stream) evict(now time.Time) {
	for s.events.count > 0 && s.evictable(&s.events.buf[s.events.head], now) {
		s.events.shift()
	}
	s.events.pruneIdem(now)
	s.commands.pruneIdem(now)
}

func (s *stream) evictable(ev *model.Event, now time.Time) bool {
	if s.runStart != 0 && ev.Seq >= s.runStart {
		return false
	}
	if s.lastEnd != 0 && ev.Seq >= s.lastStart && ev.Seq <= s.lastEnd {
		return now.Sub(s.lastEndedAt) >= s.limits.HistoryTTL
	}
	return now.Sub(ev.CreatedAt) >= s.limits.HistoryTTL ||
		(s.events.bytes-s.runBytes > s.limits.MaxHistoryBytes && s.events.count > 1)
}

func WithRetention(r Retention) Option {
	return func(m *MemoryStorage) { m.retention = r.normalized() }
}
func WithClock(fn func() time.Time) Option    { return func(m *MemoryStorage) { m.clock = fn } }
func WithEpochSource(fn func() string) Option { return func(m *MemoryStorage) { m.newEpoch = fn } }

var _ Storage = (*MemoryStorage)(nil)

func NewMemoryStorage(opts ...Option) *MemoryStorage {
	m := &MemoryStorage{
		retention: Retention{}.normalized(), clock: time.Now,
		newEpoch: func() string { var b [6]byte; _, _ = rand.Read(b[:]); return hex.EncodeToString(b[:]) },
	}
	for _, opt := range opts {
		opt(m)
	}
	return m
}

func checkArgs(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if id == "" {
		return ErrInvalidSessionID
	}
	return nil
}

func (m *MemoryStorage) load(id string) *stream {
	if v, ok := m.streams.Load(id); ok {
		s, _ := v.(*stream)
		return s
	}
	return nil
}

func (m *MemoryStorage) lockStream(ctx context.Context, id string) (*stream, error) {
	if err := checkArgs(ctx, id); err != nil {
		return nil, err
	}
	s := m.load(id)
	if s == nil {
		return nil, ErrStreamNotFound
	}
	s.mu.Lock()
	if s.deleted {
		s.mu.Unlock()
		return nil, ErrStreamNotFound
	}
	return s, nil
}

func (m *MemoryStorage) touchExisting(id string) (model.SessionMeta, bool) {
	s := m.load(id)
	if s == nil {
		return model.SessionMeta{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.deleted {
		return model.SessionMeta{}, false
	}
	s.touchedAt = m.clock()
	return s.meta(id), true
}

func (m *MemoryStorage) EnsureStream(ctx context.Context, id string) (model.SessionMeta, error) {
	if err := checkArgs(ctx, id); err != nil {
		return model.SessionMeta{}, err
	}
	if meta, ok := m.touchExisting(id); ok {
		return meta, nil
	}
	m.createMu.Lock()
	defer m.createMu.Unlock()
	if meta, ok := m.touchExisting(id); ok {
		return meta, nil
	}
	now := m.clock()
	c := now.UTC()
	s := &stream{limits: m.retention, epoch: m.newEpoch(), state: model.StateIdle, createdAt: c, updatedAt: c, touchedAt: now}
	meta := s.meta(id)
	m.streams.Store(id, s)
	return meta, nil
}

func (m *MemoryStorage) Stream(ctx context.Context, id string) (model.SessionMeta, bool, error) {
	if err := checkArgs(ctx, id); err != nil {
		return model.SessionMeta{}, false, err
	}
	s := m.load(id)
	if s == nil {
		return model.SessionMeta{}, false, nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.deleted {
		return model.SessionMeta{}, false, nil
	}
	return s.meta(id), true, nil
}

func (m *MemoryStorage) Append(ctx context.Context, id string, e model.Entry) (model.PublishResult, []model.Event, model.SessionMeta, error) {
	s, err := m.lockStream(ctx, id)
	if err != nil {
		return model.PublishResult{}, nil, model.SessionMeta{}, err
	}
	defer s.mu.Unlock()
	res, evs, err := s.append(e, m.clock())
	if err != nil {
		return model.PublishResult{}, nil, model.SessionMeta{}, err
	}
	return res, evs, s.meta(id), nil
}

func (m *MemoryStorage) AppendCommand(ctx context.Context, id string, e model.Entry) (model.PublishResult, []model.Event, model.SessionMeta, error) {
	s, err := m.lockStream(ctx, id)
	if err != nil {
		return model.PublishResult{}, nil, model.SessionMeta{}, err
	}
	defer s.mu.Unlock()
	res, evs, err := s.appendCommand(e, m.clock())
	if err != nil {
		return model.PublishResult{}, nil, model.SessionMeta{}, err
	}
	return res, evs, s.meta(id), nil
}

func (m *MemoryStorage) RenewLease(ctx context.Context, id, runID string, ttl time.Duration) (model.SessionMeta, error) {
	s, err := m.lockStream(ctx, id)
	if err != nil {
		return model.SessionMeta{}, err
	}
	defer s.mu.Unlock()
	if s.runStart == 0 {
		return model.SessionMeta{}, ErrNoActiveRun
	}
	if runID == "" || runID != s.runID {
		return model.SessionMeta{}, ErrRunMismatch
	}
	now := m.clock()
	s.lease, s.leaseUntil, s.touchedAt = ttl, now.Add(ttl), now
	return s.meta(id), nil
}

func (m *MemoryStorage) ReadAfter(ctx context.Context, id string, seq uint64) ([]model.Event, model.SessionMeta, error) {
	return m.read(ctx, id, seq, false)
}

func (m *MemoryStorage) ReadCommandsAfter(ctx context.Context, id string, seq uint64) ([]model.Event, model.SessionMeta, error) {
	return m.read(ctx, id, seq, true)
}

func (m *MemoryStorage) read(ctx context.Context, id string, seq uint64, commands bool) ([]model.Event, model.SessionMeta, error) {
	var out []model.Event
	var meta model.SessionMeta
	err := m.VisitAfter(ctx, id, seq, commands, func(sm model.SessionMeta, p1, p2 []model.Event) {
		meta = sm
		if len(p1) > 0 {
			out = make([]model.Event, len(p1)+len(p2))
			n := copy(out, p1)
			copy(out[n:], p2)
		}
	})
	return out, meta, err
}

func (m *MemoryStorage) VisitAfter(ctx context.Context, id string, seq uint64, commands bool, fn func(model.SessionMeta, []model.Event, []model.Event)) error {
	if err := checkArgs(ctx, id); err != nil {
		return err
	}
	s := m.load(id)
	if s == nil {
		return ErrStreamNotFound
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.deleted {
		return ErrStreamNotFound
	}
	log := &s.events
	if commands {
		log = &s.commands
	}
	p1, p2 := log.slicesAfter(seq)
	fn(s.meta(id), p1, p2)
	return nil
}

func (m *MemoryStorage) Touch(ctx context.Context, ids ...string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	now := m.clock()
	for _, id := range ids {
		if s := m.load(id); s != nil {
			s.mu.Lock()
			if !s.deleted {
				s.touchedAt = now
			}
			s.mu.Unlock()
		}
	}
	return nil
}

func (m *MemoryStorage) Sweep(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	now := m.clock()
	m.streams.Range(func(k, v any) bool {
		id, okID := k.(string)
		s, okS := v.(*stream)
		if !okID || !okS {
			return true
		}
		s.mu.Lock()
		expired := !s.deleted && now.Sub(s.touchedAt) > s.limits.MetaTTL
		if !s.deleted && !expired {
			s.evict(now)
		}
		s.mu.Unlock()
		if expired {
			m.dropIfExpired(id, s, now)
		}
		return true
	})
	return nil
}

func (m *MemoryStorage) dropIfExpired(id string, s *stream, now time.Time) {
	m.createMu.Lock()
	defer m.createMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.deleted || now.Sub(s.touchedAt) <= s.limits.MetaTTL {
		return
	}
	s.deleted = true
	m.streams.Delete(id)
}

func (m *MemoryStorage) List(ctx context.Context) ([]model.SessionMeta, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var out []model.SessionMeta
	m.streams.Range(func(k, v any) bool {
		id, okID := k.(string)
		s, okS := v.(*stream)
		if !okID || !okS {
			return true
		}
		s.mu.RLock()
		if !s.deleted {
			out = append(out, s.meta(id))
		}
		s.mu.RUnlock()
		return true
	})
	slices.SortFunc(out, func(a, b model.SessionMeta) int {
		return cmp.Or(a.CreatedAt.Compare(b.CreatedAt), cmp.Compare(a.SessionID, b.SessionID))
	})
	return out, nil
}
