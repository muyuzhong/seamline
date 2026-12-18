package hotwindow

import (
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
	ErrStreamNotFound         = errors.New("hotwindow: session stream not found")
	ErrActiveRunQuotaExceeded = errors.New("hotwindow: active run would exceed MaxActiveRunBytes")
	ErrActiveRunExists        = errors.New("hotwindow: a run is already active")
	ErrNoActiveRun            = errors.New("hotwindow: no active run")
	ErrRunMismatch            = errors.New("hotwindow: run_id is not the active run")
	ErrRunNotInterruptible    = errors.New("hotwindow: the active run has no run_id and cannot be interrupted")
	preemptedPayload          = json.RawMessage(`{"reason":"preempted"}`)
	idleTimeoutPayload        = json.RawMessage(`{"reason":"idle_timeout"}`)
	workerLostPayload         = json.RawMessage(`{"reason":"worker_lost"}`)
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
		Append(ctx context.Context, sessionID string, e model.PublishRequest) (model.PublishResult, error)
		AppendCommand(ctx context.Context, sessionID string, e model.PublishRequest) (model.PublishResult, error)
		Read(ctx context.Context, sessionID string, commands bool, afterSeq uint64, limit int, dst []model.RawEvent) (model.Window, []model.RawEvent, <-chan struct{}, error)
		RenewLease(ctx context.Context, sessionID, runID string, ttl time.Duration) (model.Lease, error)
		SealExpiredRuns(ctx context.Context, idleTimeout time.Duration) error
		Touch(ctx context.Context, sessionIDs ...string) error
		Sweep(ctx context.Context) error
		List(ctx context.Context) ([]model.SessionMeta, error)
	}
	idemExpiry struct {
		key       string
		expiresAt time.Time
	}
	mark struct {
		ev, cmd uint64
		active  bool
	}
	record struct {
		createdAt time.Time
		size      int64
		raw       []byte
	}
	orderedLog struct {
		top                   uint64
		buf                   []record // length is 0 or a power of 2
		head, count, idemHead int
		bytes                 int64
		idem                  map[string]uint64
		idemQ                 []idemExpiry
		wake                  chan struct{}
	}
	run struct {
		id         string
		start      uint64 // zero when inactive, even anonymous runs have a start sequence
		bytes      int64
		lease      time.Duration
		leaseUntil time.Time
	}
	stream struct {
		mu                              sync.RWMutex
		wakeMu                          sync.Mutex // lets RLock readers create a wake channel; writers hold mu exclusively and skip it
		deleted                         bool
		limits                          *Retention
		epoch                           string
		events, commands                orderedLog
		state                           model.SessionState
		run                             run
		lastStart, lastEnd              uint64
		lastEndedAt                     time.Time
		createdAt, updatedAt, touchedAt time.Time
	}
	MemoryStorage struct {
		createMu  sync.Mutex // serializes stream creation and MetaTTL deletion; lock order: createMu -> stream.mu
		streams   sync.Map   // map[string]*stream
		active    sync.Map   // map[string]*stream with an active run
		retention *Retention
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

func (r Retention) Normalized() Retention {
	return Retention{
		HistoryTTL: posOr(r.HistoryTTL, DefaultHistoryTTL), MaxHistoryBytes: posOr(r.MaxHistoryBytes, DefaultMaxHistoryBytes),
		MaxActiveRunBytes: posOr(r.MaxActiveRunBytes, DefaultMaxActiveRunBytes), MetaTTL: posOr(r.MetaTTL, DefaultMetaTTL),
		IdempotencyWindow: posOr(r.IdempotencyWindow, DefaultIdempotencyWindow),
	}
}

func EntrySize(e model.PublishRequest) int64 {
	return int64(len(e.Payload)+len(e.Type)+len(e.RunID)) + eventOverheadBytes
}

func (l *orderedLog) earliest() uint64 {
	// Only the head is trimmed, so the retained records are a contiguous suffix.
	return l.top - uint64(l.count) + 1
}

func (l *orderedLog) push(epoch string, e model.PublishRequest, size int64, now time.Time) uint64 {
	ev := model.Event{Seq: l.top + 1, Epoch: epoch, Type: e.Type, RunID: e.RunID, Payload: e.Payload, CreatedAt: now.UTC()}
	if l.count == len(l.buf) {
		l.grow()
	}
	raw := model.AppendEventJSON(nil, &ev)
	l.buf[(l.head+l.count)&(len(l.buf)-1)] = record{createdAt: ev.CreatedAt, size: size, raw: raw}
	l.count++
	l.top = ev.Seq
	l.bytes += size
	return ev.Seq
}

func (l *orderedLog) grow() {
	next := make([]record, max(len(l.buf)*2, minLogCap))
	// We only grow a full ring. Copy both parts in sequence order.
	n := copy(next, l.buf[l.head:])
	copy(next[n:], l.buf[:l.head])
	l.buf, l.head = next, 0
}

func (l *orderedLog) shift() {
	r := &l.buf[l.head]
	l.bytes -= r.size
	*r = record{}
	l.head = (l.head + 1) & (len(l.buf) - 1)
	l.count--
	if l.count == 0 {
		l.head = 0
		if len(l.buf) > 64 {
			l.buf = nil
		}
	}
}

func (l *orderedLog) appendAfter(dst []model.RawEvent, seq uint64, limit int) []model.RawEvent {
	if limit <= 0 || l.count == 0 || seq >= l.top {
		return dst
	}
	first := l.earliest()
	skip := int(max(seq+1, first) - first)
	n := min(limit, l.count-skip)
	dst = slices.Grow(dst, n)
	for i := skip; i < skip+n; i++ {
		r := &l.buf[(l.head+i)&(len(l.buf)-1)]
		dst = append(dst, model.RawEvent{Seq: first + uint64(i), JSON: r.raw})
	}
	return dst
}

func (l *orderedLog) takeWake(prevTop uint64) chan struct{} {
	if l.top == prevTop {
		return nil
	}
	ch := l.wake
	l.wake = nil
	return ch
}

func (l *orderedLog) lookupIdem(key string, now time.Time) (uint64, bool) {
	if key == "" {
		return 0, false
	}
	// Writes sample the monotonic clock under lock. With one TTL, keys expire in order.
	l.pruneIdem(now)
	seq, ok := l.idem[key]
	return seq, ok
}

func (l *orderedLog) pruneIdem(now time.Time) {
	for l.idemHead < len(l.idemQ) && !now.Before(l.idemQ[l.idemHead].expiresAt) {
		delete(l.idem, l.idemQ[l.idemHead].key)
		l.idemQ[l.idemHead] = idemExpiry{}
		l.idemHead++
	}
	if l.idemHead > 0 && l.idemHead*2 >= len(l.idemQ) {
		l.idemQ = slices.Delete(l.idemQ, 0, l.idemHead)
		l.idemHead = 0
	}
}

func (l *orderedLog) rememberIdem(key string, seq uint64, now time.Time, ttl time.Duration) {
	if key == "" {
		return
	}
	if l.idem == nil {
		l.idem = make(map[string]uint64)
	}
	l.idem[key] = seq
	l.idemQ = append(l.idemQ, idemExpiry{key: key, expiresAt: now.Add(ttl)})
}

func (r *run) leaseInfo() model.Lease {
	return model.Lease{TTLMs: r.lease.Milliseconds(), ExpiresAt: r.leaseUntil.UTC()}
}

func (s *stream) meta(id string) model.SessionMeta {
	m := model.SessionMeta{
		SessionID: id, Epoch: s.epoch, State: s.state, EarliestSeq: s.events.earliest(), LatestSeq: s.events.top,
		CommandEarliestSeq: s.commands.earliest(), CommandLatestSeq: s.commands.top, CreatedAt: s.createdAt, UpdatedAt: s.updatedAt,
	}
	m.ActiveRunStartSeq, m.ActiveRunID = s.run.start, s.run.id
	if !s.run.leaseUntil.IsZero() {
		lease := s.run.leaseInfo()
		m.Lease = &lease
	}
	return m
}

func (s *stream) mark() mark {
	return mark{s.events.top, s.commands.top, s.run.start != 0}
}

func (s *stream) fits(size int64) bool {
	return s.run.bytes+s.commands.bytes+size <= s.limits.MaxActiveRunBytes
}

func (s *stream) seal(now time.Time, idleTimeout time.Duration) {
	if s.run.start == 0 {
		return
	}
	deadline, reason := s.run.leaseUntil, workerLostPayload
	if deadline.IsZero() {
		deadline, reason = s.updatedAt.Add(idleTimeout), idleTimeoutPayload
	}
	if !now.Before(deadline) {
		s.end(model.PublishRequest{Type: model.TypeRunFailed, RunID: s.run.id, Payload: reason}, now)
	}
}

func (s *stream) log(commands bool) *orderedLog {
	if commands {
		return &s.commands
	}
	return &s.events
}

func (s *stream) waiter(l *orderedLog) <-chan struct{} {
	s.wakeMu.Lock()
	defer s.wakeMu.Unlock()
	if l.wake == nil {
		l.wake = make(chan struct{})
	}
	return l.wake
}

func (s *stream) append(e model.PublishRequest, command bool, now time.Time) (model.PublishResult, error) {
	log := s.log(command)
	if seq, ok := log.lookupIdem(e.IdempotencyKey, now); ok {
		s.touchedAt = now
		return model.PublishResult{Epoch: s.epoch, Seq: seq, Deduplicated: true}, nil
	}
	var seq uint64
	var err error
	if command {
		seq, err = s.appendCommand(e, now)
	} else {
		seq, err = s.appendEvent(e, now)
	}
	if err != nil {
		return model.PublishResult{}, err
	}
	log.rememberIdem(e.IdempotencyKey, seq, now, s.limits.IdempotencyWindow)
	return model.PublishResult{Epoch: s.epoch, Seq: seq}, nil
}

func (s *stream) appendEvent(e model.PublishRequest, now time.Time) (uint64, error) {
	if e.Type == model.TypeRunStarted {
		return s.start(e, now)
	}
	_, terminal := model.TerminalState(e.Type)
	switch {
	case s.run.start == 0:
		if e.RunID != "" || terminal {
			return 0, ErrNoActiveRun
		}
	case e.RunID != s.run.id:
		return 0, ErrRunMismatch
	case terminal:
		return s.end(e, now), nil
	case !s.fits(EntrySize(e)):
		return 0, ErrActiveRunQuotaExceeded
	case !s.run.leaseUntil.IsZero():
		s.run.leaseUntil = now.Add(s.run.lease)
	}
	return s.push(e, now), nil
}

func (s *stream) start(e model.PublishRequest, now time.Time) (uint64, error) {
	if s.run.start != 0 {
		if e.RunPolicy != model.RunPolicyInterrupt || e.RunID == s.run.id {
			return 0, ErrActiveRunExists
		}
		if s.run.id == "" {
			return 0, ErrRunNotInterruptible
		}
	}
	// Check the new run's quota before interrupting the old one.
	if EntrySize(e) > s.limits.MaxActiveRunBytes {
		return 0, ErrActiveRunQuotaExceeded
	}
	if s.run.start != 0 {
		s.end(model.PublishRequest{Type: model.TypeRunInterrupted, RunID: s.run.id, Payload: preemptedPayload}, now)
	}
	s.state = model.StateRunning
	s.run = run{id: e.RunID, start: s.events.top + 1}
	return s.push(e, now), nil
}

func (s *stream) end(e model.PublishRequest, now time.Time) uint64 {
	seq := s.push(e, now)
	s.lastStart, s.lastEnd, s.lastEndedAt = s.run.start, seq, now
	s.state, _ = model.TerminalState(e.Type)
	s.run = run{}
	// Preserve command sequence numbers and deduplication across runs.
	s.commands.buf, s.commands.head, s.commands.count, s.commands.bytes = nil, 0, 0, 0
	return seq
}

func (s *stream) push(e model.PublishRequest, now time.Time) uint64 {
	size := EntrySize(e)
	if s.run.start != 0 {
		s.run.bytes += size
	}
	s.updatedAt, s.touchedAt = now.UTC(), now
	return s.events.push(s.epoch, e, size, now)
}

func (s *stream) appendCommand(e model.PublishRequest, now time.Time) (uint64, error) {
	if s.run.start == 0 {
		return 0, ErrNoActiveRun
	}
	if e.RunID != "" && e.RunID != s.run.id {
		return 0, ErrRunMismatch
	}
	e.RunID = s.run.id
	size := EntrySize(e)
	if e.Type != model.TypeCancel && !s.fits(size) {
		return 0, ErrActiveRunQuotaExceeded
	}
	s.touchedAt = now
	return s.commands.push(s.epoch, e, size, now), nil
}

func (s *stream) evict(now time.Time) {
	for s.events.count > 0 && s.evictable(now) {
		s.events.shift()
	}
	s.events.pruneIdem(now)
	s.commands.pruneIdem(now)
}

func (s *stream) evictable(now time.Time) bool {
	l := &s.events
	seq := l.earliest()
	if start := s.run.start; start != 0 && seq >= start {
		return false
	}
	if s.lastEnd != 0 && seq >= s.lastStart && seq <= s.lastEnd {
		return now.Sub(s.lastEndedAt) >= s.limits.HistoryTTL
	}
	return now.Sub(l.buf[l.head].createdAt) >= s.limits.HistoryTTL ||
		(l.bytes-s.run.bytes > s.limits.MaxHistoryBytes && l.count > 1)
}

func WithRetention(r Retention) Option {
	r = r.Normalized()
	return func(m *MemoryStorage) { m.retention = &r }
}
func WithClock(fn func() time.Time) Option    { return func(m *MemoryStorage) { m.clock = fn } }
func WithEpochSource(fn func() string) Option { return func(m *MemoryStorage) { m.newEpoch = fn } }

var _ Storage = (*MemoryStorage)(nil)

func NewMemoryStorage(opts ...Option) *MemoryStorage {
	defaults := Retention{}.Normalized()
	m := &MemoryStorage{
		retention: &defaults, clock: time.Now,
		newEpoch: func() string { var b [6]byte; _, _ = rand.Read(b[:]); return hex.EncodeToString(b[:]) },
	}
	for _, opt := range opts {
		opt(m)
	}
	return m
}

func (m *MemoryStorage) load(id string) *stream {
	if v, ok := m.streams.Load(id); ok {
		s, _ := v.(*stream)
		return s
	}
	return nil
}

func (m *MemoryStorage) lockStream(ctx context.Context, id string) (*stream, error) {
	if err := ctx.Err(); err != nil {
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
	if err := ctx.Err(); err != nil {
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
	if err := ctx.Err(); err != nil {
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

func (m *MemoryStorage) Append(ctx context.Context, id string, e model.PublishRequest) (model.PublishResult, error) {
	return m.write(ctx, id, e, false)
}

func (m *MemoryStorage) AppendCommand(ctx context.Context, id string, e model.PublishRequest) (model.PublishResult, error) {
	return m.write(ctx, id, e, true)
}

func (m *MemoryStorage) write(ctx context.Context, id string, e model.PublishRequest, command bool) (model.PublishResult, error) {
	payload, err := model.SingleLinePayload(e.Payload)
	if err != nil {
		return model.PublishResult{}, err
	}
	e.Payload = payload
	s, err := m.lockStream(ctx, id)
	if err != nil {
		return model.PublishResult{}, err
	}
	now, before := m.clock(), s.mark()
	res, err := s.append(e, command, now)
	m.release(id, s, before, now)
	return res, err
}

func (m *MemoryStorage) release(id string, s *stream, before mark, now time.Time) {
	s.evict(now)
	if active := s.run.start != 0; active != before.active {
		if active {
			m.active.Store(id, s)
		} else {
			m.active.Delete(id)
		}
	}
	wakes := [2]chan struct{}{s.events.takeWake(before.ev), s.commands.takeWake(before.cmd)}
	s.mu.Unlock()
	for _, ch := range wakes {
		if ch != nil {
			close(ch)
		}
	}
}

func (m *MemoryStorage) RenewLease(ctx context.Context, id, runID string, ttl time.Duration) (model.Lease, error) {
	s, err := m.lockStream(ctx, id)
	if err != nil {
		return model.Lease{}, err
	}
	defer s.mu.Unlock()
	if s.run.start == 0 {
		return model.Lease{}, ErrNoActiveRun
	}
	if runID == "" || runID != s.run.id {
		return model.Lease{}, ErrRunMismatch
	}
	now := m.clock()
	s.run.lease, s.run.leaseUntil, s.touchedAt = ttl, now.Add(ttl), now
	return s.run.leaseInfo(), nil
}

func (m *MemoryStorage) SealExpiredRuns(ctx context.Context, idleTimeout time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.active.Range(func(k, v any) bool {
		id, _ := k.(string)
		s, _ := v.(*stream)
		m.sealIfExpired(id, s, idleTimeout)
		return true
	})
	return nil
}

func (m *MemoryStorage) sealIfExpired(id string, s *stream, idleTimeout time.Duration) {
	s.mu.Lock()
	if s.deleted {
		s.mu.Unlock()
		return
	}
	now, before := m.clock(), s.mark()
	s.seal(now, idleTimeout)
	m.release(id, s, before, now)
}

func (m *MemoryStorage) Read(ctx context.Context, id string, commands bool, after uint64, limit int, dst []model.RawEvent) (model.Window, []model.RawEvent, <-chan struct{}, error) {
	if err := ctx.Err(); err != nil {
		return model.Window{}, dst, nil, err
	}
	s := m.load(id)
	if s == nil {
		return model.Window{}, dst, nil, ErrStreamNotFound
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.deleted {
		return model.Window{}, dst, nil, ErrStreamNotFound
	}
	l := s.log(commands)
	w := model.Window{Epoch: s.epoch, EarliestSeq: l.earliest(), LatestSeq: l.top, ActiveRunStartSeq: s.run.start}
	n := len(dst)
	dst = l.appendAfter(dst, after, limit)
	last := after
	if len(dst) > n {
		last = dst[len(dst)-1].Seq
	}
	if limit <= 0 || last < l.top {
		return w, dst, nil, nil
	}
	return w, dst, s.waiter(l), nil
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

func (s *stream) canDrop(now time.Time) bool {
	return !s.deleted && s.run.start == 0 && now.Sub(s.touchedAt) > s.limits.MetaTTL
}

func (m *MemoryStorage) Sweep(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	now := m.clock()
	m.streams.Range(func(k, v any) bool {
		id, _ := k.(string)
		s, _ := v.(*stream)
		s.mu.Lock()
		expired := s.canDrop(now)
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
	if !s.canDrop(now) {
		return
	}
	s.deleted = true
	m.streams.Delete(id)
	for _, l := range [2]*orderedLog{&s.events, &s.commands} {
		if l.wake != nil {
			close(l.wake)
			l.wake = nil
		}
	}
}

func (m *MemoryStorage) List(ctx context.Context) ([]model.SessionMeta, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var out []model.SessionMeta
	m.streams.Range(func(k, v any) bool {
		id, _ := k.(string)
		s, _ := v.(*stream)
		s.mu.RLock()
		if !s.deleted {
			out = append(out, s.meta(id))
		}
		s.mu.RUnlock()
		return true
	})
	model.SortSessions(out)
	return out, nil
}
