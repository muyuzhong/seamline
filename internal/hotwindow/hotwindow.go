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
		Append(ctx context.Context, sessionID string, e model.Entry) (model.PublishResult, error)
		AppendCommand(ctx context.Context, sessionID string, e model.Entry) (model.PublishResult, error)
		Read(ctx context.Context, sessionID string, commands bool, afterSeq uint64, limit int, dst []model.RawEvent) (model.Window, []model.RawEvent, <-chan struct{}, error)
		RenewLease(ctx context.Context, sessionID, runID string, ttl time.Duration) (model.Lease, error)
		SealExpiredRuns(ctx context.Context, idleTimeout time.Duration) error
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
	ticket struct {
		entry model.Entry
		done  chan struct{}
		res   model.PublishResult
		err   error
	}
	mark struct {
		ev, cmd uint64
		active  bool
	}
	record struct {
		seq       uint64
		createdAt time.Time
		size      int64
		raw       []byte
	}
	orderedLog struct {
		top                   uint64
		buf                   []record // length is 0 or a power of 2
		head, count, idemHead int
		bytes                 int64
		idem                  map[string]idemEntry
		idemQ                 []idemOrder
		wake                  chan struct{}
	}
	stream struct {
		mu                              sync.RWMutex
		wakeMu                          sync.Mutex // lets RLock readers create a wake channel; writers hold mu exclusively and skip it
		deleted                         bool
		limits                          Retention
		epoch, runID                    string
		events, commands                orderedLog
		state                           model.SessionState
		runStart, lastStart, lastEnd    uint64
		runBytes                        int64
		pending                         []string
		queue                           []*ticket
		lease                           time.Duration
		leaseUntil, lastEndedAt         time.Time
		createdAt, updatedAt, touchedAt time.Time
	}
	MemoryStorage struct {
		createMu  sync.Mutex // serializes stream creation and MetaTTL deletion; lock order: createMu -> stream.mu
		streams   sync.Map   // map[string]*stream
		active    sync.Map   // map[string]*stream with an active run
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
		return l.buf[l.head].seq
	}
	return l.top + 1
}

func (l *orderedLog) push(epoch string, e model.Entry, size int64, now time.Time) uint64 {
	ev := model.Event{Seq: l.top + 1, Epoch: epoch, Type: e.Type, RunID: e.RunID, InterruptID: e.InterruptID, Payload: e.Payload, CreatedAt: now.UTC()}
	if l.count == len(l.buf) {
		l.grow()
	}
	raw := model.AppendEventJSON(make([]byte, 0, size+int64(len(epoch))+128), &ev)
	l.buf[(l.head+l.count)&(len(l.buf)-1)] = record{seq: ev.Seq, createdAt: ev.CreatedAt, size: size, raw: raw}
	l.count++
	l.top = ev.Seq
	l.bytes += size
	return ev.Seq
}

func (l *orderedLog) grow() {
	next := make([]record, max(len(l.buf)*2, minLogCap))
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
	if l.count == 0 || seq >= l.top {
		return dst
	}
	skip := 0
	if first := l.buf[l.head].seq; seq >= first {
		skip = int(seq - first + 1)
	}
	for i := skip; i < min(l.count, skip+limit); i++ {
		r := &l.buf[(l.head+i)&(len(l.buf)-1)]
		dst = append(dst, model.RawEvent{Seq: r.seq, JSON: r.raw})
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
	var queued []string
	for _, t := range s.queue {
		queued = append(queued, t.entry.RunID)
	}
	var lease *model.Lease
	if !s.leaseUntil.IsZero() {
		lease = &model.Lease{TTLMs: s.lease.Milliseconds(), ExpiresAt: s.leaseUntil.UTC()}
	}
	return model.SessionMeta{
		SessionID: id, Epoch: s.epoch, State: state, EarliestSeq: s.events.earliest(), LatestSeq: s.events.top,
		ActiveRunStartSeq: s.runStart, ActiveRunID: s.runID, PendingInterruptIDs: slices.Clone(s.pending), QueuedRunIDs: queued, Lease: lease,
		CommandEarliestSeq: s.commands.earliest(), CommandLatestSeq: s.commands.top, CreatedAt: s.createdAt, UpdatedAt: s.updatedAt,
	}
}

func (s *stream) mark() mark { return mark{s.events.top, s.commands.top, s.runStart != 0} }

func (t *ticket) settle(res model.PublishResult, err error) {
	t.res, t.err = res, err
	close(t.done)
}

func (s *stream) enqueue(e model.Entry) (*ticket, error) {
	if e.RunID == s.runID {
		return nil, ErrActiveRunExists
	}
	t := &ticket{entry: e, done: make(chan struct{})}
	i := slices.IndexFunc(s.queue, func(q *ticket) bool { return q.entry.RunID == e.RunID })
	switch {
	case i < 0:
		s.queue = append(s.queue, t)
	case e.IdempotencyKey == "" || e.IdempotencyKey != s.queue[i].entry.IdempotencyKey:
		return nil, ErrActiveRunExists
	default:
		s.queue[i].settle(model.PublishResult{}, ErrActiveRunExists)
		s.queue[i] = t
	}
	return t, nil
}

func (s *stream) startQueued(now time.Time) {
	for s.runStart == 0 && len(s.queue) > 0 {
		t := s.queue[0]
		s.queue = slices.Delete(s.queue, 0, 1)
		t.settle(s.append(t.entry, now))
	}
}

func (s *stream) await(ctx context.Context, t *ticket) (model.PublishResult, error) {
	select {
	case <-t.done:
		return t.res, t.err
	case <-ctx.Done():
	}
	s.mu.Lock()
	i := slices.Index(s.queue, t)
	if i >= 0 {
		s.queue = slices.Delete(s.queue, i, i+1)
	}
	s.mu.Unlock()
	if i >= 0 {
		return model.PublishResult{}, ctx.Err()
	}
	<-t.done
	return t.res, t.err
}

func (s *stream) expired(now time.Time, idleTimeout time.Duration) (json.RawMessage, bool) {
	switch {
	case s.runStart == 0:
		return nil, false
	case !s.leaseUntil.IsZero():
		return workerLostPayload, !now.Before(s.leaseUntil)
	default:
		return idleTimeoutPayload, !now.Before(s.updatedAt.Add(idleTimeout))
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

func (s *stream) append(e model.Entry, now time.Time) (model.PublishResult, error) {
	if seq, ok := s.events.lookupIdem(e.IdempotencyKey, now); ok {
		s.touchedAt = now
		return model.PublishResult{Epoch: s.epoch, Seq: seq, Deduplicated: true}, nil
	}
	if err := s.validateAppend(e); err != nil {
		return model.PublishResult{}, err
	}
	if e.Type == model.TypeRunStarted && s.runStart != 0 {
		_, _ = s.commit(model.Entry{Type: model.TypeRunInterrupted, RunID: s.runID, Payload: preemptedPayload}, now)
	}
	seq, err := s.commit(e, now)
	if err != nil {
		return model.PublishResult{}, err
	}
	s.events.rememberIdem(e.IdempotencyKey, seq, now, posOr(e.IdempotencyTTL, s.limits.IdempotencyWindow))
	return model.PublishResult{Epoch: s.epoch, Seq: seq}, nil
}

func (s *stream) commit(e model.Entry, now time.Time) (uint64, error) {
	if s.runStart != 0 {
		e.RunID = s.runID
	}
	sz := sizeOf(e.Type, e.RunID, e.InterruptID, e.Payload)
	terminal, isTerminal := model.TerminalState(e.Type)
	over := s.runStart != 0 && !isTerminal && s.runBytes+sz+s.commands.bytes > s.limits.MaxActiveRunBytes
	if over || (s.runStart == 0 && e.Type == model.TypeRunStarted && sz > s.limits.MaxActiveRunBytes) {
		return 0, ErrActiveRunQuotaExceeded
	}
	seq := s.events.push(s.epoch, e, sz, now)
	switch {
	case s.runStart == 0 && e.Type == model.TypeRunStarted:
		s.state, s.runID, s.runStart, s.runBytes = model.StateRunning, e.RunID, seq, sz
	case s.runStart != 0 && isTerminal:
		s.state, s.lastStart, s.lastEnd, s.lastEndedAt = terminal, s.runStart, seq, now
		s.runID, s.runStart, s.runBytes, s.pending, s.lease, s.leaseUntil = "", 0, 0, nil, 0, time.Time{}
		s.commands.buf, s.commands.head, s.commands.count, s.commands.bytes = nil, 0, 0, 0
	case s.runStart != 0:
		s.runBytes += sz
		if e.Type == model.TypeApprovalRequested && !slices.Contains(s.pending, e.InterruptID) {
			s.pending = append(s.pending, e.InterruptID)
		}
		if !s.leaseUntil.IsZero() {
			s.leaseUntil = now.Add(s.lease)
		}
	}
	s.updatedAt, s.touchedAt = now.UTC(), now
	s.evict(now)
	return seq, nil
}

func (s *stream) appendCommand(e model.Entry, now time.Time) (model.PublishResult, error) {
	if seq, ok := s.commands.lookupIdem(e.IdempotencyKey, now); ok {
		s.touchedAt = now
		return model.PublishResult{Epoch: s.epoch, Seq: seq, Deduplicated: true}, nil
	}
	if err := s.target(e.RunID); err != nil {
		return model.PublishResult{}, err
	}
	if e.Type == model.TypeApprovalResolved && !slices.Contains(s.pending, e.InterruptID) {
		return model.PublishResult{}, ErrApprovalNotPending
	}
	e.RunID = s.runID
	sz := sizeOf(e.Type, e.RunID, e.InterruptID, e.Payload)
	if e.Type != model.TypeCancel && e.Type != model.TypeApprovalResolved && s.runBytes+s.commands.bytes+sz > s.limits.MaxActiveRunBytes {
		return model.PublishResult{}, ErrActiveRunQuotaExceeded
	}
	seq := s.commands.push(s.epoch, e, sz, now)
	if e.Type == model.TypeApprovalResolved {
		s.pending = slices.DeleteFunc(s.pending, func(id string) bool { return id == e.InterruptID })
	}
	s.commands.rememberIdem(e.IdempotencyKey, seq, now, posOr(e.IdempotencyTTL, s.limits.IdempotencyWindow))
	s.touchedAt = now
	return model.PublishResult{Epoch: s.epoch, Seq: seq}, nil
}

func (s *stream) evict(now time.Time) {
	for s.events.count > 0 && s.evictable(&s.events.buf[s.events.head], now) {
		s.events.shift()
	}
	s.events.pruneIdem(now)
	s.commands.pruneIdem(now)
}

func (s *stream) evictable(r *record, now time.Time) bool {
	if s.runStart != 0 && r.seq >= s.runStart {
		return false
	}
	if s.lastEnd != 0 && r.seq >= s.lastStart && r.seq <= s.lastEnd {
		return now.Sub(s.lastEndedAt) >= s.limits.HistoryTTL
	}
	return now.Sub(r.createdAt) >= s.limits.HistoryTTL ||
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

func (m *MemoryStorage) Append(ctx context.Context, id string, e model.Entry) (model.PublishResult, error) {
	return m.write(ctx, id, e, false)
}

func (m *MemoryStorage) AppendCommand(ctx context.Context, id string, e model.Entry) (model.PublishResult, error) {
	return m.write(ctx, id, e, true)
}

func (m *MemoryStorage) write(ctx context.Context, id string, e model.Entry, command bool) (model.PublishResult, error) {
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
	var (
		res model.PublishResult
		t   *ticket
	)
	if command {
		res, err = s.appendCommand(e, now)
	} else if res, err = s.append(e, now); e.RunPolicy == model.RunPolicyEnqueue && errors.Is(err, ErrActiveRunExists) {
		t, err = s.enqueue(e)
	}
	m.release(id, s, before, now)
	if t == nil {
		return res, err
	}
	return s.await(ctx, t)
}

func (m *MemoryStorage) release(id string, s *stream, before mark, now time.Time) {
	s.startQueued(now)
	if active := s.runStart != 0; active != before.active {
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
	if s.runStart == 0 {
		return model.Lease{}, ErrNoActiveRun
	}
	if runID == "" || runID != s.runID {
		return model.Lease{}, ErrRunMismatch
	}
	now := m.clock()
	s.lease, s.leaseUntil, s.touchedAt = ttl, now.Add(ttl), now
	return model.Lease{TTLMs: ttl.Milliseconds(), ExpiresAt: s.leaseUntil.UTC()}, nil
}

func (m *MemoryStorage) SealExpiredRuns(ctx context.Context, idleTimeout time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.active.Range(func(k, v any) bool {
		id, okID := k.(string)
		s, okS := v.(*stream)
		if okID && okS {
			m.sealIfExpired(id, s, idleTimeout)
		}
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
	if reason, ok := s.expired(now, idleTimeout); ok {
		_, _ = s.commit(model.Entry{Type: model.TypeRunFailed, Payload: reason}, now)
	}
	m.release(id, s, before, now)
}

func (m *MemoryStorage) Read(ctx context.Context, id string, commands bool, after uint64, limit int, dst []model.RawEvent) (model.Window, []model.RawEvent, <-chan struct{}, error) {
	if err := checkArgs(ctx, id); err != nil {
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
	w := model.Window{Epoch: s.epoch, EarliestSeq: l.earliest(), LatestSeq: l.top, ActiveRunStartSeq: s.runStart}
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
	m.active.Delete(id)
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
