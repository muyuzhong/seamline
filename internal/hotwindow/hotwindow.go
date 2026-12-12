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
	parentEndedPayload        = json.RawMessage(`{"reason":"parent_ended"}`)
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
	run struct {
		id                    string
		parent                *run
		index                 int // position in stream.runs
		start                 uint64
		pending               []string
		lease                 time.Duration
		leaseUntil, updatedAt time.Time
	}
	stream struct {
		mu                              sync.RWMutex
		wakeMu                          sync.Mutex // lets RLock readers create a wake channel; writers hold mu exclusively and skip it
		deleted                         bool
		limits                          Retention
		epoch                           string
		events, commands                orderedLog
		state                           model.SessionState
		runs                            []*run          // runs[0] is the root and every run follows its parent
		subRuns                         map[string]*run // indexed by ID only for non-root runs
		lastStart, lastEnd              uint64
		runBytes                        int64
		queue                           []*ticket
		lastEndedAt                     time.Time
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

func (r Retention) Normalized() Retention {
	return Retention{
		HistoryTTL: posOr(r.HistoryTTL, DefaultHistoryTTL), MaxHistoryBytes: posOr(r.MaxHistoryBytes, DefaultMaxHistoryBytes),
		MaxActiveRunBytes: posOr(r.MaxActiveRunBytes, DefaultMaxActiveRunBytes), MetaTTL: posOr(r.MetaTTL, DefaultMetaTTL),
		IdempotencyWindow: posOr(r.IdempotencyWindow, DefaultIdempotencyWindow),
	}
}

func EntrySize(e model.Entry) int64 {
	return int64(len(e.Payload)+len(e.Type)+len(e.RunID)+len(e.ParentRunID)+len(e.InterruptID)) + eventOverheadBytes
}

func (l *orderedLog) earliest() uint64 {
	if l.count > 0 {
		return l.buf[l.head].seq
	}
	return l.top + 1
}

func (l *orderedLog) push(epoch string, e model.Entry, size int64, now time.Time) uint64 {
	ev := model.Event{Seq: l.top + 1, Epoch: epoch, Type: e.Type, RunID: e.RunID, ParentRunID: e.ParentRunID, InterruptID: e.InterruptID, Payload: e.Payload, CreatedAt: now.UTC()}
	if l.count == len(l.buf) {
		l.grow()
	}
	raw := model.AppendEventJSON(nil, &ev)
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
	end := min(l.count, skip+limit)
	if end > skip {
		dst = slices.Grow(dst, end-skip)
	}
	for i := skip; i < end; i++ {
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

func (r *run) leaseInfo() model.Lease {
	return model.Lease{TTLMs: r.lease.Milliseconds(), ExpiresAt: r.leaseUntil.UTC()}
}

func (s *stream) meta(id string) model.SessionMeta {
	m := model.SessionMeta{
		SessionID: id, Epoch: s.epoch, State: s.state, EarliestSeq: s.events.earliest(), LatestSeq: s.events.top,
		CommandEarliestSeq: s.commands.earliest(), CommandLatestSeq: s.commands.top, CreatedAt: s.createdAt, UpdatedAt: s.updatedAt,
	}
	m.SubRuns = slices.Grow(m.SubRuns, max(0, len(s.runs)-1))
	for i, r := range s.runs {
		var lease *model.Lease
		if !r.leaseUntil.IsZero() {
			v := r.leaseInfo()
			lease = &v
		}
		m.PendingInterruptIDs = append(m.PendingInterruptIDs, r.pending...)
		if i == 0 {
			m.ActiveRunStartSeq, m.ActiveRunID, m.Lease = r.start, r.id, lease
		} else {
			m.SubRuns = append(m.SubRuns, model.SubRun{RunID: r.id, ParentRunID: r.parent.id, StartSeq: r.start, Lease: lease})
		}
	}
	if len(m.PendingInterruptIDs) > 0 {
		m.State = model.StateWaitingApproval
	}
	m.QueuedRunIDs = slices.Grow(m.QueuedRunIDs, len(s.queue))
	for _, t := range s.queue {
		m.QueuedRunIDs = append(m.QueuedRunIDs, t.entry.RunID)
	}
	return m
}

func (s *stream) mark() mark { return mark{s.events.top, s.commands.top, len(s.runs) > 0} }

func (s *stream) rootStart() uint64 {
	if len(s.runs) == 0 {
		return 0
	}
	return s.runs[0].start
}

func (s *stream) find(id string) *run {
	if len(s.runs) > 0 && s.runs[0].id == id {
		return s.runs[0]
	}
	return s.subRuns[id]
}

func (s *stream) holder(interruptID string) *run {
	for _, r := range s.runs {
		if slices.Contains(r.pending, interruptID) {
			return r
		}
	}
	return nil
}

func (s *stream) subtree(r *run) []*run {
	if r == s.runs[0] {
		return s.runs
	}
	tree := []*run{r}
	inTree := make([]bool, len(s.runs))
	inTree[r.index] = true
	for _, c := range s.runs[r.index+1:] {
		if inTree[c.parent.index] {
			inTree[c.index] = true
			tree = append(tree, c)
		}
	}
	return tree
}

func (s *stream) fits(size int64) bool {
	return s.runBytes+s.commands.bytes+size <= s.limits.MaxActiveRunBytes
}

func (t *ticket) settle(res model.PublishResult, err error) {
	t.res, t.err = res, err
	close(t.done)
}

func (s *stream) enqueue(e model.Entry) (*ticket, error) {
	if s.find(e.RunID) != nil {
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
	for len(s.runs) == 0 && len(s.queue) > 0 {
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

func (r *run) expired(now time.Time, idleTimeout time.Duration) bool {
	if !r.leaseUntil.IsZero() {
		return !now.Before(r.leaseUntil)
	}
	return !now.Before(r.updatedAt.Add(idleTimeout))
}

func (r *run) failure() model.Entry {
	reason := idleTimeoutPayload
	if !r.leaseUntil.IsZero() {
		reason = workerLostPayload
	}
	return model.Entry{Type: model.TypeRunFailed, RunID: r.id, Payload: reason}
}

func (s *stream) seal(now time.Time, idleTimeout time.Duration) {
	first := slices.IndexFunc(s.runs, func(r *run) bool { return r.expired(now, idleTimeout) })
	if first < 0 {
		return
	}
	if first == 0 {
		root := s.runs[0]
		s.end(root, root.failure(), now)
		return
	}

	// Parents precede children. Group by the first expired ancestor, then
	// finish each group in start order even when their descendants interleave.
	type group struct {
		root        int // zero means the branch is still live
		descendants []*run
	}
	groups := make([]group, len(s.runs))
	groups[first].root = first
	for _, r := range s.runs[first+1:] {
		if root := groups[r.parent.index].root; root != 0 {
			groups[r.index].root = root
			groups[root].descendants = append(groups[root].descendants, r)
		} else if r.expired(now, idleTimeout) {
			groups[r.index].root = r.index
		}
	}
	for _, r := range s.runs[first:] {
		if g := &groups[r.index]; g.root == r.index {
			s.pushEnd(g.descendants, r.failure(), now)
		}
	}
	s.compactRuns()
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

func (s *stream) target(runID string) (*run, error) {
	if len(s.runs) == 0 {
		return nil, ErrNoActiveRun
	}
	if runID == "" {
		return s.runs[0], nil
	}
	if r := s.find(runID); r != nil {
		return r, nil
	}
	return nil, ErrRunMismatch
}

func (s *stream) validateRunStart(e model.Entry) error {
	if e.ParentRunID != "" {
		switch {
		case len(s.runs) == 0:
			return ErrNoActiveRun
		case s.find(e.ParentRunID) == nil:
			return ErrRunMismatch
		case s.find(e.RunID) != nil:
			return ErrActiveRunExists
		}
		return nil
	}
	if len(s.runs) == 0 {
		return nil
	}
	switch root := s.runs[0]; {
	case e.RunPolicy != model.RunPolicyInterrupt || e.RunID == root.id:
		return ErrActiveRunExists
	case root.id == "":
		return ErrRunNotInterruptible
	case EntrySize(e) > s.limits.MaxActiveRunBytes:
		return ErrActiveRunQuotaExceeded
	}
	return nil
}

func (s *stream) validateAppend(e model.Entry) (*run, error) {
	switch {
	case e.Type == model.TypeRunStarted:
		return nil, s.validateRunStart(e)
	case len(s.runs) > 0:
		r := s.find(e.RunID)
		if r == nil {
			return nil, ErrRunMismatch
		}
		if e.Type == model.TypeApprovalRequested {
			if h := s.holder(e.InterruptID); h != nil && h != r {
				return nil, ErrRunMismatch
			}
		}
		return r, nil
	case e.RunID != "" || model.IsLifecycleEvent(e.Type):
		return nil, ErrNoActiveRun
	}
	return nil, nil
}

func (s *stream) append(e model.Entry, now time.Time) (model.PublishResult, error) {
	if seq, ok := s.events.lookupIdem(e.IdempotencyKey, now); ok {
		s.touchedAt = now
		return model.PublishResult{Epoch: s.epoch, Seq: seq, Deduplicated: true}, nil
	}
	r, err := s.validateAppend(e)
	if err != nil {
		return model.PublishResult{}, err
	}
	var seq uint64
	_, terminal := model.TerminalState(e.Type)
	switch {
	case terminal:
		seq = s.end(r, e, now)
	case e.Type == model.TypeRunStarted:
		seq, err = s.start(e, now)
	default:
		seq, err = s.commit(r, e, now)
	}
	if err != nil {
		return model.PublishResult{}, err
	}
	s.events.rememberIdem(e.IdempotencyKey, seq, now, posOr(e.IdempotencyTTL, s.limits.IdempotencyWindow))
	return model.PublishResult{Epoch: s.epoch, Seq: seq}, nil
}

func (s *stream) start(e model.Entry, now time.Time) (uint64, error) {
	if e.ParentRunID == "" && len(s.runs) > 0 {
		root := s.runs[0]
		s.end(root, model.Entry{Type: model.TypeRunInterrupted, RunID: root.id, Payload: preemptedPayload}, now)
	}
	if !s.fits(EntrySize(e)) {
		return 0, ErrActiveRunQuotaExceeded
	}
	r := &run{id: e.RunID, index: len(s.runs), updatedAt: now}
	if e.ParentRunID == "" {
		s.state = model.StateRunning
	} else {
		if s.subRuns == nil {
			s.subRuns = make(map[string]*run)
		}
		r.parent = s.find(e.ParentRunID)
		s.subRuns[r.id] = r
	}
	s.runs = append(s.runs, r)
	r.start = s.push(e, now)
	return r.start, nil
}

func (s *stream) commit(r *run, e model.Entry, now time.Time) (uint64, error) {
	if r == nil {
		return s.push(e, now), nil
	}
	if !s.fits(EntrySize(e)) {
		return 0, ErrActiveRunQuotaExceeded
	}
	if e.Type == model.TypeApprovalRequested && !slices.Contains(r.pending, e.InterruptID) {
		r.pending = append(r.pending, e.InterruptID)
	}
	if !r.leaseUntil.IsZero() {
		r.leaseUntil = now.Add(r.lease)
	}
	r.updatedAt = now
	return s.push(e, now), nil
}

func (s *stream) pushEnd(descendants []*run, e model.Entry, now time.Time) uint64 {
	for _, c := range slices.Backward(descendants) {
		s.push(model.Entry{Type: model.TypeRunInterrupted, RunID: c.id, Payload: parentEndedPayload}, now)
		delete(s.subRuns, c.id)
	}
	delete(s.subRuns, e.RunID)
	return s.push(e, now)
}

func (s *stream) compactRuns() {
	keep := s.runs[:1]
	for _, r := range s.runs[1:] {
		if s.subRuns[r.id] != nil {
			r.index = len(keep)
			keep = append(keep, r)
		}
	}
	clear(s.runs[len(keep):])
	s.runs = keep
}

func (s *stream) end(r *run, e model.Entry, now time.Time) uint64 {
	seq := s.pushEnd(s.subtree(r)[1:], e, now)
	if r != s.runs[0] {
		s.compactRuns()
		return seq
	}
	clear(s.runs)
	s.runs, s.subRuns = s.runs[:0], nil
	s.state, _ = model.TerminalState(e.Type)
	s.lastStart, s.lastEnd, s.lastEndedAt, s.runBytes = r.start, seq, now, 0
	s.commands.buf, s.commands.head, s.commands.count, s.commands.bytes = nil, 0, 0, 0
	return seq
}

func (s *stream) push(e model.Entry, now time.Time) uint64 {
	size := EntrySize(e)
	if len(s.runs) > 0 {
		s.runBytes += size
	}
	s.updatedAt, s.touchedAt = now.UTC(), now
	return s.events.push(s.epoch, e, size, now)
}

func (s *stream) commandTarget(e model.Entry) (*run, error) {
	if e.Type != model.TypeApprovalResolved {
		return s.target(e.RunID)
	}
	h := s.holder(e.InterruptID)
	if e.RunID == "" && h != nil {
		return h, nil
	}
	r, err := s.target(e.RunID)
	if err == nil && r != h {
		return nil, ErrApprovalNotPending
	}
	return r, err
}

func (s *stream) appendCommand(e model.Entry, now time.Time) (model.PublishResult, error) {
	if seq, ok := s.commands.lookupIdem(e.IdempotencyKey, now); ok {
		s.touchedAt = now
		return model.PublishResult{Epoch: s.epoch, Seq: seq, Deduplicated: true}, nil
	}
	r, err := s.commandTarget(e)
	if err != nil {
		return model.PublishResult{}, err
	}
	e.RunID = r.id
	if e.Type != model.TypeCancel && e.Type != model.TypeApprovalResolved && !s.fits(EntrySize(e)) {
		return model.PublishResult{}, ErrActiveRunQuotaExceeded
	}
	seq := s.commands.push(s.epoch, e, EntrySize(e), now)
	switch e.Type {
	case model.TypeApprovalResolved:
		r.pending = slices.DeleteFunc(r.pending, func(id string) bool { return id == e.InterruptID })
	case model.TypeCancel:
		for _, c := range s.subtree(r)[1:] {
			e.RunID = c.id
			s.commands.push(s.epoch, e, EntrySize(e), now)
		}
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
	if start := s.rootStart(); start != 0 && r.seq >= start {
		return false
	}
	if s.lastEnd != 0 && r.seq >= s.lastStart && r.seq <= s.lastEnd {
		return now.Sub(s.lastEndedAt) >= s.limits.HistoryTTL
	}
	return now.Sub(r.createdAt) >= s.limits.HistoryTTL ||
		(s.events.bytes-s.runBytes > s.limits.MaxHistoryBytes && s.events.count > 1)
}

func WithRetention(r Retention) Option {
	return func(m *MemoryStorage) { m.retention = r.Normalized() }
}
func WithClock(fn func() time.Time) Option    { return func(m *MemoryStorage) { m.clock = fn } }
func WithEpochSource(fn func() string) Option { return func(m *MemoryStorage) { m.newEpoch = fn } }

var _ Storage = (*MemoryStorage)(nil)

func NewMemoryStorage(opts ...Option) *MemoryStorage {
	m := &MemoryStorage{
		retention: Retention{}.Normalized(), clock: time.Now,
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
	s.evict(now)
	if active := len(s.runs) > 0; active != before.active {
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
	if len(s.runs) == 0 {
		return model.Lease{}, ErrNoActiveRun
	}
	r := s.find(runID)
	if runID == "" || r == nil {
		return model.Lease{}, ErrRunMismatch
	}
	now := m.clock()
	r.lease, r.leaseUntil, s.touchedAt = ttl, now.Add(ttl), now
	return r.leaseInfo(), nil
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
	s.seal(now, idleTimeout)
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
	w := model.Window{Epoch: s.epoch, EarliestSeq: l.earliest(), LatestSeq: l.top, ActiveRunStartSeq: s.rootStart()}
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
	// Count without locking individual streams. Concurrent changes only affect the capacity hint.
	total := 0
	m.streams.Range(func(_, _ any) bool {
		total++
		return true
	})
	out := slices.Grow([]model.SessionMeta(nil), total)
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
	model.SortSessions(out)
	return out, nil
}
