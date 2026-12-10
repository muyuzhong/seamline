package broker

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/muyuzhong/seamline/internal/hotwindow"
	"github.com/muyuzhong/seamline/internal/model"
)

var (
	ErrInsufficientState      = errors.New("stream cursor fell behind the retained history")
	ErrInvalidInput           = errors.New("invalid publish request")
	ErrEventTooLarge          = errors.New("event payload exceeds the maximum event size")
	ErrActiveRunQuotaExceeded = hotwindow.ErrActiveRunQuotaExceeded
	ErrActiveRunExists        = hotwindow.ErrActiveRunExists
	ErrNoActiveRun            = hotwindow.ErrNoActiveRun
	ErrRunMismatch            = hotwindow.ErrRunMismatch
	ErrApprovalNotPending     = hotwindow.ErrApprovalNotPending
	ErrRunNotInterruptible    = hotwindow.ErrRunNotInterruptible
	ErrBrokerClosed           = errors.New("broker closed")
	idleTimeoutPayload        = json.RawMessage(`{"reason":"idle_timeout"}`)
	workerLostPayload         = json.RawMessage(`{"reason":"worker_lost"}`)
)

const (
	DefaultIdleSessionTTL       = 30 * time.Minute
	DefaultMaxEventBytes        = 256 << 10
	DefaultActiveRunIdleTimeout = 2 * time.Minute
	DefaultIdempotencyWindow    = hotwindow.DefaultIdempotencyWindow
	DefaultLeaseTTL             = 30 * time.Second
	streamBatch                 = 64
)

type (
	Config struct {
		MaxEventBytes                                                                    int
		IdleSessionTTL, SweepInterval, ActiveRunIdleTimeout, IdempotencyWindow, LeaseTTL time.Duration
		InstanceID                                                                       string
	}
	Broker struct {
		store      hotwindow.Storage
		cfg        Config
		mu         sync.RWMutex
		closed     bool
		closedFlag atomic.Bool
		life       context.Context
		stop       context.CancelFunc
		doneCh     <-chan struct{}
		actors     map[string]*sessionActor
		actorCache sync.Map // lock-free read-mostly mirror of actors
		activeRuns sync.Map // sessionID -> *sessionActor with active run
		sweepWg    sync.WaitGroup
	}
	Stream struct {
		Epoch   string
		store   hotwindow.Storage
		actor   *sessionActor
		id      string
		isCmd   bool
		cursor  uint64
		reset   *model.CursorReset
		buf     []model.RawEvent
		closed  *atomic.Bool
		done    chan struct{}
		unwatch func() bool
	}
	turnOutcome struct {
		res model.PublishResult
		err error
	}
	runWaiter struct {
		ctx  context.Context
		req  model.PublishRequest
		done chan turnOutcome
	}
	sessionActor struct {
		mu             sync.Mutex
		store          hotwindow.Storage
		activeRuns     *sync.Map
		sessionID      string
		idemWindow     time.Duration
		meta           model.SessionMeta
		queue          []*runWaiter
		closed         <-chan struct{}
		lastActiveNano atomic.Int64
		pins           atomic.Int32 // >=0 active pin count, open streams included; -1 evicted
		subs           atomic.Int32
	}
)

func posOr[T int | time.Duration](v, def T) T {
	if v <= 0 {
		return def
	}
	return v
}

func randomHex(n int) string { b := make([]byte, n); _, _ = rand.Read(b); return hex.EncodeToString(b) }

func closedErr(ch <-chan struct{}) error {
	select {
	case <-ch:
		return ErrBrokerClosed
	default:
		return nil
	}
}

func New(store hotwindow.Storage, cfg Config) *Broker {
	if store == nil {
		store = hotwindow.NewMemoryStorage()
	}
	cfg = Config{
		MaxEventBytes: posOr(cfg.MaxEventBytes, DefaultMaxEventBytes), IdleSessionTTL: posOr(cfg.IdleSessionTTL, DefaultIdleSessionTTL), SweepInterval: posOr(cfg.SweepInterval, time.Minute),
		ActiveRunIdleTimeout: posOr(cfg.ActiveRunIdleTimeout, DefaultActiveRunIdleTimeout), IdempotencyWindow: posOr(cfg.IdempotencyWindow, DefaultIdempotencyWindow),
		LeaseTTL: posOr(cfg.LeaseTTL, DefaultLeaseTTL), InstanceID: cmp.Or(cfg.InstanceID, randomHex(6)),
	}
	life, stop := context.WithCancel(context.Background())
	b := &Broker{store: store, cfg: cfg, life: life, stop: stop, doneCh: life.Done(), actors: make(map[string]*sessionActor)}
	b.sweepWg.Add(1)
	go b.sweepLoop()
	return b
}

func (b *Broker) InstanceID() string    { return b.cfg.InstanceID }
func (b *Broker) MaxEventBytes() int    { return b.cfg.MaxEventBytes }
func (b *Broker) activeActorCount() int { b.mu.RLock(); defer b.mu.RUnlock(); return len(b.actors) }

func (b *Broker) checkOpen(ctx context.Context) error {
	if b.closedFlag.Load() {
		return ErrBrokerClosed
	}
	return ctx.Err()
}

func (b *Broker) acquireActor(ctx context.Context, id string) (*sessionActor, error) {
	if err := b.checkOpen(ctx); err != nil {
		return nil, err
	}
	if id == "" {
		return nil, ErrInvalidInput
	}
	if v, ok := b.actorCache.Load(id); ok {
		if a, ok := v.(*sessionActor); ok && a.tryPin() {
			return a, nil
		}
	}
	meta, err := b.store.EnsureStream(ctx, id)
	if err != nil {
		return nil, err
	}
	return b.registerActor(meta)
}

func (b *Broker) registerActor(meta model.SessionMeta) (*sessionActor, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, ErrBrokerClosed
	}
	if existing := b.actors[meta.SessionID]; existing != nil {
		existing.pins.Add(1)
		return existing, nil
	}
	a := &sessionActor{
		store: b.store, activeRuns: &b.activeRuns, sessionID: meta.SessionID,
		idemWindow: b.cfg.IdempotencyWindow, meta: meta, closed: b.doneCh,
	}
	a.pins.Store(1)
	a.touch()
	b.actors[meta.SessionID] = a
	b.actorCache.Store(meta.SessionID, a)
	if meta.ActiveRunStartSeq != 0 {
		b.activeRuns.Store(meta.SessionID, a)
	}
	return a, nil
}

func (b *Broker) CreateSession(ctx context.Context, id string) (model.SessionMeta, error) {
	if err := b.checkOpen(ctx); err != nil {
		return model.SessionMeta{}, err
	}
	return b.store.EnsureStream(ctx, cmp.Or(id, "sess_"+randomHex(6)))
}

func (b *Broker) subCount(id string) int {
	if v, ok := b.actorCache.Load(id); ok {
		if a, ok := v.(*sessionActor); ok {
			return int(a.subs.Load())
		}
	}
	return 0
}

func (b *Broker) Inspect(ctx context.Context, id string) (model.SessionSnapshot, bool, error) {
	if err := b.checkOpen(ctx); err != nil || id == "" {
		return model.SessionSnapshot{}, false, err
	}
	meta, ok, err := b.store.Stream(ctx, id)
	return model.SessionSnapshot{Meta: meta, SubscriberCount: b.subCount(id)}, ok && err == nil, err
}

func (b *Broker) ListSessions(ctx context.Context) ([]model.SessionSnapshot, error) {
	if err := b.checkOpen(ctx); err != nil {
		return nil, err
	}
	metas, err := b.store.List(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]model.SessionSnapshot, len(metas))
	for i, m := range metas {
		out[i] = model.SessionSnapshot{Meta: m, SubscriberCount: b.subCount(m.SessionID)}
	}
	return out, nil
}

func (b *Broker) Heartbeat(ctx context.Context, id string, req model.HeartbeatRequest) (model.Lease, error) {
	if req.RunID == "" || req.LeaseTTLMs < 0 {
		return model.Lease{}, ErrInvalidInput
	}
	a, err := b.acquireActor(ctx, id)
	if err != nil {
		return model.Lease{}, err
	}
	defer a.unpin()
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := b.checkOpen(ctx); err != nil {
		return model.Lease{}, err
	}
	limit, ttl := b.cfg.ActiveRunIdleTimeout, b.cfg.LeaseTTL
	if req.LeaseTTLMs > 0 {
		ttl = time.Duration(min(req.LeaseTTLMs, limit.Milliseconds())) * time.Millisecond
	}
	meta, err := b.store.RenewLease(ctx, id, req.RunID, min(ttl, limit))
	if err != nil {
		return model.Lease{}, err
	}
	a.meta = meta
	return *meta.Lease, nil
}

func (b *Broker) Close() error {
	b.mu.Lock()
	if !b.closed {
		b.closed = true
		b.closedFlag.Store(true)
		b.stop()
		b.actors = make(map[string]*sessionActor)
		b.actorCache.Clear()
		b.activeRuns.Clear()
	}
	b.mu.Unlock()
	b.sweepWg.Wait()
	return nil
}

func (b *Broker) sweepLoop() {
	defer b.sweepWg.Done()
	seal, sweep := time.NewTicker(min(b.cfg.SweepInterval, time.Second)), time.NewTicker(b.cfg.SweepInterval)
	defer seal.Stop()
	defer sweep.Stop()
	for {
		select {
		case <-b.doneCh:
			return
		case <-seal.C:
			b.sealExpiredRuns(time.Now())
		case <-sweep.C:
			_ = b.store.Touch(context.Background(), b.evictIdleActors(time.Now())...)
			_ = b.store.Sweep(context.Background())
		}
	}
}

func (b *Broker) sealExpiredRuns(now time.Time) {
	b.activeRuns.Range(func(_, v any) bool {
		if a, ok := v.(*sessionActor); ok && a.mu.TryLock() {
			a.sealIfExpiredLocked(now, b.cfg.ActiveRunIdleTimeout)
			a.mu.Unlock()
		}
		return true
	})
}

func (b *Broker) evictIdleActors(now time.Time) []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	live := make([]string, 0, len(b.actors))
	for id, a := range b.actors {
		if a.evictable(now, b.cfg.IdleSessionTTL) {
			delete(b.actors, id)
			b.actorCache.Delete(id)
		} else {
			live = append(live, id)
		}
	}
	return live
}

func (a *sessionActor) touch() { a.lastActiveNano.Store(time.Now().UnixNano()) }
func (a *sessionActor) unpin() { a.touch(); a.pins.Add(-1) }
func (a *sessionActor) tryPin() bool {
	for {
		p := a.pins.Load()
		if p < 0 {
			return false
		}
		if a.pins.CompareAndSwap(p, p+1) {
			return true
		}
	}
}

func (a *sessionActor) entryOf(req model.PublishRequest) model.Entry {
	return model.Entry{
		Type: req.Type, RunID: req.RunID, InterruptID: req.InterruptID, RunPolicy: req.RunPolicy,
		Payload: req.Payload, IdempotencyKey: req.IdempotencyKey, IdempotencyTTL: a.idemWindow,
	}
}

func (a *sessionActor) commitLocked(ctx context.Context, isCmd bool, e model.Entry) (model.PublishResult, error) {
	wasActive := a.meta.ActiveRunStartSeq != 0
	commit := a.store.Append
	if isCmd {
		commit = a.store.AppendCommand
	}
	res, meta, err := commit(ctx, a.sessionID, e)
	if err != nil {
		return model.PublishResult{}, err
	}
	a.meta = meta
	if isActive := meta.ActiveRunStartSeq != 0; isActive != wasActive && a.activeRuns != nil {
		if isActive {
			a.activeRuns.Store(a.sessionID, a)
		} else {
			a.activeRuns.Delete(a.sessionID)
		}
	}
	a.startQueuedLocked()
	return res, nil
}

func (a *sessionActor) enqueueLocked(ctx context.Context, req model.PublishRequest) (*runWaiter, error) {
	if req.RunID == a.meta.ActiveRunID {
		return nil, ErrActiveRunExists
	}
	w := &runWaiter{ctx: ctx, req: req, done: make(chan turnOutcome, 1)}
	i := slices.IndexFunc(a.queue, func(q *runWaiter) bool { return q.req.RunID == req.RunID })
	switch {
	case i < 0:
		a.queue = append(a.queue, w)
	case req.IdempotencyKey == "" || req.IdempotencyKey != a.queue[i].req.IdempotencyKey:
		return nil, ErrActiveRunExists
	default:
		a.queue[i].done <- turnOutcome{err: ErrActiveRunExists}
		a.queue[i] = w
	}
	return w, nil
}

func (a *sessionActor) startQueuedLocked() {
	for len(a.queue) > 0 && a.meta.ActiveRunStartSeq == 0 {
		w := a.queue[0]
		a.queue = slices.Delete(a.queue, 0, 1)
		if err := cmp.Or(closedErr(a.closed), w.ctx.Err()); err != nil {
			w.done <- turnOutcome{err: err}
			continue
		}
		res, err := a.commitLocked(w.ctx, false, a.entryOf(w.req))
		w.done <- turnOutcome{res: res, err: err}
	}
}

func (a *sessionActor) sealIfExpiredLocked(now time.Time, idleTimeout time.Duration) {
	if a.meta.ActiveRunStartSeq == 0 {
		return
	}
	deadline, reason := a.meta.UpdatedAt.Add(idleTimeout), idleTimeoutPayload
	if a.meta.Lease != nil {
		deadline, reason = a.meta.Lease.ExpiresAt, workerLostPayload
	}
	if !now.Before(deadline) {
		_, _ = a.commitLocked(context.Background(), false, model.Entry{Type: model.TypeRunFailed, RunID: a.meta.ActiveRunID, Payload: reason})
	}
}

func (a *sessionActor) evictable(now time.Time, idleTTL time.Duration) bool {
	if a.pins.Load() != 0 || !a.mu.TryLock() {
		return false
	}
	defer a.mu.Unlock()
	if now.Sub(time.Unix(0, a.lastActiveNano.Load())) <= idleTTL || a.meta.ActiveRunStartSeq != 0 {
		return false
	}
	return a.pins.CompareAndSwap(0, -1)
}

func validRunPolicy(req model.PublishRequest) bool {
	return req.RunPolicy == "" || (req.Type == model.TypeRunStarted &&
		(req.RunPolicy == model.RunPolicyReject ||
			(req.RunID != "" && (req.RunPolicy == model.RunPolicyInterrupt || req.RunPolicy == model.RunPolicyEnqueue))))
}

func hasJSON(raw json.RawMessage) bool {
	return len(raw) > 0 && (raw[0] > ' ' || len(bytes.TrimSpace(raw)) > 0)
}

func (b *Broker) Publish(ctx context.Context, id string, req model.PublishRequest) (model.PublishResult, error) {
	return b.publish(ctx, id, req, false)
}
func (b *Broker) Submit(ctx context.Context, id string, req model.PublishRequest) (model.PublishResult, error) {
	return b.publish(ctx, id, req, true)
}
func (b *Broker) OpenStream(ctx context.Context, id string, after model.Cursor) (*Stream, error) {
	return b.openStream(ctx, id, after, false)
}
func (b *Broker) OpenCommandStream(ctx context.Context, id string, after model.Cursor) (*Stream, error) {
	return b.openStream(ctx, id, after, true)
}

func (b *Broker) publish(ctx context.Context, id string, req model.PublishRequest, isCmd bool) (model.PublishResult, error) {
	if !hasJSON(req.Payload) {
		req.Payload = nil
	} else if !json.Valid(req.Payload) {
		return model.PublishResult{}, ErrInvalidInput
	}
	if req.Type == "" || (isCmd && req.RunPolicy != "") ||
		((req.Type == model.TypeApprovalRequested || req.Type == model.TypeApprovalResolved) && req.InterruptID == "") ||
		!validRunPolicy(req) {
		return model.PublishResult{}, ErrInvalidInput
	}
	if len(req.Payload) > b.cfg.MaxEventBytes {
		return model.PublishResult{}, ErrEventTooLarge
	}
	a, err := b.acquireActor(ctx, id)
	if err != nil {
		return model.PublishResult{}, err
	}
	defer a.unpin()
	res, w, err := b.publishOrEnqueue(ctx, a, isCmd, req)
	if w != nil {
		return b.awaitTurn(ctx, a, w)
	}
	return res, err
}

func (b *Broker) publishOrEnqueue(ctx context.Context, a *sessionActor, isCmd bool, req model.PublishRequest) (model.PublishResult, *runWaiter, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := b.checkOpen(ctx); err != nil {
		return model.PublishResult{}, nil, err
	}
	res, err := a.commitLocked(ctx, isCmd, a.entryOf(req))
	if req.RunPolicy != model.RunPolicyEnqueue || !errors.Is(err, ErrActiveRunExists) {
		return res, nil, err
	}
	w, err := a.enqueueLocked(ctx, req)
	return model.PublishResult{}, w, err
}

func (b *Broker) awaitTurn(ctx context.Context, a *sessionActor, w *runWaiter) (model.PublishResult, error) {
	select {
	case out := <-w.done:
		return out.res, out.err
	case <-ctx.Done():
	case <-b.doneCh:
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if i := slices.Index(a.queue, w); i >= 0 {
		a.queue = slices.Delete(a.queue, i, i+1)
		return model.PublishResult{}, cmp.Or(ctx.Err(), ErrBrokerClosed)
	}
	out := <-w.done
	return out.res, out.err
}

func (b *Broker) openStream(ctx context.Context, id string, after model.Cursor, isCmd bool) (*Stream, error) {
	a, err := b.acquireActor(ctx, id)
	if err != nil {
		return nil, err
	}
	w, _, _, err := b.store.Read(ctx, id, isCmd, 0, 0, nil)
	if err != nil {
		a.unpin()
		return nil, err
	}
	reset, start := resume(after, w)
	if !isCmd {
		a.subs.Add(1)
	}
	// A per-stream done channel keeps thousands of waiting streams off one shared channel lock.
	st := &Stream{Epoch: w.Epoch, store: b.store, actor: a, id: id, isCmd: isCmd, cursor: start, reset: reset, buf: make([]model.RawEvent, 0, streamBatch), closed: &b.closedFlag, done: make(chan struct{})}
	st.unwatch = context.AfterFunc(b.life, func() { close(st.done) })
	return st, nil
}

func resume(after model.Cursor, w model.Window) (*model.CursorReset, uint64) {
	start := w.EarliestSeq - 1
	var reason string
	switch {
	case after.IsZero():
	case after.Epoch != w.Epoch:
		reason = model.ResetEpochMismatch
	case after.Seq > w.LatestSeq:
		reason = model.ResetCursorAhead
	case after.Seq+1 < w.EarliestSeq:
		reason = model.ResetCursorExpired
	default:
		start = after.Seq
	}
	if reason == "" {
		return nil, start
	}
	return &model.CursorReset{
		Reason: reason, RequestedEpoch: after.Epoch, RequestedSeq: after.Seq, CurrentEpoch: w.Epoch,
		EarliestSeq: min(w.EarliestSeq, w.LatestSeq+1), LatestSeq: w.LatestSeq, ActiveRunStartSeq: w.ActiveRunStartSeq,
	}, start
}

func (st *Stream) Next(ctx context.Context) (*model.CursorReset, []model.RawEvent, <-chan struct{}, error) {
	reset := st.reset
	st.reset = nil
	if st.closed.Load() {
		return reset, nil, nil, ErrBrokerClosed
	}
	w, evs, wait, err := st.store.Read(ctx, st.id, st.isCmd, st.cursor, streamBatch, st.buf[:0])
	st.buf = evs
	if err == nil && (w.Epoch != st.Epoch || st.cursor+1 < w.EarliestSeq) {
		err = ErrInsufficientState
	}
	if err != nil {
		return reset, nil, nil, err
	}
	if n := len(evs); n > 0 {
		st.cursor = evs[n-1].Seq
	}
	return reset, evs, wait, nil
}

func (st *Stream) Done() <-chan struct{} { return st.done }

func (st *Stream) Close() {
	if st.actor == nil {
		return
	}
	st.unwatch()
	if !st.isCmd {
		st.actor.subs.Add(-1)
	}
	st.actor.unpin()
	st.actor = nil
}
