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
	ErrSlowSubscriber         = errors.New("subscriber evicted due to slow consumption")
	ErrInsufficientState      = errors.New("subscriber evicted: event history has a gap")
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
	DefaultSubscriberBufferSize = 128
	DefaultIdleSessionTTL       = 30 * time.Minute
	DefaultMaxEventBytes        = 256 << 10
	DefaultActiveRunIdleTimeout = 2 * time.Minute
	DefaultIdempotencyWindow    = 5 * time.Minute
	DefaultLeaseTTL             = 30 * time.Second
	maxInLockReplay             = 2048
	maxFrameCacheBytes          = 2 << 20
)

type (
	EventEncoder func(dst []byte, ev *model.Event) []byte
	Config       struct {
		SubscriberBufferSize, MaxEventBytes                                              int
		IdleSessionTTL, SweepInterval, ActiveRunIdleTimeout, IdempotencyWindow, LeaseTTL time.Duration
		InstanceID                                                                       string
	}
	Broker struct {
		store          hotwindow.Storage
		memStore       *hotwindow.MemoryStorage // non-nil only for unwrapped *hotwindow.MemoryStorage
		cfg            Config
		mu             sync.RWMutex
		closed         bool
		closedFlag     atomic.Bool
		doneCh         chan struct{}
		actors         map[string]*sessionActor
		actorCache     sync.Map // lock-free read-mostly mirror of actors
		activeRuns     sync.Map // sessionID -> *sessionActor with active run
		sweepWg, subWg sync.WaitGroup
	}
	Subscription struct {
		Epoch  string
		Events <-chan model.Delivery
		Cancel func()
		Err    func() error
	}
	Stream struct {
		Epoch string
		Live  <-chan model.Delivery
		actor *sessionActor
		feed  *feed
		sub   *subscriber
		after model.Cursor
		head  model.Cursor
		runAt uint64
	}
	idemEntry struct {
		seq       uint64
		expiresAt time.Time
	}
	idemOrder struct {
		key       string
		expiresAt time.Time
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
	subscriber struct {
		live, out chan model.Delivery
		cancel    context.CancelCauseFunc
		errMu     sync.Mutex
		err       error
	}
	frameCache struct {
		mu      sync.RWMutex
		epoch   string
		first   uint64
		offsets []int
		data    []byte
	}
	feed struct {
		isCmd      bool
		idemWindow time.Duration
		idem       map[string]idemEntry
		idemQ      []idemOrder
		idemHead   int
		frames     frameCache
		subs       []*subscriber
		subIdx     map[*subscriber]int
		subCount   atomic.Int32
	}
	sessionActor struct {
		mu               sync.Mutex
		store            hotwindow.Storage
		memStore         *hotwindow.MemoryStorage
		activeRuns       *sync.Map
		sessionID        string
		meta             model.SessionMeta
		events, commands feed
		queue            []*runWaiter
		closed           <-chan struct{}
		lastActiveNano   atomic.Int64
		pins             atomic.Int32 // >=0 active pin count; -1 evicted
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
		SubscriberBufferSize: posOr(cfg.SubscriberBufferSize, DefaultSubscriberBufferSize), MaxEventBytes: posOr(cfg.MaxEventBytes, DefaultMaxEventBytes),
		IdleSessionTTL: posOr(cfg.IdleSessionTTL, DefaultIdleSessionTTL), SweepInterval: posOr(cfg.SweepInterval, time.Minute),
		ActiveRunIdleTimeout: posOr(cfg.ActiveRunIdleTimeout, DefaultActiveRunIdleTimeout), IdempotencyWindow: posOr(cfg.IdempotencyWindow, DefaultIdempotencyWindow),
		LeaseTTL: posOr(cfg.LeaseTTL, DefaultLeaseTTL), InstanceID: cmp.Or(cfg.InstanceID, randomHex(6)),
	}
	memStore, _ := store.(*hotwindow.MemoryStorage)
	b := &Broker{store: store, memStore: memStore, cfg: cfg, doneCh: make(chan struct{}), actors: make(map[string]*sessionActor)}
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
		store: b.store, memStore: b.memStore, activeRuns: &b.activeRuns, sessionID: meta.SessionID, meta: meta, closed: b.doneCh,
		events:   feed{idemWindow: b.cfg.IdempotencyWindow},
		commands: feed{isCmd: true, idemWindow: b.cfg.IdempotencyWindow},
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
			return int(a.events.subCount.Load())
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
	var actors map[string]*sessionActor
	if !b.closed {
		b.closed = true
		b.closedFlag.Store(true)
		close(b.doneCh)
		actors, b.actors = b.actors, make(map[string]*sessionActor)
		b.actorCache.Clear()
		b.activeRuns.Clear()
	}
	b.mu.Unlock()
	for _, a := range actors {
		a.mu.Lock()
		for _, f := range [2]*feed{&a.events, &a.commands} {
			for len(f.subs) > 0 {
				f.dropLocked(f.subs[len(f.subs)-1], ErrBrokerClosed)
			}
		}
		a.mu.Unlock()
	}
	b.sweepWg.Wait()
	b.subWg.Wait()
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

func (s *subscriber) fail(err error) {
	if err == nil {
		return
	}
	s.errMu.Lock()
	if s.err == nil {
		s.err = err
	}
	s.errMu.Unlock()
}

func (s *subscriber) Err() error {
	s.errMu.Lock()
	defer s.errMu.Unlock()
	return s.err
}

func (f *feed) addLocked(sub *subscriber) {
	if f.subIdx == nil {
		f.subIdx = make(map[*subscriber]int)
	}
	f.subIdx[sub] = len(f.subs)
	f.subs = append(f.subs, sub)
	f.subCount.Store(int32(len(f.subs)))
}

func (f *feed) dropLocked(sub *subscriber, err error) {
	idx, ok := f.subIdx[sub]
	if !ok {
		return
	}
	last := len(f.subs) - 1
	if idx != last {
		moved := f.subs[last]
		f.subs[idx] = moved
		f.subIdx[moved] = idx
	}
	f.subs[last] = nil
	f.subs = f.subs[:last]
	delete(f.subIdx, sub)
	f.subCount.Store(int32(len(f.subs)))
	sub.fail(err)
	if sub.cancel != nil {
		sub.cancel(err)
	}
	close(sub.live)
}

func (f *feed) rememberIdem(key string, seq uint64, now time.Time) {
	if f.idem == nil {
		f.idem = make(map[string]idemEntry)
	}
	for f.idemHead < len(f.idemQ) && !now.Before(f.idemQ[f.idemHead].expiresAt) {
		old := f.idemQ[f.idemHead]
		f.idemQ[f.idemHead] = idemOrder{}
		f.idemHead++
		if cur, ok := f.idem[old.key]; ok && cur.expiresAt.Equal(old.expiresAt) {
			delete(f.idem, old.key)
		}
	}
	if f.idemHead > 0 && f.idemHead*2 >= len(f.idemQ) {
		n := copy(f.idemQ, f.idemQ[f.idemHead:])
		clear(f.idemQ[n:])
		f.idemQ, f.idemHead = f.idemQ[:n], 0
	}
	exp := now.Add(f.idemWindow)
	f.idem[key] = idemEntry{seq: seq, expiresAt: exp}
	f.idemQ = append(f.idemQ, idemOrder{key: key, expiresAt: exp})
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
func (a *sessionActor) feed(isCmd bool) *feed {
	if isCmd {
		return &a.commands
	}
	return &a.events
}

func (a *sessionActor) commitLocked(ctx context.Context, f *feed, e model.Entry) (model.Event, error) {
	wasActive := a.meta.ActiveRunStartSeq != 0
	commit := a.store.Append
	if f.isCmd {
		commit = a.store.AppendCommand
	}
	evs, meta, err := commit(ctx, a.sessionID, e)
	if err != nil {
		return model.Event{}, err
	}
	a.meta = meta
	if isActive := meta.ActiveRunStartSeq != 0; isActive != wasActive && a.activeRuns != nil {
		if isActive {
			a.activeRuns.Store(a.sessionID, a)
		} else {
			a.activeRuns.Delete(a.sessionID)
		}
	}
	for _, ev := range evs {
		d := model.Delivery{Kind: model.DeliveryEvent, Event: ev}
		for i := len(f.subs) - 1; i >= 0; i-- {
			select {
			case f.subs[i].live <- d:
			default:
				f.dropLocked(f.subs[i], ErrSlowSubscriber)
			}
		}
	}
	a.startQueuedLocked()
	return evs[len(evs)-1], nil
}

func (a *sessionActor) publishLocked(ctx context.Context, f *feed, req model.PublishRequest, now time.Time) (model.PublishResult, error) {
	if req.IdempotencyKey != "" {
		if e, ok := f.idem[req.IdempotencyKey]; ok && now.Before(e.expiresAt) {
			return model.PublishResult{Epoch: a.meta.Epoch, Seq: e.seq, Deduplicated: true}, nil
		}
	}
	ev, err := a.commitLocked(ctx, f, model.Entry{Type: req.Type, RunID: req.RunID, InterruptID: req.InterruptID, RunPolicy: req.RunPolicy, Payload: req.Payload})
	if err != nil {
		return model.PublishResult{}, err
	}
	if req.IdempotencyKey != "" {
		f.rememberIdem(req.IdempotencyKey, ev.Seq, now)
	}
	return model.PublishResult{Epoch: ev.Epoch, Seq: ev.Seq}, nil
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
		res, err := a.publishLocked(w.ctx, &a.events, w.req, time.Now())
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
		_, _ = a.commitLocked(context.Background(), &a.events, model.Entry{Type: model.TypeRunFailed, Payload: reason})
	}
}

func (a *sessionActor) evictable(now time.Time, idleTTL time.Duration) bool {
	if a.pins.Load() != 0 || !a.mu.TryLock() {
		return false
	}
	defer a.mu.Unlock()
	if now.Sub(time.Unix(0, a.lastActiveNano.Load())) <= idleTTL ||
		len(a.events.subs)+len(a.commands.subs) != 0 || a.meta.ActiveRunStartSeq != 0 {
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
func (b *Broker) Subscribe(ctx context.Context, id string, after model.Cursor) (*Subscription, error) {
	return b.subscribe(ctx, id, after, false)
}
func (b *Broker) SubscribeCommands(ctx context.Context, id string, after model.Cursor) (*Subscription, error) {
	return b.subscribe(ctx, id, after, true)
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
	res, w, err := b.publishOrEnqueue(ctx, a, a.feed(isCmd), req)
	if w != nil {
		return b.awaitTurn(ctx, a, w)
	}
	return res, err
}

func (b *Broker) publishOrEnqueue(ctx context.Context, a *sessionActor, f *feed, req model.PublishRequest) (model.PublishResult, *runWaiter, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := b.checkOpen(ctx); err != nil {
		return model.PublishResult{}, nil, err
	}
	var now time.Time
	if req.IdempotencyKey != "" {
		now = time.Now()
	}
	res, err := a.publishLocked(ctx, f, req, now)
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

func (b *Broker) attach(ctx context.Context, id string, isCmd bool, sub *subscriber) (*sessionActor, *feed, model.Cursor, uint64, error) {
	a, err := b.acquireActor(ctx, id)
	if err != nil {
		return nil, nil, model.Cursor{}, 0, err
	}
	defer a.unpin()
	f := a.feed(isCmd)
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := b.checkOpen(ctx); err != nil {
		return nil, nil, model.Cursor{}, 0, err
	}
	f.addLocked(sub)
	a.touch()
	latest := a.meta.LatestSeq
	if isCmd {
		latest = a.meta.CommandLatestSeq
	}
	return a, f, model.Cursor{Epoch: a.meta.Epoch, Seq: latest}, a.meta.ActiveRunStartSeq, nil
}

func (b *Broker) openStream(ctx context.Context, id string, after model.Cursor, isCmd bool) (*Stream, error) {
	sub := &subscriber{live: make(chan model.Delivery, b.cfg.SubscriberBufferSize)}
	a, f, head, runAt, err := b.attach(ctx, id, isCmd, sub)
	if err != nil {
		return nil, err
	}
	return &Stream{Epoch: head.Epoch, Live: sub.live, actor: a, feed: f, sub: sub, after: after, head: head, runAt: runAt}, nil
}

func (st *Stream) Close() {
	st.actor.mu.Lock()
	st.feed.dropLocked(st.sub, nil)
	st.actor.touch()
	st.actor.mu.Unlock()
}

func (st *Stream) Err() error { return st.sub.Err() }

func (st *Stream) Replay(ctx context.Context) (*model.CursorReset, []model.Event, error) {
	return replayLog(ctx, st.actor, st.feed, st.after, st.head, st.runAt)
}

func (st *Stream) ReplayCached(ctx context.Context, dst []byte, onReset func([]byte, *model.CursorReset) ([]byte, error), encode EventEncoder) ([]byte, bool, error) {
	return replayCached(ctx, st.actor, st.feed, st.after, st.head, st.runAt, dst, onReset, encode)
}

func (b *Broker) subscribe(ctx context.Context, id string, after model.Cursor, isCmd bool) (*Subscription, error) {
	b.mu.RLock()
	if b.closed {
		b.mu.RUnlock()
		return nil, ErrBrokerClosed
	}
	b.subWg.Add(1)
	b.mu.RUnlock()

	subCtx, cancel := context.WithCancelCause(ctx)
	sub := &subscriber{live: make(chan model.Delivery, b.cfg.SubscriberBufferSize), out: make(chan model.Delivery, b.cfg.SubscriberBufferSize), cancel: cancel}
	a, f, head, runStart, err := b.attach(ctx, id, isCmd, sub)
	if err != nil {
		cancel(err)
		b.subWg.Done()
		return nil, err
	}
	go b.pump(subCtx, a, f, sub, after, head, runStart)
	return &Subscription{Epoch: head.Epoch, Events: sub.out, Cancel: func() { cancel(nil) }, Err: func() error { return cmp.Or(sub.Err(), context.Cause(subCtx)) }}, nil
}

func (b *Broker) pump(ctx context.Context, a *sessionActor, f *feed, sub *subscriber, after, head model.Cursor, runStart uint64) {
	defer func() {
		a.mu.Lock()
		f.dropLocked(sub, nil)
		a.touch()
		a.mu.Unlock()
		close(sub.out)
		b.subWg.Done()
	}()
	reset, events, err := replayLog(ctx, a, f, after, head, runStart)
	if reset != nil && !sub.send(ctx, model.Delivery{Kind: model.DeliveryCursorReset, Reset: reset}) {
		return
	}
	for _, ev := range events {
		if !sub.send(ctx, model.Delivery{Kind: model.DeliveryEvent, Event: ev}) {
			return
		}
	}
	if err != nil {
		sub.fail(err)
		sub.cancel(err)
		return
	}
	for {
		select {
		case <-ctx.Done():
			return
		case d, ok := <-sub.live:
			if !ok || !sub.send(ctx, d) {
				return
			}
		}
	}
}

func replayLog(ctx context.Context, a *sessionActor, f *feed, after, head model.Cursor, runStart uint64) (*model.CursorReset, []model.Event, error) {
	if after == head || (after.IsZero() && head.Seq == 0) {
		return nil, nil, nil
	}
	var from uint64
	if after.Epoch == head.Epoch && after.Seq <= head.Seq {
		from = after.Seq
	}
	read := a.store.ReadAfter
	if f.isCmd {
		read = a.store.ReadCommandsAfter
	}
	events, meta, err := read(ctx, a.sessionID, from)
	if err != nil || meta.Epoch != head.Epoch {
		return nil, nil, cmp.Or(err, ErrInsufficientState)
	}
	earliest := metaEarliest(meta, f.isCmd)
	var reset *model.CursorReset
	if reason := resetReason(after, head, earliest); reason != "" {
		reset = makeReset(reason, after, head, earliest, runStart)
	}
	n, next, ok := scanChunk(events, max(from+1, earliest), head.Seq)
	if !ok || next <= head.Seq {
		return reset, events[:n], ErrInsufficientState
	}
	return reset, events[:n], nil
}

func replayCached(ctx context.Context, a *sessionActor, f *feed, after, head model.Cursor, runStart uint64, dst []byte, onReset func([]byte, *model.CursorReset) ([]byte, error), encode EventEncoder) ([]byte, bool, error) {
	if after == head || (after.IsZero() && head.Seq == 0) {
		return dst, true, nil
	}
	if a.memStore == nil {
		return dst, false, nil
	}
	meta, ok, err := a.memStore.Stream(ctx, a.sessionID)
	if err != nil || !ok || meta.Epoch != head.Epoch {
		return dst, true, cmp.Or(err, ErrInsufficientState)
	}
	var from uint64
	if after.Epoch == head.Epoch && after.Seq <= head.Seq {
		from = after.Seq
	}
	earliest := metaEarliest(meta, f.isCmd)
	if reason := resetReason(after, head, earliest); reason != "" {
		dst, err = onReset(dst, makeReset(reason, after, head, earliest, runStart))
		if err != nil {
			return dst, true, err
		}
	}
	want := max(from+1, earliest)
	if want > head.Seq {
		return dst, true, nil
	}
	if out, hit := f.frames.copyRange(dst, head.Epoch, want, head.Seq); hit {
		return out, true, nil
	}
	return fillFrameCache(ctx, a, f, head, earliest, want, dst, encode)
}

func fillFrameCache(ctx context.Context, a *sessionActor, f *feed, head model.Cursor, earliest, want uint64, dst []byte, encode EventEncoder) ([]byte, bool, error) {
	fc := &f.frames
	fc.mu.Lock()
	defer fc.mu.Unlock()
	if fc.coversLocked(head.Epoch, want, head.Seq) {
		return append(dst, fc.data[fc.offsets[want-fc.first]:fc.offsets[head.Seq-fc.first+1]]...), true, nil
	}
	if fc.epoch != head.Epoch {
		fc.resetLocked(head.Epoch, earliest)
	} else {
		fc.trimLocked(earliest)
	}
	readAfter := max(earliest-min(earliest, 1), fc.topLocked())
	handled, replayErr := fillFromVisit(ctx, a, f, fc, head, want, readAfter, encode)
	if !handled || replayErr != nil {
		return dst, handled, replayErr
	}
	if fc.coversLocked(head.Epoch, want, head.Seq) {
		return append(dst, fc.data[fc.offsets[want-fc.first]:fc.offsets[head.Seq-fc.first+1]]...), true, nil
	}
	return dst, false, nil
}

func fillFromVisit(ctx context.Context, a *sessionActor, f *feed, fc *frameCache, head model.Cursor, want, readAfter uint64, encode EventEncoder) (bool, error) {
	var handled bool
	var replayErr error
	visitErr := a.memStore.VisitAfter(ctx, a.sessionID, readAfter, f.isCmd, func(meta model.SessionMeta, p1, p2 []model.Event) {
		if len(p1)+len(p2) > maxInLockReplay {
			return
		}
		curEarliest := metaEarliest(meta, f.isCmd)
		if meta.Epoch != head.Epoch || curEarliest > want {
			handled, replayErr = true, ErrInsufficientState
			return
		}
		fillStart := readAfter + 1
		if curEarliest > fillStart {
			fc.resetLocked(head.Epoch, curEarliest)
			fillStart = curEarliest
		}
		handled = true
		replayErr = emitChunks(p1, p2, fillStart, head.Seq, func(chunk []model.Event) {
			if handled && !fc.appendChunkLocked(chunk, encode) {
				handled = false
			}
		})
	})
	if visitErr != nil {
		return true, visitErr
	}
	return handled, replayErr
}

func emitChunks(p1, p2 []model.Event, want, last uint64, fn func([]model.Event)) error {
	for _, chunk := range [2][]model.Event{p1, p2} {
		n, next, ok := scanChunk(chunk, want, last)
		if n > 0 {
			fn(chunk[:n])
		}
		if !ok {
			return ErrInsufficientState
		}
		want = next
		if want > last {
			return nil
		}
	}
	if want <= last {
		return ErrInsufficientState
	}
	return nil
}

func scanChunk(chunk []model.Event, want, last uint64) (int, uint64, bool) {
	n := 0
	for i := range chunk {
		seq := chunk[i].Seq
		if seq > last {
			return n, want, true
		}
		if seq != want {
			return n, want, false
		}
		n++
		want++
	}
	return n, want, true
}

func metaEarliest(meta model.SessionMeta, isCmd bool) uint64 {
	if isCmd {
		return meta.CommandEarliestSeq
	}
	return meta.EarliestSeq
}

func makeReset(reason string, after, head model.Cursor, earliest, runStart uint64) *model.CursorReset {
	return &model.CursorReset{
		Reason: reason, RequestedEpoch: after.Epoch, RequestedSeq: after.Seq, CurrentEpoch: head.Epoch,
		EarliestSeq: min(earliest, head.Seq+1), LatestSeq: head.Seq, ActiveRunStartSeq: runStart,
	}
}

func resetReason(after, head model.Cursor, earliest uint64) string {
	switch {
	case after.IsZero():
		return ""
	case after.Epoch != head.Epoch:
		return model.ResetEpochMismatch
	case after.Seq > head.Seq:
		return model.ResetCursorAhead
	case after.Seq+1 < earliest:
		return model.ResetCursorExpired
	}
	return ""
}

func (c *frameCache) topLocked() uint64 {
	if len(c.offsets) <= 1 {
		return 0
	}
	return c.first + uint64(len(c.offsets)-2)
}

func (c *frameCache) coversLocked(epoch string, want, last uint64) bool {
	return c.epoch == epoch && len(c.offsets) > 1 && c.first <= want && last <= c.topLocked()
}

func (c *frameCache) copyRange(dst []byte, epoch string, want, last uint64) ([]byte, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if !c.coversLocked(epoch, want, last) {
		return dst, false
	}
	return append(dst, c.data[c.offsets[want-c.first]:c.offsets[last-c.first+1]]...), true
}

func (c *frameCache) resetLocked(epoch string, first uint64) {
	c.epoch, c.first = epoch, first
	c.offsets, c.data = append(c.offsets[:0], 0), c.data[:0]
}

func (c *frameCache) trimLocked(earliest uint64) {
	if len(c.offsets) <= 1 || earliest <= c.first {
		return
	}
	if earliest > c.topLocked()+1 {
		c.resetLocked(c.epoch, earliest)
		return
	}
	drop := int(earliest - c.first)
	cut := c.offsets[drop]
	if cut*2 < len(c.data) {
		return
	}
	c.data = c.data[:copy(c.data, c.data[cut:])]
	keep := len(c.offsets) - drop
	for i := 0; i < keep; i++ {
		c.offsets[i] = c.offsets[i+drop] - cut
	}
	c.offsets, c.first = c.offsets[:keep], earliest
}

func (c *frameCache) appendChunkLocked(chunk []model.Event, encode EventEncoder) bool {
	for i := range chunk {
		ev := &chunk[i]
		if len(c.offsets) == 1 {
			c.first = ev.Seq
		}
		if ev.Seq != c.first+uint64(len(c.offsets)-1) {
			return false
		}
		c.data = encode(c.data, ev)
		c.offsets = append(c.offsets, len(c.data))
		if len(c.data) > maxFrameCacheBytes {
			c.resetLocked("", 0)
			return false
		}
	}
	return true
}

func (s *subscriber) send(ctx context.Context, d model.Delivery) bool {
	if ctx.Err() != nil {
		return false
	}
	select {
	case s.out <- d:
		return true
	case <-ctx.Done():
		return false
	}
}
