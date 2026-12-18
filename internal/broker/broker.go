package broker

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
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
	ErrRunNotInterruptible    = hotwindow.ErrRunNotInterruptible
	ErrBrokerClosed           = errors.New("broker closed")
)

const (
	DefaultMaxEventBytes        = 256 << 10
	DefaultActiveRunIdleTimeout = 2 * time.Minute
	DefaultLeaseTTL             = 30 * time.Second
	streamBatch                 = 64
)

type (
	Config struct {
		MaxEventBytes                                 int
		SweepInterval, ActiveRunIdleTimeout, LeaseTTL time.Duration
		InstanceID                                    string
	}
	Broker struct {
		store      hotwindow.Storage
		cfg        Config
		mu         sync.Mutex
		subs       map[string][2]int
		closedFlag atomic.Bool
		life       context.Context
		stop       context.CancelFunc
		sweepWg    sync.WaitGroup
	}
	Stream struct {
		Epoch   string
		b       *Broker
		id      string
		isCmd   bool
		cursor  uint64
		reset   *model.CursorReset
		buf     []model.RawEvent
		done    chan struct{}
		unwatch func() bool
	}
)

func posOr[T int | time.Duration](v, def T) T {
	if v <= 0 {
		return def
	}
	return v
}

func randomHex(n int) string { b := make([]byte, n); _, _ = rand.Read(b); return hex.EncodeToString(b) }

func New(store hotwindow.Storage, cfg Config) *Broker {
	cfg = Config{
		MaxEventBytes: posOr(cfg.MaxEventBytes, DefaultMaxEventBytes), SweepInterval: posOr(cfg.SweepInterval, time.Minute),
		ActiveRunIdleTimeout: posOr(cfg.ActiveRunIdleTimeout, DefaultActiveRunIdleTimeout),
		LeaseTTL:             posOr(cfg.LeaseTTL, DefaultLeaseTTL), InstanceID: cmp.Or(cfg.InstanceID, randomHex(6)),
	}
	life, stop := context.WithCancel(context.Background())
	b := &Broker{store: store, cfg: cfg, subs: make(map[string][2]int), life: life, stop: stop}
	b.sweepWg.Add(1)
	go b.sweepLoop()
	return b
}

func (b *Broker) InstanceID() string { return b.cfg.InstanceID }
func (b *Broker) MaxEventBytes() int { return b.cfg.MaxEventBytes }

func (b *Broker) checkOpen(ctx context.Context) error {
	if b.closedFlag.Load() {
		return ErrBrokerClosed
	}
	return ctx.Err()
}

func (b *Broker) admit(ctx context.Context, id string) error {
	if err := b.checkOpen(ctx); err != nil {
		return err
	}
	if id == "" {
		return ErrInvalidInput
	}
	return nil
}

func noRunIfMissing(err error) error {
	if errors.Is(err, hotwindow.ErrStreamNotFound) {
		return ErrNoActiveRun
	}
	return err
}

func (b *Broker) track(id string, isCmd bool, delta int) {
	k := 0
	if isCmd {
		k = 1
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	n := b.subs[id]
	if n[k] += delta; n == [2]int{} {
		delete(b.subs, id)
	} else {
		b.subs[id] = n
	}
}

func (b *Broker) subCount(id string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.subs[id][0]
}

func (b *Broker) openSessions() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	ids := make([]string, 0, len(b.subs))
	for id := range b.subs {
		ids = append(ids, id)
	}
	return ids
}

func (b *Broker) CreateSession(ctx context.Context, id string) (model.SessionMeta, error) {
	if err := b.checkOpen(ctx); err != nil {
		return model.SessionMeta{}, err
	}
	return b.store.EnsureStream(ctx, cmp.Or(id, "sess_"+randomHex(6)))
}

func (b *Broker) Inspect(ctx context.Context, id string) (model.SessionSnapshot, bool, error) {
	if err := b.checkOpen(ctx); err != nil || id == "" {
		return model.SessionSnapshot{}, false, err
	}
	meta, ok, err := b.store.Stream(ctx, id)
	return model.SessionSnapshot{Meta: meta, SubscriberCount: b.subCount(id)}, ok, err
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
	if err := b.admit(ctx, id); err != nil {
		return model.Lease{}, err
	}
	limit, ttl := b.cfg.ActiveRunIdleTimeout, b.cfg.LeaseTTL
	if req.LeaseTTLMs > 0 {
		ttl = time.Duration(min(req.LeaseTTLMs, limit.Milliseconds())) * time.Millisecond
	}
	lease, err := b.store.RenewLease(ctx, id, req.RunID, min(ttl, limit))
	return lease, noRunIfMissing(err)
}

func (b *Broker) Close() {
	b.closedFlag.Store(true)
	b.stop()
	b.sweepWg.Wait()
}

func (b *Broker) sweepLoop() {
	defer b.sweepWg.Done()
	seal, sweep := time.NewTicker(min(b.cfg.SweepInterval, time.Second)), time.NewTicker(b.cfg.SweepInterval)
	defer seal.Stop()
	defer sweep.Stop()
	for {
		select {
		case <-b.life.Done():
			return
		case <-seal.C:
			_ = b.store.SealExpiredRuns(b.life, b.cfg.ActiveRunIdleTimeout)
		case <-sweep.C:
			_ = b.store.Touch(b.life, b.openSessions()...)
			_ = b.store.Sweep(b.life)
		}
	}
}

func validRequest(req model.PublishRequest, command bool) bool {
	if req.Type == "" {
		return false
	}
	if req.RunPolicy == "" {
		return true
	}
	if command || req.Type != model.TypeRunStarted {
		return false
	}
	return req.RunPolicy == model.RunPolicyReject || (req.RunPolicy == model.RunPolicyInterrupt && req.RunID != "")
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
	if len(req.Payload) > 0 && !json.Valid(req.Payload) {
		return model.PublishResult{}, ErrInvalidInput
	}
	if !validRequest(req, isCmd) {
		return model.PublishResult{}, ErrInvalidInput
	}
	if len(req.Payload) > b.cfg.MaxEventBytes {
		return model.PublishResult{}, ErrEventTooLarge
	}
	if err := b.admit(ctx, id); err != nil {
		return model.PublishResult{}, err
	}
	if isCmd {
		res, err := b.store.AppendCommand(ctx, id, req)
		return res, noRunIfMissing(err)
	}
	res, err := b.store.Append(ctx, id, req)
	if errors.Is(err, hotwindow.ErrStreamNotFound) {
		if _, err = b.store.EnsureStream(ctx, id); err == nil {
			res, err = b.store.Append(ctx, id, req)
		}
	}
	return res, err
}

func (b *Broker) openStream(ctx context.Context, id string, after model.Cursor, isCmd bool) (*Stream, error) {
	if err := b.admit(ctx, id); err != nil {
		return nil, err
	}
	meta, err := b.store.EnsureStream(ctx, id)
	if err != nil {
		return nil, err
	}
	w := model.Window{Epoch: meta.Epoch, EarliestSeq: meta.EarliestSeq, LatestSeq: meta.LatestSeq, ActiveRunStartSeq: meta.ActiveRunStartSeq}
	if isCmd {
		w.EarliestSeq, w.LatestSeq = meta.CommandEarliestSeq, meta.CommandLatestSeq
	}
	reset, start := resume(after, w)
	b.track(id, isCmd, 1)
	// A per-stream done channel keeps thousands of waiting streams off one shared channel lock.
	st := &Stream{Epoch: w.Epoch, b: b, id: id, isCmd: isCmd, cursor: start, reset: reset, done: make(chan struct{})}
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
		EarliestSeq: w.EarliestSeq, LatestSeq: w.LatestSeq, ActiveRunStartSeq: w.ActiveRunStartSeq,
	}, start
}

func (st *Stream) Next(ctx context.Context) (*model.CursorReset, []model.RawEvent, <-chan struct{}, error) {
	reset := st.reset
	st.reset = nil
	if st.b.closedFlag.Load() {
		return reset, nil, nil, ErrBrokerClosed
	}
	w, evs, wait, err := st.b.store.Read(ctx, st.id, st.isCmd, st.cursor, streamBatch, st.buf[:0])
	st.buf = evs
	if err == nil && (w.Epoch != st.Epoch || st.cursor+1 < w.EarliestSeq || st.cursor > w.LatestSeq) {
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
	if st.unwatch == nil {
		return
	}
	st.unwatch()
	st.unwatch = nil
	st.b.track(st.id, st.isCmd, -1)
}
