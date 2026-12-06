package broker

import (
	"context"
	"sync"

	"github.com/muyuzhong/seamline/internal/model"
)

type Subscription struct {
	Epoch  string
	Events <-chan model.Delivery
	Cancel func()
	Err    func() error
}

type Stream struct {
	Epoch string
	Live  <-chan model.Delivery
	actor *sessionActor
	feed  *feed
	sub   *subscriber
	after model.Cursor
	snap  subSnapshot
}

func (st *Stream) Replay(ctx context.Context) (*model.CursorReset, []model.Event, error) {
	return replayLog(ctx, st.actor.sessionID, st.feed, st.after, st.snap)
}

func (st *Stream) ReplayCached(ctx context.Context, dst []byte, onReset func([]byte, *model.CursorReset) ([]byte, error), encode EventEncoder) ([]byte, bool, error) {
	return replayCached(ctx, st.actor.sessionID, st.feed, st.after, st.snap, dst, onReset, encode)
}

func (st *Stream) Close() {
	st.actor.detach(st.feed, st.sub, nil)
}

func (st *Stream) Err() error {
	return st.sub.Err()
}

type subSnapshot struct {
	head     model.Cursor
	runStart uint64
}

type subscriber struct {
	live     chan model.Delivery
	out      chan model.Delivery
	stopCh   chan struct{}
	stopOnce sync.Once
	errMu    sync.Mutex
	err      error
	closed   bool
	stopCtx  func() bool
}

func newSubscriber(buffer int) *subscriber {
	return &subscriber{live: make(chan model.Delivery, buffer)}
}

func (s *subscriber) cancelPump() {
	s.stopOnce.Do(func() {
		if s.stopCh != nil {
			close(s.stopCh)
		}
	})
}

func (s *subscriber) bindStop(stop func() bool) {
	s.errMu.Lock()
	already := s.closed
	if !already {
		s.stopCtx = stop
	}
	s.errMu.Unlock()
	if already {
		stop()
	}
}

func (s *subscriber) signalStop() {
	s.errMu.Lock()
	s.closed = true
	stop := s.stopCtx
	s.stopCtx = nil
	s.errMu.Unlock()
	if stop != nil {
		stop()
	}
	s.cancelPump()
}

func (s *subscriber) fail(err error) {
	if err == nil {
		return
	}
	s.errMu.Lock()
	defer s.errMu.Unlock()
	if s.err == nil {
		s.err = err
	}
}

func (s *subscriber) Err() error {
	s.errMu.Lock()
	defer s.errMu.Unlock()
	return s.err
}

func (b *Broker) Subscribe(ctx context.Context, sessionID string, after model.Cursor) (*Subscription, error) {
	return b.subscribe(ctx, sessionID, after, eventFeed)
}

func (b *Broker) SubscribeCommands(ctx context.Context, sessionID string, after model.Cursor) (*Subscription, error) {
	return b.subscribe(ctx, sessionID, after, commandFeed)
}

func (b *Broker) OpenStream(ctx context.Context, sessionID string, after model.Cursor) (*Stream, error) {
	return b.openStream(ctx, sessionID, after, eventFeed)
}

func (b *Broker) OpenCommandStream(ctx context.Context, sessionID string, after model.Cursor) (*Stream, error) {
	return b.openStream(ctx, sessionID, after, commandFeed)
}

func (b *Broker) openStream(ctx context.Context, sessionID string, after model.Cursor, pick feedOf) (*Stream, error) {
	actor, f, sub, snap, err := b.attachSub(ctx, sessionID, after, pick, false)
	if err != nil {
		return nil, err
	}
	return &Stream{Epoch: snap.head.Epoch, Live: sub.live, actor: actor, feed: f, sub: sub, after: after, snap: snap}, nil
}

func (b *Broker) subscribe(ctx context.Context, sessionID string, after model.Cursor, pick feedOf) (*Subscription, error) {
	actor, f, sub, snap, err := b.attachSub(ctx, sessionID, after, pick, true)
	if err != nil {
		return nil, err
	}
	if sub.out == nil {
		cancelWith := func(err error) { actor.detach(f, sub, err) }
		sub.bindStop(context.AfterFunc(ctx, func() { cancelWith(ctx.Err()) }))
		return &Subscription{Epoch: snap.head.Epoch, Events: sub.live, Cancel: func() { cancelWith(nil) }, Err: sub.Err}, nil
	}
	if err := b.reserveSubSlot(); err != nil {
		actor.detach(f, sub, err)
		return nil, err
	}
	go b.pump(ctx, actor, f, sub, after, snap)
	return &Subscription{Epoch: snap.head.Epoch, Events: sub.out, Cancel: sub.cancelPump, Err: sub.Err}, nil
}

func (b *Broker) attachSub(ctx context.Context, sessionID string, after model.Cursor, pick feedOf, allowPump bool) (*sessionActor, *feed, *subscriber, subSnapshot, error) {
	if err := b.checkOpen(ctx); err != nil {
		return nil, nil, nil, subSnapshot{}, err
	}
	if sessionID == "" {
		return nil, nil, nil, subSnapshot{}, ErrInvalidInput
	}
	actor, err := b.acquireActor(ctx, sessionID)
	if err != nil {
		return nil, nil, nil, subSnapshot{}, err
	}
	defer actor.unpin()

	sub, f := newSubscriber(b.cfg.SubscriberBufferSize), pick(actor)
	snap, err := b.attach(ctx, actor, f, sub, after, allowPump)
	if err != nil {
		return nil, nil, nil, subSnapshot{}, err
	}
	return actor, f, sub, snap, nil
}

func (b *Broker) reserveSubSlot() error {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed {
		return ErrBrokerClosed
	}
	b.subWg.Add(1)
	return nil
}

func (b *Broker) attach(ctx context.Context, actor *sessionActor, f *feed, sub *subscriber, after model.Cursor, allowPump bool) (subSnapshot, error) {
	actor.mu.Lock()
	defer actor.mu.Unlock()
	// Checked under actor.mu so Close, which drops subscribers under actor.mu, cannot miss this one.
	if err := b.checkOpen(ctx); err != nil {
		return subSnapshot{}, err
	}
	snap := actor.attachLocked(f, sub)
	if allowPump && !caughtUp(after, snap.head) {
		sub.out = make(chan model.Delivery, b.cfg.SubscriberBufferSize)
		sub.stopCh = make(chan struct{})
	}
	return snap, nil
}

func (b *Broker) pump(ctx context.Context, actor *sessionActor, f *feed, sub *subscriber, after model.Cursor, snap subSnapshot) {
	defer b.subWg.Done()
	defer close(sub.out)
	defer actor.detach(f, sub, nil)

	if sub.replay(ctx, actor.sessionID, f, after, snap) {
		sub.forward(ctx)
	}
}

func (s *subscriber) stopped(ctx context.Context) bool {
	select {
	case <-ctx.Done():
		s.fail(ctx.Err())
		return true
	case <-s.stopCh:
		return true
	default:
		return false
	}
}

func (s *subscriber) send(ctx context.Context, d model.Delivery) bool {
	if s.stopped(ctx) {
		return false
	}
	select {
	case s.out <- d:
		return true
	case <-ctx.Done():
		s.fail(ctx.Err())
		return false
	case <-s.stopCh:
		return false
	}
}

func (s *subscriber) forward(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			s.fail(ctx.Err())
			return
		case <-s.stopCh:
			return
		case d, ok := <-s.live:
			if !ok || !s.send(ctx, d) {
				return
			}
		}
	}
}
