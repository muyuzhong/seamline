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

type subSnapshot struct {
	head     model.Cursor
	runStart uint64
}

type subscriber struct {
	live     chan model.Delivery
	out      chan model.Delivery
	stop     chan struct{}
	stopOnce sync.Once
	errMu    sync.Mutex
	err      error
}

func newSubscriber(buffer int) *subscriber {
	return &subscriber{
		live: make(chan model.Delivery, buffer),
		out:  make(chan model.Delivery),
		stop: make(chan struct{}),
	}
}

func (s *subscriber) cancel() {
	s.stopOnce.Do(func() { close(s.stop) })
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

func (b *Broker) subscribe(ctx context.Context, sessionID string, after model.Cursor, pick feedOf) (*Subscription, error) {
	if err := b.checkOpen(ctx); err != nil {
		return nil, err
	}
	if sessionID == "" {
		return nil, ErrInvalidInput
	}
	actor, err := b.acquireActor(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	defer actor.unpin()

	if err := b.reserveSubSlot(); err != nil {
		return nil, err
	}
	sub, f := newSubscriber(b.cfg.SubscriberBufferSize), pick(actor)
	snap, err := b.attach(ctx, actor, f, sub)
	if err != nil {
		b.subWg.Done()
		return nil, err
	}
	go b.pump(ctx, actor, f, sub, after, snap)
	return &Subscription{Epoch: snap.head.Epoch, Events: sub.out, Cancel: sub.cancel, Err: sub.Err}, nil
}

func (b *Broker) reserveSubSlot() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrBrokerClosed
	}
	b.subWg.Add(1)
	return nil
}

func (b *Broker) attach(ctx context.Context, actor *sessionActor, f *feed, sub *subscriber) (subSnapshot, error) {
	actor.mu.Lock()
	defer actor.mu.Unlock()
	// Checked under actor.mu so Close, which drops subscribers under actor.mu, cannot miss this one.
	if err := b.checkOpen(ctx); err != nil {
		return subSnapshot{}, err
	}
	return actor.attachLocked(f, sub), nil
}

func (b *Broker) pump(ctx context.Context, actor *sessionActor, f *feed, sub *subscriber, after model.Cursor, snap subSnapshot) {
	defer b.subWg.Done()
	defer close(sub.out)
	defer actor.detach(f, sub)

	if sub.replay(ctx, actor.sessionID, f, after, snap) {
		sub.forward(ctx)
	}
}

func (s *subscriber) stopped(ctx context.Context) bool {
	select {
	case <-ctx.Done():
		s.fail(ctx.Err())
		return true
	case <-s.stop:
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
	case <-s.stop:
		return false
	}
}

func (s *subscriber) forward(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			s.fail(ctx.Err())
			return
		case <-s.stop:
			return
		case d, ok := <-s.live:
			if !ok || !s.send(ctx, d) {
				return
			}
		}
	}
}
