package broker

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/muyuzhong/seamline/internal/hotwindow"
	"github.com/muyuzhong/seamline/internal/model"
)

type sessionActor struct {
	mu             sync.Mutex
	sessionID      string
	epoch          string
	runStart       uint64
	runActiveAt    time.Time
	events         feed
	commands       feed
	lastActiveNano atomic.Int64
	pins           atomic.Int32
}

func newSessionActor(meta model.SessionMeta, store hotwindow.Storage, idemWindow time.Duration) *sessionActor {
	return &sessionActor{
		sessionID:   meta.SessionID,
		epoch:       meta.Epoch,
		runStart:    meta.ActiveRunStartSeq,
		runActiveAt: meta.UpdatedAt,
		events: newFeed(store.Append, store.ReadAfter,
			func(m model.SessionMeta) uint64 { return m.EarliestSeq }, meta.LatestSeq, idemWindow),
		commands: newFeed(store.AppendCommand, store.ReadCommandsAfter,
			func(m model.SessionMeta) uint64 { return m.CommandEarliestSeq }, meta.CommandLatestSeq, idemWindow),
	}
}

func (a *sessionActor) touch() {
	a.lastActiveNano.Store(time.Now().UnixNano())
}

func (a *sessionActor) pin() {
	a.pins.Add(1)
	a.touch()
}

func (a *sessionActor) unpin() {
	a.touch()
	a.pins.Add(-1)
}

func eventDelivery(ev model.Event) model.Delivery {
	return model.Delivery{Kind: model.DeliveryEvent, Event: ev}
}

func (a *sessionActor) commitLocked(ctx context.Context, f *feed, e model.Entry) (model.Event, error) {
	ev, meta, err := f.commit(ctx, a.sessionID, e)
	if err != nil {
		return model.Event{}, err
	}
	// UpdatedAt moves only with events, so commands never extend the run idle deadline.
	f.head, a.runStart, a.runActiveAt = ev.Seq, meta.ActiveRunStartSeq, meta.UpdatedAt
	f.fanOutLocked(eventDelivery(ev))
	return ev, nil
}

func (a *sessionActor) attachLocked(f *feed, sub *subscriber) subSnapshot {
	f.subscribers[sub] = struct{}{}
	a.touch()
	return subSnapshot{head: model.Cursor{Epoch: a.epoch, Seq: f.head}, runStart: a.runStart}
}

func (a *sessionActor) detach(f *feed, sub *subscriber) {
	a.mu.Lock()
	defer a.mu.Unlock()
	f.dropLocked(sub, nil)
	a.touch()
}

func (a *sessionActor) closeSubscribers(err error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, f := range []*feed{&a.events, &a.commands} {
		for sub := range f.subscribers {
			f.dropLocked(sub, err)
		}
	}
}

func (a *sessionActor) subscriberCount() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.events.subscribers)
}

func (a *sessionActor) evictable(now time.Time, idleTTL time.Duration) bool {
	// TryLock: this runs under b.mu, which must never wait on actor.mu.
	if a.pins.Load() > 0 || !a.mu.TryLock() {
		return false
	}
	defer a.mu.Unlock()
	idle := now.Sub(time.Unix(0, a.lastActiveNano.Load())) > idleTTL
	listening := len(a.events.subscribers) + len(a.commands.subscribers)
	return idle && a.pins.Load() == 0 && listening == 0 && a.runStart == 0
}
