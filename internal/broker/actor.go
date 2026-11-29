package broker

import (
	"context"
	"encoding/json"
	"sync"
	"sync/atomic"
	"time"

	"github.com/muyuzhong/seamline/internal/hotwindow"
	"github.com/muyuzhong/seamline/internal/model"
)

type sessionActor struct {
	mu             sync.Mutex
	sessionID      string
	store          hotwindow.Storage
	epoch          string
	latestSeq      uint64
	runStart       uint64
	runActiveAt    time.Time
	idem           idemIndex
	subscribers    map[*subscriber]struct{}
	lastActiveNano atomic.Int64
	pins           atomic.Int32
}

func newSessionActor(meta model.SessionMeta, store hotwindow.Storage, idemWindow time.Duration) *sessionActor {
	return &sessionActor{
		sessionID:   meta.SessionID,
		store:       store,
		epoch:       meta.Epoch,
		latestSeq:   meta.LatestSeq,
		runStart:    meta.ActiveRunStartSeq,
		runActiveAt: meta.UpdatedAt,
		idem:        idemIndex{window: idemWindow},
		subscribers: make(map[*subscriber]struct{}),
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

func (a *sessionActor) appendLocked(ctx context.Context, eventType string, payload json.RawMessage) (model.Event, error) {
	ev, meta, err := a.store.Append(ctx, a.sessionID, eventType, payload)
	if err != nil {
		return model.Event{}, err
	}
	a.latestSeq, a.runStart = ev.Seq, meta.ActiveRunStartSeq
	if a.runStart != 0 {
		a.runActiveAt = ev.CreatedAt
	}
	a.fanOutLocked(eventDelivery(ev))
	return ev, nil
}

func (a *sessionActor) fanOutLocked(d model.Delivery) {
	for sub := range a.subscribers {
		select {
		case sub.live <- d:
		default:
			a.dropLocked(sub, ErrSlowSubscriber)
		}
	}
}

func (a *sessionActor) attachLocked(sub *subscriber) subSnapshot {
	a.subscribers[sub] = struct{}{}
	a.touch()
	return subSnapshot{head: model.Cursor{Epoch: a.epoch, Seq: a.latestSeq}, runStart: a.runStart}
}

func (a *sessionActor) dropLocked(sub *subscriber, err error) {
	delete(a.subscribers, sub)
	// Fail before closing so the pump, woken by the close, reports the cause.
	sub.fail(err)
	close(sub.live)
	sub.cancel()
}

func (a *sessionActor) detach(sub *subscriber) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, ok := a.subscribers[sub]; ok {
		a.dropLocked(sub, nil)
	}
	a.touch()
}

func (a *sessionActor) closeSubscribers(err error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for sub := range a.subscribers {
		a.dropLocked(sub, err)
	}
}

func (a *sessionActor) subscriberCount() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.subscribers)
}

func (a *sessionActor) evictable(now time.Time, idleTTL time.Duration) bool {
	// TryLock: this runs under b.mu, which must never wait on actor.mu.
	if a.pins.Load() > 0 || !a.mu.TryLock() {
		return false
	}
	defer a.mu.Unlock()
	idle := now.Sub(time.Unix(0, a.lastActiveNano.Load())) > idleTTL
	return idle && a.pins.Load() == 0 && len(a.subscribers) == 0 && a.runStart == 0
}
