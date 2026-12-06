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
	meta           model.SessionMeta
	events         feed
	commands       feed
	queue          []*runWaiter
	closed         <-chan struct{}
	activeRuns     *sync.Map
	lastActiveNano atomic.Int64
	pins           atomic.Int32 // >=0 active pin count; -1 once evicted
}

func newSessionActor(meta model.SessionMeta, store hotwindow.Storage, memStore *hotwindow.MemoryStorage, idemWindow time.Duration, closed <-chan struct{}, activeRuns *sync.Map) *sessionActor {
	a := &sessionActor{
		sessionID:  meta.SessionID,
		meta:       meta,
		closed:     closed,
		activeRuns: activeRuns,
	}
	a.lastActiveNano.Store(time.Now().UnixNano())
	a.events.init(store.Append, store.ReadAfter, memStore, false,
		func(m model.SessionMeta) uint64 { return m.EarliestSeq },
		func(m model.SessionMeta) uint64 { return m.LatestSeq }, idemWindow)
	a.commands.init(store.AppendCommand, store.ReadCommandsAfter, memStore, true,
		func(m model.SessionMeta) uint64 { return m.CommandEarliestSeq },
		func(m model.SessionMeta) uint64 { return m.CommandLatestSeq }, idemWindow)
	return a
}

func (a *sessionActor) touch() {
	a.lastActiveNano.Store(time.Now().UnixNano())
}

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

func (a *sessionActor) unpin() {
	a.touch()
	a.pins.Add(-1)
}

func eventDelivery(ev model.Event) model.Delivery {
	return model.Delivery{Kind: model.DeliveryEvent, Event: ev}
}

func (a *sessionActor) commitLocked(ctx context.Context, f *feed, e model.Entry) (model.Event, error) {
	wasActive := a.meta.ActiveRunStartSeq != 0
	evs, meta, err := f.commit(ctx, a.sessionID, e)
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
		f.fanOutLocked(eventDelivery(ev))
	}
	// Handing off in the same critical section puts the next run_started right after the run end.
	a.startQueuedLocked()
	return evs[len(evs)-1], nil
}

func (a *sessionActor) attachLocked(f *feed, sub *subscriber) subSnapshot {
	f.addLocked(sub)
	a.touch()
	return subSnapshot{head: model.Cursor{Epoch: a.meta.Epoch, Seq: f.latest(a.meta)}, runStart: a.meta.ActiveRunStartSeq}
}

func (a *sessionActor) detach(f *feed, sub *subscriber, err error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	f.dropLocked(sub, err)
	a.touch()
}

func (a *sessionActor) closeSubscribers(err error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, f := range []*feed{&a.events, &a.commands} {
		for len(f.subs) > 0 {
			f.dropLocked(f.subs[len(f.subs)-1], err)
		}
	}
}

func (a *sessionActor) evictable(now time.Time, idleTTL time.Duration) bool {
	// TryLock: this runs under b.mu, which must never wait on actor.mu.
	if a.pins.Load() != 0 || !a.mu.TryLock() {
		return false
	}
	defer a.mu.Unlock()
	idle := now.Sub(time.Unix(0, a.lastActiveNano.Load())) > idleTTL
	listening := len(a.events.subs) + len(a.commands.subs)
	if !idle || listening != 0 || a.meta.ActiveRunStartSeq != 0 {
		return false
	}
	return a.pins.CompareAndSwap(0, -1)
}
