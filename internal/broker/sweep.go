package broker

import (
	"context"
	"encoding/json"
	"time"

	"github.com/muyuzhong/seamline/internal/model"
)

var (
	idleTimeoutPayload = json.RawMessage(`{"reason":"idle_timeout"}`)
	workerLostPayload  = json.RawMessage(`{"reason":"worker_lost"}`)
)

func (b *Broker) sweepLoop() {
	defer b.sweepWg.Done()
	seal := time.NewTicker(min(b.cfg.SweepInterval, time.Second))
	defer seal.Stop()
	sweep := time.NewTicker(b.cfg.SweepInterval)
	defer sweep.Stop()

	for {
		select {
		case <-b.doneCh:
			return
		case <-seal.C:
			b.sealExpiredRuns(time.Now())
		case <-sweep.C:
			b.sweepOnce(time.Now())
		}
	}
}

func (b *Broker) sweepOnce(now time.Time) {
	ctx := context.Background()
	_ = b.store.Touch(ctx, b.evictIdleActors(now)...)
	_ = b.store.Sweep(ctx)
}

func (b *Broker) sealExpiredRuns(now time.Time) {
	b.mu.RLock()
	actors := make([]*sessionActor, 0, len(b.actors))
	for _, actor := range b.actors {
		actors = append(actors, actor)
	}
	b.mu.RUnlock()

	// No pins needed: eviction runs on this goroutine too and never drops an actor with an active run.
	for _, actor := range actors {
		if actor.mu.TryLock() {
			actor.sealIfExpiredLocked(now, b.cfg.ActiveRunIdleTimeout)
			actor.mu.Unlock()
		}
	}
}

func (a *sessionActor) sealIfExpiredLocked(now time.Time, idleTimeout time.Duration) {
	m := a.meta
	if m.ActiveRunStartSeq == 0 {
		return
	}
	// Commands never move UpdatedAt, so they cannot extend the idle deadline.
	deadline, reason := m.UpdatedAt.Add(idleTimeout), idleTimeoutPayload
	if m.Lease != nil {
		deadline, reason = m.Lease.ExpiresAt, workerLostPayload
	}
	if now.Before(deadline) {
		return
	}
	_, _ = a.commitLocked(context.Background(), &a.events, model.Entry{Type: model.TypeRunFailed, Payload: reason})
}

func (b *Broker) evictIdleActors(now time.Time) []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil
	}
	live := make([]string, 0, len(b.actors))
	for id, actor := range b.actors {
		if actor.evictable(now, b.cfg.IdleSessionTTL) {
			delete(b.actors, id)
			continue
		}
		live = append(live, id)
	}
	return live
}
