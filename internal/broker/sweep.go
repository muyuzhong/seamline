package broker

import (
	"context"
	"encoding/json"
	"time"

	"github.com/muyuzhong/seamline/internal/model"
)

var idleTimeoutPayload = json.RawMessage(`{"reason":"idle_timeout"}`)

func (b *Broker) sweepLoop() {
	defer b.sweepWg.Done()
	ticker := time.NewTicker(b.cfg.SweepInterval)
	defer ticker.Stop()

	for {
		select {
		case <-b.doneCh:
			return
		case <-ticker.C:
			b.sweepOnce(time.Now())
		}
	}
}

func (b *Broker) sweepOnce(now time.Time) {
	b.sealIdleRuns(now)
	ctx := context.Background()
	_ = b.store.Touch(ctx, b.evictIdleActors(now)...)
	_ = b.store.Sweep(ctx)
}

func (b *Broker) sealIdleRuns(now time.Time) {
	b.mu.RLock()
	actors := make([]*sessionActor, 0, len(b.actors))
	for _, actor := range b.actors {
		actors = append(actors, actor)
	}
	b.mu.RUnlock()

	// No pins needed: eviction runs after sealing in this pass and never drops an actor with an active run.
	for _, actor := range actors {
		if actor.mu.TryLock() {
			actor.sealIfIdleLocked(now, b.cfg.ActiveRunIdleTimeout)
			actor.mu.Unlock()
		}
	}
}

func (a *sessionActor) sealIfIdleLocked(now time.Time, timeout time.Duration) {
	if a.runStart == 0 || now.Sub(a.runActiveAt) < timeout {
		return
	}
	_, _ = a.commitLocked(context.Background(), &a.events, model.Entry{Type: model.TypeRunFailed, Payload: idleTimeoutPayload})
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
