package broker

import (
	"cmp"
	"context"
	"slices"
	"time"

	"github.com/muyuzhong/seamline/internal/model"
)

type turnOutcome struct {
	res model.PublishResult
	err error
}

type runWaiter struct {
	ctx  context.Context
	req  model.PublishRequest
	done chan turnOutcome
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
		// A retry with the same key inherits the slot of its first attempt, which may sit on a half-open connection.
		a.queue[i].done <- turnOutcome{err: ErrActiveRunExists}
		a.queue[i] = w
	}
	return w, nil
}

func (a *sessionActor) startQueuedLocked() {
	for len(a.queue) > 0 && a.meta.ActiveRunStartSeq == 0 {
		w := a.queue[0]
		a.queue = slices.Delete(a.queue, 0, 1)
		w.done <- a.startLocked(w)
	}
}

func (a *sessionActor) startLocked(w *runWaiter) turnOutcome {
	select {
	case <-a.closed:
		return turnOutcome{err: ErrBrokerClosed}
	default:
	}
	if err := w.ctx.Err(); err != nil {
		return turnOutcome{err: err}
	}
	res, err := a.publishLocked(w.ctx, &a.events, w.req, time.Now())
	return turnOutcome{res: res, err: err}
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
	// A waiter leaves the queue only under a.mu together with its outcome, so done is ready.
	out := <-w.done
	return out.res, out.err
}
