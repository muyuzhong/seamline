package broker

import (
	"bytes"
	"context"
	"encoding/json"
	"time"

	"github.com/muyuzhong/seamline/internal/model"
)

type idemEntry struct {
	seq       uint64
	expiresAt time.Time
}

type idemIndex struct {
	window  time.Duration
	seqs    map[string]idemEntry
	pruneAt time.Time
}

func (x *idemIndex) lookup(key string, now time.Time) (uint64, bool) {
	e, ok := x.seqs[key]
	return e.seq, ok && now.Before(e.expiresAt)
}

func (x *idemIndex) remember(key string, seq uint64, now time.Time) {
	if key == "" {
		return
	}
	if x.seqs == nil {
		x.seqs = make(map[string]idemEntry)
	}
	if !now.Before(x.pruneAt) {
		for k, e := range x.seqs {
			if !now.Before(e.expiresAt) {
				delete(x.seqs, k)
			}
		}
		x.pruneAt = now.Add(x.window)
	}
	x.seqs[key] = idemEntry{seq: seq, expiresAt: now.Add(x.window)}
}

func hasJSON(raw json.RawMessage) bool {
	return len(bytes.TrimSpace(raw)) > 0
}

func payloadOrNil(raw json.RawMessage) json.RawMessage {
	if !hasJSON(raw) {
		return nil
	}
	return raw
}

func needsInterruptID(eventType string) bool {
	return eventType == model.TypeApprovalRequested || eventType == model.TypeApprovalResolved
}

func (b *Broker) validatePublishRequest(sessionID string, req model.PublishRequest) error {
	if sessionID == "" || req.Type == "" || (hasJSON(req.Payload) && !json.Valid(req.Payload)) {
		return ErrInvalidInput
	}
	if needsInterruptID(req.Type) && req.InterruptID == "" {
		return ErrInvalidInput
	}
	if len(req.Payload) > b.cfg.MaxEventBytes {
		return ErrEventTooLarge
	}
	return nil
}

func entryOf(req model.PublishRequest) model.Entry {
	return model.Entry{Type: req.Type, RunID: req.RunID, InterruptID: req.InterruptID, Payload: payloadOrNil(req.Payload)}
}

func (b *Broker) Publish(ctx context.Context, sessionID string, req model.PublishRequest) (model.PublishResult, error) {
	return b.publish(ctx, sessionID, req, eventFeed)
}

func (b *Broker) Submit(ctx context.Context, sessionID string, req model.PublishRequest) (model.PublishResult, error) {
	return b.publish(ctx, sessionID, req, commandFeed)
}

func (b *Broker) publish(ctx context.Context, sessionID string, req model.PublishRequest, pick feedOf) (model.PublishResult, error) {
	if err := b.checkOpen(ctx); err != nil {
		return model.PublishResult{}, err
	}
	if err := b.validatePublishRequest(sessionID, req); err != nil {
		return model.PublishResult{}, err
	}
	var res model.PublishResult
	err := b.withActorLocked(ctx, sessionID, func(a *sessionActor) (err error) {
		res, err = a.publishLocked(ctx, pick(a), req, time.Now())
		return err
	})
	return res, err
}

func (b *Broker) withActorLocked(ctx context.Context, sessionID string, fn func(*sessionActor) error) error {
	actor, err := b.acquireActor(ctx, sessionID)
	if err != nil {
		return err
	}
	defer actor.unpin()

	actor.mu.Lock()
	defer actor.mu.Unlock()
	if err := b.checkOpen(ctx); err != nil {
		return err
	}
	return fn(actor)
}

func (a *sessionActor) publishLocked(ctx context.Context, f *feed, req model.PublishRequest, now time.Time) (model.PublishResult, error) {
	a.touch()
	if seq, ok := f.idem.lookup(req.IdempotencyKey, now); ok {
		return model.PublishResult{Epoch: a.meta.Epoch, Seq: seq, Deduplicated: true}, nil
	}
	ev, err := a.commitLocked(ctx, f, entryOf(req))
	if err != nil {
		return model.PublishResult{}, err
	}
	f.idem.remember(req.IdempotencyKey, ev.Seq, now)
	return model.PublishResult{Epoch: ev.Epoch, Seq: ev.Seq}, nil
}
