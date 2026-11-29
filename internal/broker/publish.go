package broker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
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

func validRunPolicy(req model.PublishRequest) bool {
	switch req.RunPolicy {
	case "":
		return true
	case model.RunPolicyReject:
		return req.Type == model.TypeRunStarted
	case model.RunPolicyInterrupt, model.RunPolicyEnqueue:
		return req.Type == model.TypeRunStarted && req.RunID != ""
	default:
		return false
	}
}

func (b *Broker) validatePublishRequest(sessionID string, req model.PublishRequest) error {
	if sessionID == "" || req.Type == "" || (hasJSON(req.Payload) && !json.Valid(req.Payload)) {
		return ErrInvalidInput
	}
	if (needsInterruptID(req.Type) && req.InterruptID == "") || !validRunPolicy(req) {
		return ErrInvalidInput
	}
	if len(req.Payload) > b.cfg.MaxEventBytes {
		return ErrEventTooLarge
	}
	return nil
}

func entryOf(req model.PublishRequest) model.Entry {
	return model.Entry{Type: req.Type, RunID: req.RunID, InterruptID: req.InterruptID, RunPolicy: req.RunPolicy, Payload: payloadOrNil(req.Payload)}
}

func (b *Broker) Publish(ctx context.Context, sessionID string, req model.PublishRequest) (model.PublishResult, error) {
	return b.publish(ctx, sessionID, req, eventFeed)
}

func (b *Broker) Submit(ctx context.Context, sessionID string, req model.PublishRequest) (model.PublishResult, error) {
	if req.RunPolicy != "" {
		return model.PublishResult{}, ErrInvalidInput
	}
	return b.publish(ctx, sessionID, req, commandFeed)
}

func (b *Broker) publish(ctx context.Context, sessionID string, req model.PublishRequest, pick feedOf) (model.PublishResult, error) {
	if err := b.checkOpen(ctx); err != nil {
		return model.PublishResult{}, err
	}
	if err := b.validatePublishRequest(sessionID, req); err != nil {
		return model.PublishResult{}, err
	}
	actor, err := b.acquireActor(ctx, sessionID)
	if err != nil {
		return model.PublishResult{}, err
	}
	defer actor.unpin()

	res, w, err := b.publishOrEnqueue(ctx, actor, pick(actor), req)
	if w == nil {
		return res, err
	}
	return b.awaitTurn(ctx, actor, w)
}

func (b *Broker) publishOrEnqueue(ctx context.Context, a *sessionActor, f *feed, req model.PublishRequest) (model.PublishResult, *runWaiter, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := b.checkOpen(ctx); err != nil {
		return model.PublishResult{}, nil, err
	}
	res, err := a.publishLocked(ctx, f, req, time.Now())
	if req.RunPolicy != model.RunPolicyEnqueue || !errors.Is(err, ErrActiveRunExists) {
		return res, nil, err
	}
	w, err := a.enqueueLocked(ctx, req)
	return model.PublishResult{}, w, err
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
