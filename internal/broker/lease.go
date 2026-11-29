package broker

import (
	"context"
	"time"

	"github.com/muyuzhong/seamline/internal/model"
)

func (b *Broker) Heartbeat(ctx context.Context, sessionID string, req model.HeartbeatRequest) (model.Lease, error) {
	if err := b.checkOpen(ctx); err != nil {
		return model.Lease{}, err
	}
	if sessionID == "" || req.RunID == "" || req.LeaseTTLMs < 0 {
		return model.Lease{}, ErrInvalidInput
	}
	var lease model.Lease
	err := b.withActorLocked(ctx, sessionID, func(a *sessionActor) error {
		meta, err := b.store.RenewLease(ctx, sessionID, req.RunID, b.leaseTTL(req.LeaseTTLMs))
		if err != nil {
			return err
		}
		a.meta, lease = meta, *meta.Lease
		return nil
	})
	return lease, err
}

func (b *Broker) leaseTTL(requestedMs int64) time.Duration {
	limit, ttl := b.cfg.ActiveRunIdleTimeout, b.cfg.LeaseTTL
	if requestedMs > 0 {
		ttl = time.Duration(min(requestedMs, limit.Milliseconds())) * time.Millisecond
	}
	return min(ttl, limit)
}
