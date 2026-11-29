package broker

import (
	"context"

	"github.com/muyuzhong/seamline/internal/model"
)

func caughtUp(after, head model.Cursor) bool {
	return after == head || (after.IsZero() && head.Seq == 0)
}

func readFrom(after, head model.Cursor) uint64 {
	if after.Epoch == head.Epoch && after.Seq <= head.Seq {
		return after.Seq
	}
	return 0
}

func resetReason(after, head model.Cursor, earliest uint64) string {
	switch {
	case after.IsZero():
		return ""
	case after.Epoch != head.Epoch:
		return model.ResetEpochMismatch
	case after.Seq > head.Seq:
		return model.ResetCursorAhead
	case after.Seq+1 < earliest:
		return model.ResetCursorExpired
	default:
		return ""
	}
}

func resetDelivery(reason string, after model.Cursor, snap subSnapshot, meta model.SessionMeta) model.Delivery {
	return model.Delivery{
		Kind: model.DeliveryCursorReset,
		Reset: &model.CursorReset{
			Reason:            reason,
			RequestedEpoch:    after.Epoch,
			RequestedSeq:      after.Seq,
			CurrentEpoch:      snap.head.Epoch,
			EarliestSeq:       min(meta.EarliestSeq, snap.head.Seq+1),
			LatestSeq:         snap.head.Seq,
			ActiveRunStartSeq: snap.runStart,
		},
	}
}

func (s *subscriber) replay(ctx context.Context, actor *sessionActor, after model.Cursor, snap subSnapshot) bool {
	if caughtUp(after, snap.head) {
		return true
	}
	from := readFrom(after, snap.head)
	events, meta, err := actor.store.ReadAfter(ctx, actor.sessionID, from)
	if err != nil {
		s.fail(err)
		return false
	}
	if meta.Epoch != snap.head.Epoch {
		s.fail(ErrInsufficientState)
		return false
	}
	if reason := resetReason(after, snap.head, meta.EarliestSeq); reason != "" && !s.send(ctx, resetDelivery(reason, after, snap, meta)) {
		return false
	}
	return s.replayEvents(ctx, events, max(from+1, meta.EarliestSeq), snap.head.Seq)
}

func (s *subscriber) replayEvents(ctx context.Context, events []model.Event, want, last uint64) bool {
	for _, ev := range events {
		if ev.Seq > last {
			break
		}
		if ev.Seq != want {
			s.fail(ErrInsufficientState)
			return false
		}
		if !s.send(ctx, eventDelivery(ev)) {
			return false
		}
		want++
	}
	if want <= last {
		s.fail(ErrInsufficientState)
		return false
	}
	return true
}
