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

func cursorReset(reason string, after model.Cursor, snap subSnapshot, earliest uint64) *model.CursorReset {
	return &model.CursorReset{
		Reason:            reason,
		RequestedEpoch:    after.Epoch,
		RequestedSeq:      after.Seq,
		CurrentEpoch:      snap.head.Epoch,
		EarliestSeq:       min(earliest, snap.head.Seq+1),
		LatestSeq:         snap.head.Seq,
		ActiveRunStartSeq: snap.runStart,
	}
}

func replayLog(ctx context.Context, sessionID string, f *feed, after model.Cursor, snap subSnapshot) (*model.CursorReset, []model.Event, error) {
	if caughtUp(after, snap.head) {
		return nil, nil, nil
	}
	from := readFrom(after, snap.head)
	events, meta, err := f.read(ctx, sessionID, from)
	if err != nil {
		return nil, nil, err
	}
	if meta.Epoch != snap.head.Epoch {
		return nil, nil, ErrInsufficientState
	}
	earliest := f.earliest(meta)
	var reset *model.CursorReset
	if reason := resetReason(after, snap.head, earliest); reason != "" {
		reset = cursorReset(reason, after, snap, earliest)
	}
	valid, err := validateReplay(events, max(from+1, earliest), snap.head.Seq)
	return reset, valid, err
}

func replayChunk(chunk []model.Event, want, last uint64) (int, uint64, bool) {
	n := 0
	for i := range chunk {
		seq := chunk[i].Seq
		if seq > last {
			return n, want, true
		}
		if seq != want {
			return n, want, false
		}
		n++
		want++
	}
	return n, want, true
}

func validateReplay(events []model.Event, want, last uint64) ([]model.Event, error) {
	n, next, ok := replayChunk(events, want, last)
	if !ok || next <= last {
		return events[:n], ErrInsufficientState
	}
	return events[:n], nil
}

const maxInLockReplay = 2048

func replayCached(ctx context.Context, sessionID string, f *feed, after model.Cursor, snap subSnapshot, dst []byte, onReset func([]byte, *model.CursorReset) ([]byte, error), encode EventEncoder) ([]byte, bool, error) {
	if caughtUp(after, snap.head) {
		return dst, true, nil
	}
	if f.memStore == nil {
		return dst, false, nil
	}
	meta, ok, err := f.memStore.Stream(ctx, sessionID)
	if err != nil {
		return dst, true, err
	}
	if !ok || meta.Epoch != snap.head.Epoch {
		return dst, true, ErrInsufficientState
	}
	from := readFrom(after, snap.head)
	earliest := f.earliest(meta)
	if reason := resetReason(after, snap.head, earliest); reason != "" {
		dst, err = onReset(dst, cursorReset(reason, after, snap, earliest))
		if err != nil {
			return dst, true, err
		}
	}
	want := max(from+1, earliest)
	if want > snap.head.Seq {
		return dst, true, nil
	}
	if out, hit := f.frames.copyRange(dst, snap.head.Epoch, want, snap.head.Seq); hit {
		return out, true, nil
	}
	return fillFrameCache(ctx, sessionID, f, snap.head, earliest, want, dst, encode)
}

func fillFrameCache(ctx context.Context, sessionID string, f *feed, head model.Cursor, earliest, want uint64, dst []byte, encode EventEncoder) ([]byte, bool, error) {
	fc := &f.frames
	fc.mu.Lock()
	defer fc.mu.Unlock()
	if fc.coversLocked(head.Epoch, want, head.Seq) {
		start, end := fc.offsets[want-fc.first], fc.offsets[head.Seq-fc.first+1]
		return append(dst, fc.data[start:end]...), true, nil
	}
	if fc.epoch != head.Epoch {
		fc.resetLocked(head.Epoch, earliest)
	} else {
		fc.trimLocked(earliest)
	}
	var readAfter uint64
	if earliest > 0 {
		readAfter = earliest - 1
	}
	readAfter = max(readAfter, fc.topLocked())
	handled, replayErr := fillFromVisit(ctx, sessionID, f, fc, head, want, readAfter, encode)
	if !handled || replayErr != nil {
		return dst, handled, replayErr
	}
	if fc.coversLocked(head.Epoch, want, head.Seq) {
		start, end := fc.offsets[want-fc.first], fc.offsets[head.Seq-fc.first+1]
		return append(dst, fc.data[start:end]...), true, nil
	}
	return dst, false, nil
}

func fillFromVisit(ctx context.Context, sessionID string, f *feed, fc *frameCache, head model.Cursor, want, readAfter uint64, encode EventEncoder) (bool, error) {
	var (
		handled   bool
		replayErr error
	)
	visitErr := f.memStore.VisitAfter(ctx, sessionID, readAfter, f.isCommand, func(meta model.SessionMeta, p1, p2 []model.Event) {
		if len(p1)+len(p2) > maxInLockReplay {
			return
		}
		if meta.Epoch != head.Epoch {
			handled, replayErr = true, ErrInsufficientState
			return
		}
		curEarliest := f.earliest(meta)
		if curEarliest > want {
			handled, replayErr = true, ErrInsufficientState
			return
		}
		fillStart := readAfter + 1
		if curEarliest > fillStart {
			fc.resetLocked(head.Epoch, curEarliest)
			fillStart = curEarliest
		}
		handled = true
		replayErr = emitContiguous(p1, p2, fillStart, head.Seq, func(chunk []model.Event) {
			if handled && !fc.appendChunkLocked(chunk, encode) {
				handled = false
			}
		})
	})
	if visitErr != nil {
		return true, visitErr
	}
	return handled, replayErr
}

func emitContiguous(p1, p2 []model.Event, want, last uint64, onEvents func([]model.Event)) error {
	for _, chunk := range [][]model.Event{p1, p2} {
		n, next, ok := replayChunk(chunk, want, last)
		if n > 0 {
			onEvents(chunk[:n])
		}
		if !ok {
			return ErrInsufficientState
		}
		want = next
		if want > last {
			return nil
		}
	}
	if want <= last {
		return ErrInsufficientState
	}
	return nil
}

func (s *subscriber) replay(ctx context.Context, sessionID string, f *feed, after model.Cursor, snap subSnapshot) bool {
	reset, events, err := replayLog(ctx, sessionID, f, after, snap)
	if reset != nil && !s.send(ctx, model.Delivery{Kind: model.DeliveryCursorReset, Reset: reset}) {
		return false
	}
	for _, ev := range events {
		if !s.send(ctx, eventDelivery(ev)) {
			return false
		}
	}
	if err != nil {
		s.fail(err)
		return false
	}
	return true
}
