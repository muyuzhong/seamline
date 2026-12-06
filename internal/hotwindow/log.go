package hotwindow

import (
	"encoding/json"
	"time"

	"github.com/muyuzhong/seamline/internal/model"
)

const minLogCap = 16

type orderedLog struct {
	top   uint64
	buf   []model.Event
	head  int
	count int
	bytes int64
}

func (l *orderedLog) earliest() uint64 {
	if l.count > 0 {
		return l.buf[l.head].Seq
	}
	return l.top + 1
}

func (l *orderedLog) front() *model.Event {
	return &l.buf[l.head]
}

func (l *orderedLog) slicesAfter(seq uint64) ([]model.Event, []model.Event) {
	if l.count == 0 || seq >= l.top {
		return nil, nil
	}
	skip := 0
	if first := l.buf[l.head].Seq; seq >= first {
		skip = int(seq - first + 1)
	}
	n := l.count - skip
	start := (l.head + skip) & (len(l.buf) - 1)
	firstPart := min(n, len(l.buf)-start)
	if firstPart == n {
		return l.buf[start : start+n], nil
	}
	return l.buf[start : start+firstPart], l.buf[:n-firstPart]
}

func (l *orderedLog) after(seq uint64) []model.Event {
	p1, p2 := l.slicesAfter(seq)
	if len(p1) == 0 {
		return nil
	}
	out := make([]model.Event, len(p1)+len(p2))
	n := copy(out, p1)
	copy(out[n:], p2)
	return out
}

func (l *orderedLog) next(epoch string, e model.Entry, now time.Time) model.Event {
	return model.Event{Seq: l.top + 1, Epoch: epoch, Type: e.Type, RunID: e.RunID, InterruptID: e.InterruptID, Payload: e.Payload, CreatedAt: now.UTC()}
}

func (l *orderedLog) push(ev model.Event) model.Event {
	if len(ev.Payload) > 0 {
		ev.Payload = append(json.RawMessage(nil), ev.Payload...)
	} else {
		ev.Payload = nil
	}
	if l.count == len(l.buf) {
		l.grow()
	}
	idx := (l.head + l.count) & (len(l.buf) - 1)
	l.buf[idx] = ev
	l.count++
	l.bytes += eventSize(&ev)
	l.top = ev.Seq
	return ev
}

func (l *orderedLog) grow() {
	next := make([]model.Event, max(len(l.buf)*2, minLogCap))
	if l.count > 0 {
		firstPart := min(l.count, len(l.buf)-l.head)
		copy(next, l.buf[l.head:l.head+firstPart])
		if firstPart < l.count {
			copy(next[firstPart:], l.buf[:l.count-firstPart])
		}
	}
	l.buf, l.head = next, 0
}

func (l *orderedLog) shift() {
	l.bytes -= eventSize(&l.buf[l.head])
	// Zero the slot so its payload can be collected before reuse.
	l.buf[l.head] = model.Event{}
	l.head = (l.head + 1) & (len(l.buf) - 1)
	l.count--
	if l.count == 0 {
		l.head = 0
		if len(l.buf) > 64 {
			l.buf = nil
		}
	}
}

func (l *orderedLog) reset() {
	l.buf, l.head, l.count, l.bytes = nil, 0, 0, 0
}
