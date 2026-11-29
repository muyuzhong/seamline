package hotwindow

import (
	"encoding/json"
	"sort"
	"time"

	"github.com/muyuzhong/seamline/internal/model"
)

type orderedLog struct {
	top   uint64
	items []model.Event
	bytes int64
}

func (l *orderedLog) earliest() uint64 {
	if len(l.items) > 0 {
		return l.items[0].Seq
	}
	return l.top + 1
}

func (l *orderedLog) after(seq uint64) []model.Event {
	i := sort.Search(len(l.items), func(i int) bool { return l.items[i].Seq > seq })
	return append([]model.Event(nil), l.items[i:]...)
}

func (l *orderedLog) next(epoch string, e model.Entry, now time.Time) model.Event {
	return model.Event{Seq: l.top + 1, Epoch: epoch, Type: e.Type, RunID: e.RunID, InterruptID: e.InterruptID, Payload: e.Payload, CreatedAt: now.UTC()}
}

func (l *orderedLog) push(ev model.Event) model.Event {
	if ev.Payload != nil {
		ev.Payload = append(json.RawMessage(nil), ev.Payload...)
	}
	l.items = append(l.items, ev)
	l.bytes += eventSize(ev)
	l.top = ev.Seq
	return ev
}

func (l *orderedLog) shift() {
	l.bytes -= eventSize(l.items[0])
	// Zero the slot so its payload can be collected before the backing array is reallocated.
	l.items[0] = model.Event{}
	l.items = l.items[1:]
	if len(l.items) == 0 {
		l.items = nil
	}
}

func (l *orderedLog) reset() {
	l.items, l.bytes = nil, 0
}
