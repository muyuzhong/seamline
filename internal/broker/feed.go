package broker

import (
	"context"
	"time"

	"github.com/muyuzhong/seamline/internal/model"
)

type commitFunc func(ctx context.Context, sessionID string, e model.Entry) ([]model.Event, model.SessionMeta, error)

type readFunc func(ctx context.Context, sessionID string, afterSeq uint64) ([]model.Event, model.SessionMeta, error)

type feed struct {
	commit      commitFunc
	read        readFunc
	earliest    func(model.SessionMeta) uint64
	latest      func(model.SessionMeta) uint64
	idem        idemIndex
	subscribers map[*subscriber]struct{}
}

type feedOf func(*sessionActor) *feed

func eventFeed(a *sessionActor) *feed { return &a.events }

func commandFeed(a *sessionActor) *feed { return &a.commands }

func newFeed(commit commitFunc, read readFunc, earliest, latest func(model.SessionMeta) uint64, idemWindow time.Duration) feed {
	return feed{
		commit:      commit,
		read:        read,
		earliest:    earliest,
		latest:      latest,
		idem:        idemIndex{window: idemWindow},
		subscribers: make(map[*subscriber]struct{}),
	}
}

func (f *feed) fanOutLocked(d model.Delivery) {
	for sub := range f.subscribers {
		select {
		case sub.live <- d:
		default:
			f.dropLocked(sub, ErrSlowSubscriber)
		}
	}
}

func (f *feed) dropLocked(sub *subscriber, err error) {
	if _, ok := f.subscribers[sub]; !ok {
		return
	}
	delete(f.subscribers, sub)
	// Fail before closing so the pump, woken by the close, reports the cause.
	sub.fail(err)
	close(sub.live)
	sub.cancel()
}
