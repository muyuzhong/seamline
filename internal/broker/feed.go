package broker

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/muyuzhong/seamline/internal/hotwindow"
	"github.com/muyuzhong/seamline/internal/model"
)

type commitFunc func(ctx context.Context, sessionID string, e model.Entry) ([]model.Event, model.SessionMeta, error)

type readFunc func(ctx context.Context, sessionID string, afterSeq uint64) ([]model.Event, model.SessionMeta, error)

type feed struct {
	commit    commitFunc
	read      readFunc
	memStore  *hotwindow.MemoryStorage
	isCommand bool
	earliest  func(model.SessionMeta) uint64
	latest    func(model.SessionMeta) uint64
	idem      idemIndex
	frames    frameCache
	subs      []*subscriber
	subIdx    map[*subscriber]int
	subCount  atomic.Int32
}

type feedOf func(*sessionActor) *feed

func eventFeed(a *sessionActor) *feed { return &a.events }

func commandFeed(a *sessionActor) *feed { return &a.commands }

func (f *feed) init(commit commitFunc, read readFunc, memStore *hotwindow.MemoryStorage, isCommand bool, earliest, latest func(model.SessionMeta) uint64, idemWindow time.Duration) {
	f.commit = commit
	f.read = read
	f.memStore = memStore
	f.isCommand = isCommand
	f.earliest = earliest
	f.latest = latest
	f.idem = idemIndex{window: idemWindow}
}

func (f *feed) addLocked(sub *subscriber) {
	if f.subIdx == nil {
		f.subIdx = make(map[*subscriber]int)
	}
	f.subIdx[sub] = len(f.subs)
	f.subs = append(f.subs, sub)
	f.subCount.Store(int32(len(f.subs)))
}

func (f *feed) fanOutLocked(d model.Delivery) {
	for i := len(f.subs) - 1; i >= 0; i-- {
		sub := f.subs[i]
		select {
		case sub.live <- d:
		default:
			f.dropLocked(sub, ErrSlowSubscriber)
		}
	}
}

func (f *feed) dropLocked(sub *subscriber, err error) {
	idx, ok := f.subIdx[sub]
	if !ok {
		return
	}
	last := len(f.subs) - 1
	if idx != last {
		moved := f.subs[last]
		f.subs[idx] = moved
		f.subIdx[moved] = idx
	}
	f.subs[last] = nil
	f.subs = f.subs[:last]
	delete(f.subIdx, sub)
	f.subCount.Store(int32(len(f.subs)))
	// Fail before closing so the reader, woken by the close, reports the cause.
	sub.fail(err)
	close(sub.live)
	sub.signalStop()
}
