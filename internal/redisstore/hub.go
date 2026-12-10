package redisstore

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

var errSlotMoved = errors.New("slot moved")

const (
	kindEvents = iota
	kindCommands
	kindQueue
)

type (
	watch struct {
		ch    [3]chan struct{}
		shard uint32
		seen  time.Time
	}
	hub struct {
		c       redis.UniversalClient
		cluster bool
		mu      sync.Mutex
		subs    map[string]*watch
		shards  map[uint32]*redis.PubSub // cluster: one per bucket slot, standalone: one in total
		stop    chan struct{}
	}
)

func newHub(c redis.UniversalClient, cluster bool) *hub {
	h := &hub{c: c, cluster: cluster, subs: map[string]*watch{}, shards: map[uint32]*redis.PubSub{}, stop: make(chan struct{})}
	go h.janitor()
	return h
}

func (h *hub) watch(channel string, bucket uint32, kind int) <-chan struct{} {
	h.mu.Lock()
	defer h.mu.Unlock()
	select {
	case <-h.stop:
		closed := make(chan struct{})
		close(closed)
		return closed
	default:
	}
	w := h.subs[channel]
	fresh := w == nil
	if fresh {
		w = &watch{}
		if h.cluster {
			w.shard = bucket
		}
		h.subs[channel] = w
	}
	if w.ch[kind] == nil {
		w.ch[kind] = make(chan struct{})
	}
	w.seen = time.Now()
	ch := w.ch[kind]
	if fresh {
		h.join(channel, w)
	}
	return ch
}

func (h *hub) join(channel string, w *watch) {
	ctx := context.Background()
	if ps := h.shards[w.shard]; ps != nil {
		if ps.SSubscribe(ctx, channel) != nil {
			h.release(channel, w)
		}
		return
	}
	// a fresh PubSub must dial with its first channel: go-redis picks the cluster node from it
	ps := h.c.SSubscribe(ctx)
	if ps.SSubscribe(ctx, channel) != nil {
		_ = ps.Close()
		h.release(channel, w)
		return
	}
	h.shards[w.shard] = ps
	go h.receive(w.shard, ps)
}

func (h *hub) release(channel string, w *watch) {
	for i, ch := range w.ch {
		if ch != nil {
			close(ch)
			w.ch[i] = nil
		}
	}
	delete(h.subs, channel)
}

func (h *hub) watched(channel string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.subs[channel] != nil
}

func (h *hub) fire(channel, kinds string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	w := h.subs[channel]
	if w == nil {
		return
	}
	for i := range w.ch {
		if w.ch[i] != nil && strings.IndexByte(kinds, "ecq"[i]) >= 0 {
			close(w.ch[i])
			w.ch[i] = nil
		}
	}
}

func (h *hub) receive(shard uint32, ps *redis.PubSub) {
	ctx, quiet := context.Background(), false
	for {
		msg, err := ps.ReceiveTimeout(ctx, 15*time.Second)
		switch m := msg.(type) {
		case *redis.Subscription:
			if m.Kind == "ssubscribe" {
				h.fire(m.Channel, "ecq")
			} else if h.watched(m.Channel) {
				// the server gave the slot away (failover, resharding): readers must re-subscribe on the new owner
				err = errSlotMoved
			}
		case *redis.Message:
			h.fire(m.Channel, m.Payload)
		}
		var ne net.Error
		switch {
		case err == nil:
			quiet = false
		case errors.As(err, &ne) && ne.Timeout() && !quiet:
			quiet = true
			_ = ps.Ping(ctx)
		default:
			h.drop(shard, ps)
			return
		}
	}
}

// a lost subscription connection may have dropped messages: wake every reader so it re-reads and re-subscribes
func (h *hub) drop(shard uint32, ps *redis.PubSub) {
	h.mu.Lock()
	if h.shards[shard] == ps {
		delete(h.shards, shard)
		for channel, w := range h.subs {
			if w.shard == shard {
				h.release(channel, w)
			}
		}
	}
	h.mu.Unlock()
	_ = ps.Close()
}

func (h *hub) janitor() {
	t := time.NewTicker(30 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-h.stop:
			return
		case now := <-t.C:
			h.prune(now.Add(-time.Minute))
		}
	}
}

func (h *hub) prune(before time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	used := map[uint32]bool{}
	for channel, w := range h.subs {
		if w.ch != [3]chan struct{}{} || !w.seen.Before(before) {
			used[w.shard] = true
			continue
		}
		delete(h.subs, channel)
		if ps := h.shards[w.shard]; ps != nil {
			_ = ps.SUnsubscribe(context.Background(), channel)
		}
	}
	for shard, ps := range h.shards {
		if !used[shard] {
			delete(h.shards, shard)
			_ = ps.Close()
		}
	}
}

func (h *hub) close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	select {
	case <-h.stop:
		return
	default:
		close(h.stop)
	}
	for channel, w := range h.subs {
		h.release(channel, w)
	}
	for shard, ps := range h.shards {
		delete(h.shards, shard)
		_ = ps.Close()
	}
}
