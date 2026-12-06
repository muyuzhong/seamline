package broker

import (
	"sync"

	"github.com/muyuzhong/seamline/internal/model"
)

const maxFrameCacheBytes = 2 << 20

// EventEncoder appends the immutable wire representation of one event to dst.
type EventEncoder func(dst []byte, ev *model.Event) []byte

// frameCache lazily caches contiguous encoded event frames for in-memory replays.
// It is never touched on Publish; it fills incrementally on SSE replay and trims evicted prefixes.
type frameCache struct {
	mu      sync.RWMutex
	epoch   string
	first   uint64
	offsets []int // len == cachedCount + 1; offsets[i] is byte start of seq first+i
	data    []byte
}

func (c *frameCache) topLocked() uint64 {
	if len(c.offsets) <= 1 {
		return 0
	}
	return c.first + uint64(len(c.offsets)-2)
}

func (c *frameCache) coversLocked(epoch string, want, last uint64) bool {
	return c.epoch == epoch && len(c.offsets) > 1 && c.first <= want && last <= c.topLocked()
}

func (c *frameCache) copyRange(dst []byte, epoch string, want, last uint64) ([]byte, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if !c.coversLocked(epoch, want, last) {
		return dst, false
	}
	start := c.offsets[want-c.first]
	end := c.offsets[last-c.first+1]
	return append(dst, c.data[start:end]...), true
}

func (c *frameCache) resetLocked(epoch string, first uint64) {
	c.epoch = epoch
	c.first = first
	c.offsets = append(c.offsets[:0], 0)
	c.data = c.data[:0]
}

func (c *frameCache) trimLocked(earliest uint64) {
	if len(c.offsets) <= 1 || earliest <= c.first {
		return
	}
	if earliest > c.topLocked()+1 {
		c.resetLocked(c.epoch, earliest)
		return
	}
	drop := int(earliest - c.first)
	cut := c.offsets[drop]
	if cut*2 < len(c.data) {
		return
	}
	rem := copy(c.data, c.data[cut:])
	c.data = c.data[:rem]
	keep := len(c.offsets) - drop
	for i := 0; i < keep; i++ {
		c.offsets[i] = c.offsets[i+drop] - cut
	}
	c.offsets = c.offsets[:keep]
	c.first = earliest
}

func (c *frameCache) appendChunkLocked(chunk []model.Event, encode EventEncoder) bool {
	for i := range chunk {
		ev := &chunk[i]
		if len(c.offsets) == 1 {
			c.first = ev.Seq
		}
		if next := c.first + uint64(len(c.offsets)-1); ev.Seq != next {
			return false
		}
		c.data = encode(c.data, ev)
		c.offsets = append(c.offsets, len(c.data))
		if len(c.data) > maxFrameCacheBytes {
			c.resetLocked("", 0)
			return false
		}
	}
	return true
}
