package broker

import (
	"context"
	"testing"
	"time"

	"github.com/muyuzhong/seamline/internal/hotwindow"
	"github.com/muyuzhong/seamline/internal/model"
)

func TestIdempotencyKey(t *testing.T) {
	ctx := context.Background()
	const ttl = 150 * time.Millisecond
	clock := newTestClock(time.Unix(1, 0))
	store := hotwindow.NewMemoryStorage(hotwindow.WithClock(clock.Now), hotwindow.WithRetention(hotwindow.Retention{IdempotencyWindow: ttl}))
	b := New(store, Config{})
	closeBroker(t, b)
	const sid = "idem"

	sub, err := subscribe(ctx, b, sid, model.Cursor{})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer sub.Close()

	keyed := func(key string) model.PublishRequest {
		req := ev("assistant_delta", textPayload(key))
		req.IdempotencyKey = key
		return req
	}
	first := mustPublish(t, b, sid, keyed("k1"))
	retry := mustPublish(t, b, sid, keyed("k1"))
	if first.Seq != 1 || !retry.Deduplicated || retry.Seq != 1 || retry.Epoch != first.Epoch {
		t.Fatalf("retry must return the original result: first=%+v retry=%+v", first, retry)
	}
	if res := mustPublish(t, b, sid, keyed("k2")); res.Seq != 2 || res.Deduplicated {
		t.Fatalf("a different key must commit: %+v", res)
	}
	for _, want := range []uint64{1, 2} {
		if got := recvEvent(t, sub); got.Seq != want {
			t.Fatalf("a duplicate must not be fanned out: got seq %d, want %d", got.Seq, want)
		}
	}

	clock.Set(clock.Now().Add(ttl))
	if res := mustPublish(t, b, sid, keyed("k1")); res.Seq != 3 || res.Deduplicated {
		t.Fatalf("a key must expire after the window: %+v", res)
	}
}
