package broker

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/muyuzhong/seamline/internal/hotwindow"
	"github.com/muyuzhong/seamline/internal/model"
)

func closeBroker(t *testing.T, b *Broker) {
	t.Helper()
	t.Cleanup(b.Close)
}

func fixedEpochs(epochs ...string) func() string {
	var mu sync.Mutex
	i := 0
	return func() string {
		mu.Lock()
		defer mu.Unlock()
		e := epochs[min(i, len(epochs)-1)]
		i++
		return e
	}
}

func ev(eventType, payload string) model.PublishRequest {
	req := model.PublishRequest{Type: eventType}
	if payload != "" {
		req.Payload = json.RawMessage(payload)
	}
	return req
}

func textPayload(s string) string {
	raw, _ := json.Marshal(map[string]string{"text": s})
	return string(raw)
}

type delivery struct {
	reset *model.CursorReset
	event model.Event
}

type testSub struct {
	*Stream
	queue []delivery
	err   error
}

func subscribe(ctx context.Context, b *Broker, id string, after model.Cursor) (*testSub, error) {
	st, err := b.OpenStream(ctx, id, after)
	if err != nil {
		return nil, err
	}
	return &testSub{Stream: st}, nil
}

func subscribeCommands(ctx context.Context, b *Broker, id string, after model.Cursor) (*testSub, error) {
	st, err := b.OpenCommandStream(ctx, id, after)
	if err != nil {
		return nil, err
	}
	return &testSub{Stream: st}, nil
}

func decodeEvent(raw model.RawEvent) model.Event {
	var e model.Event
	_ = json.Unmarshal(raw.JSON, &e)
	return e
}

func (s *testSub) next(ctx context.Context) (delivery, bool) {
	for len(s.queue) == 0 && s.err == nil {
		reset, evs, wait, err := s.Next(ctx)
		if reset != nil {
			s.queue = append(s.queue, delivery{reset: reset})
		}
		for _, raw := range evs {
			s.queue = append(s.queue, delivery{event: decodeEvent(raw)})
		}
		if s.err = err; len(s.queue) > 0 || wait == nil {
			continue
		}
		select {
		case <-wait:
		case <-s.Done():
		case <-ctx.Done():
			s.err = ctx.Err()
		}
	}
	if len(s.queue) == 0 {
		return delivery{}, false
	}
	d := s.queue[0]
	s.queue = s.queue[1:]
	return d, true
}

func recv(t *testing.T, sub *testSub, timeout time.Duration) delivery {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	d, ok := sub.next(ctx)
	if !ok {
		t.Fatalf("stream ended unexpectedly: %v", sub.err)
	}
	return d
}

func recvEvent(t *testing.T, sub *testSub) model.Event {
	t.Helper()
	d := recv(t, sub, 2*time.Second)
	if d.reset != nil {
		t.Fatalf("expected an event, got cursor reset %+v", d.reset)
	}
	return d.event
}

func mustPublish(t *testing.T, b *Broker, sessionID string, req model.PublishRequest) model.PublishResult {
	t.Helper()
	res, err := b.Publish(context.Background(), sessionID, req)
	if err != nil {
		t.Fatalf("Publish(%s, %s): %v", sessionID, req.Type, err)
	}
	return res
}

func mustInspect(t *testing.T, b *Broker, sessionID string) model.SessionMeta {
	t.Helper()
	snap, ok, err := b.Inspect(context.Background(), sessionID)
	if err != nil || !ok {
		t.Fatalf("Inspect(%s): ok=%v err=%v", sessionID, ok, err)
	}
	return snap.Meta
}

type testClock struct {
	mu  sync.Mutex
	now time.Time
}

func newTestClock(t time.Time) *testClock {
	return &testClock{now: t}
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testClock) Set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = t
}

type slowStore struct {
	*hotwindow.MemoryStorage

	slowSessionID string
	enteredAppend chan struct{}
	releaseAppend chan struct{}
}

func (s *slowStore) Append(ctx context.Context, id string, e model.PublishRequest) (model.PublishResult, error) {
	if s.slowSessionID != "" && id == s.slowSessionID {
		select {
		case s.enteredAppend <- struct{}{}:
		default:
		}
		<-s.releaseAppend
	}
	return s.MemoryStorage.Append(ctx, id, e)
}
