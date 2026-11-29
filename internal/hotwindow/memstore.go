package hotwindow

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/muyuzhong/seamline/internal/model"
)

type Option func(*MemoryStorage)

func WithRetention(r Retention) Option {
	return func(m *MemoryStorage) { m.retention = r.normalized() }
}

func WithClock(clock func() time.Time) Option {
	return func(m *MemoryStorage) { m.clock = clock }
}

func WithEpochSource(next func() string) Option {
	return func(m *MemoryStorage) { m.newEpoch = next }
}

type MemoryStorage struct {
	mu        sync.RWMutex
	streams   map[string]*stream
	retention Retention
	clock     func() time.Time
	newEpoch  func() string
}

var _ Storage = (*MemoryStorage)(nil)

func NewMemoryStorage(opts ...Option) *MemoryStorage {
	m := &MemoryStorage{
		streams:   make(map[string]*stream),
		retention: Retention{}.normalized(),
		clock:     time.Now,
		newEpoch:  randomEpoch,
	}
	for _, opt := range opts {
		opt(m)
	}
	return m
}

func randomEpoch() string {
	var buf [6]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return fmt.Sprintf("%012x", time.Now().UnixNano()&0xffffffffffff)
	}
	return hex.EncodeToString(buf[:])
}

func checkArgs(ctx context.Context, sessionID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if sessionID == "" {
		return ErrInvalidSessionID
	}
	return nil
}

func (m *MemoryStorage) EnsureStream(ctx context.Context, sessionID string) (model.SessionMeta, error) {
	if err := checkArgs(ctx, sessionID); err != nil {
		return model.SessionMeta{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	now := m.clock()
	s, ok := m.streams[sessionID]
	if !ok {
		s = newStream(m.newEpoch(), now, m.retention)
		m.streams[sessionID] = s
	}
	s.touch(now)
	return s.meta(sessionID), nil
}

func (m *MemoryStorage) Stream(ctx context.Context, sessionID string) (model.SessionMeta, bool, error) {
	if err := checkArgs(ctx, sessionID); err != nil {
		return model.SessionMeta{}, false, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()

	s, ok := m.streams[sessionID]
	if !ok {
		return model.SessionMeta{}, false, nil
	}
	return s.meta(sessionID), true, nil
}

func (m *MemoryStorage) Append(ctx context.Context, sessionID string, e model.Entry) (model.Event, model.SessionMeta, error) {
	return m.write(ctx, sessionID, e, (*stream).append)
}

func (m *MemoryStorage) AppendCommand(ctx context.Context, sessionID string, e model.Entry) (model.Event, model.SessionMeta, error) {
	return m.write(ctx, sessionID, e, (*stream).appendCommand)
}

func (m *MemoryStorage) RenewLease(ctx context.Context, sessionID, runID string, ttl time.Duration) (model.SessionMeta, error) {
	_, meta, err := m.write(ctx, sessionID, model.Entry{RunID: runID}, func(s *stream, e model.Entry, now time.Time) (model.Event, error) {
		return model.Event{}, s.renewLease(e.RunID, ttl, now)
	})
	return meta, err
}

func (m *MemoryStorage) write(ctx context.Context, sessionID string, e model.Entry, apply func(*stream, model.Entry, time.Time) (model.Event, error)) (model.Event, model.SessionMeta, error) {
	if err := checkArgs(ctx, sessionID); err != nil {
		return model.Event{}, model.SessionMeta{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	s, ok := m.streams[sessionID]
	if !ok {
		return model.Event{}, model.SessionMeta{}, ErrStreamNotFound
	}
	ev, err := apply(s, e, m.clock())
	if err != nil {
		return model.Event{}, model.SessionMeta{}, err
	}
	return ev, s.meta(sessionID), nil
}

func (m *MemoryStorage) ReadAfter(ctx context.Context, sessionID string, afterSeq uint64) ([]model.Event, model.SessionMeta, error) {
	return m.read(ctx, sessionID, afterSeq, func(s *stream) *orderedLog { return &s.events })
}

func (m *MemoryStorage) ReadCommandsAfter(ctx context.Context, sessionID string, afterSeq uint64) ([]model.Event, model.SessionMeta, error) {
	return m.read(ctx, sessionID, afterSeq, func(s *stream) *orderedLog { return &s.commands })
}

func (m *MemoryStorage) read(ctx context.Context, sessionID string, afterSeq uint64, log func(*stream) *orderedLog) ([]model.Event, model.SessionMeta, error) {
	if err := checkArgs(ctx, sessionID); err != nil {
		return nil, model.SessionMeta{}, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()

	s, ok := m.streams[sessionID]
	if !ok {
		return nil, model.SessionMeta{}, ErrStreamNotFound
	}
	return log(s).after(afterSeq), s.meta(sessionID), nil
}

func (m *MemoryStorage) Touch(ctx context.Context, sessionIDs ...string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	now := m.clock()
	for _, id := range sessionIDs {
		if s, ok := m.streams[id]; ok {
			s.touch(now)
		}
	}
	return nil
}

func (m *MemoryStorage) Sweep(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	now := m.clock()
	for id, s := range m.streams {
		if s.expired(now) {
			delete(m.streams, id)
			continue
		}
		s.evict(now)
	}
	return nil
}

func (m *MemoryStorage) List(ctx context.Context) ([]model.SessionMeta, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	out := make([]model.SessionMeta, 0, len(m.streams))
	for id, s := range m.streams {
		out = append(out, s.meta(id))
	}
	m.mu.RUnlock()

	sort.Slice(out, func(i, j int) bool {
		if !out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].CreatedAt.Before(out[j].CreatedAt)
		}
		return out[i].SessionID < out[j].SessionID
	})
	return out, nil
}
