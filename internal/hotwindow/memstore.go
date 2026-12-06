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
	createMu  sync.Mutex // serializes stream creation and MetaTTL deletion; lock order: createMu -> stream.mu
	streams   sync.Map   // map[string]*stream
	retention Retention
	clock     func() time.Time
	newEpoch  func() string
}

var _ Storage = (*MemoryStorage)(nil)

func NewMemoryStorage(opts ...Option) *MemoryStorage {
	m := &MemoryStorage{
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

func (m *MemoryStorage) loadStream(sessionID string) *stream {
	v, ok := m.streams.Load(sessionID)
	if !ok {
		return nil
	}
	s, _ := v.(*stream)
	return s
}

func (m *MemoryStorage) touchExisting(sessionID string) (model.SessionMeta, bool) {
	s := m.loadStream(sessionID)
	if s == nil {
		return model.SessionMeta{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.deleted {
		return model.SessionMeta{}, false
	}
	s.touch(m.clock())
	return s.meta(sessionID), true
}

func (m *MemoryStorage) EnsureStream(ctx context.Context, sessionID string) (model.SessionMeta, error) {
	if err := checkArgs(ctx, sessionID); err != nil {
		return model.SessionMeta{}, err
	}
	if meta, ok := m.touchExisting(sessionID); ok {
		return meta, nil
	}
	m.createMu.Lock()
	defer m.createMu.Unlock()

	if meta, ok := m.touchExisting(sessionID); ok {
		return meta, nil
	}
	now := m.clock()
	s := newStream(m.newEpoch(), now, m.retention)
	s.touch(now)
	meta := s.meta(sessionID)
	m.streams.Store(sessionID, s)
	return meta, nil
}

func (m *MemoryStorage) Stream(ctx context.Context, sessionID string) (model.SessionMeta, bool, error) {
	if err := checkArgs(ctx, sessionID); err != nil {
		return model.SessionMeta{}, false, err
	}
	s := m.loadStream(sessionID)
	if s == nil {
		return model.SessionMeta{}, false, nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.deleted {
		return model.SessionMeta{}, false, nil
	}
	return s.meta(sessionID), true, nil
}

func (m *MemoryStorage) lockStream(ctx context.Context, sessionID string) (*stream, error) {
	if err := checkArgs(ctx, sessionID); err != nil {
		return nil, err
	}
	s := m.loadStream(sessionID)
	if s == nil {
		return nil, ErrStreamNotFound
	}
	s.mu.Lock()
	if s.deleted {
		s.mu.Unlock()
		return nil, ErrStreamNotFound
	}
	return s, nil
}

func (m *MemoryStorage) Append(ctx context.Context, sessionID string, e model.Entry) ([]model.Event, model.SessionMeta, error) {
	s, err := m.lockStream(ctx, sessionID)
	if err != nil {
		return nil, model.SessionMeta{}, err
	}
	defer s.mu.Unlock()
	evs, err := s.append(e, m.clock())
	if err != nil {
		return nil, model.SessionMeta{}, err
	}
	return evs, s.meta(sessionID), nil
}

func (m *MemoryStorage) AppendCommand(ctx context.Context, sessionID string, e model.Entry) ([]model.Event, model.SessionMeta, error) {
	s, err := m.lockStream(ctx, sessionID)
	if err != nil {
		return nil, model.SessionMeta{}, err
	}
	defer s.mu.Unlock()
	evs, err := s.appendCommand(e, m.clock())
	if err != nil {
		return nil, model.SessionMeta{}, err
	}
	return evs, s.meta(sessionID), nil
}

func (m *MemoryStorage) RenewLease(ctx context.Context, sessionID, runID string, ttl time.Duration) (model.SessionMeta, error) {
	s, err := m.lockStream(ctx, sessionID)
	if err != nil {
		return model.SessionMeta{}, err
	}
	defer s.mu.Unlock()
	if err := s.renewLease(runID, ttl, m.clock()); err != nil {
		return model.SessionMeta{}, err
	}
	return s.meta(sessionID), nil
}

func (m *MemoryStorage) ReadAfter(ctx context.Context, sessionID string, afterSeq uint64) ([]model.Event, model.SessionMeta, error) {
	return m.read(ctx, sessionID, afterSeq, false)
}

func (m *MemoryStorage) ReadCommandsAfter(ctx context.Context, sessionID string, afterSeq uint64) ([]model.Event, model.SessionMeta, error) {
	return m.read(ctx, sessionID, afterSeq, true)
}

func (m *MemoryStorage) read(ctx context.Context, sessionID string, afterSeq uint64, commands bool) ([]model.Event, model.SessionMeta, error) {
	if err := checkArgs(ctx, sessionID); err != nil {
		return nil, model.SessionMeta{}, err
	}
	s := m.loadStream(sessionID)
	if s == nil {
		return nil, model.SessionMeta{}, ErrStreamNotFound
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.deleted {
		return nil, model.SessionMeta{}, ErrStreamNotFound
	}
	if commands {
		return s.commands.after(afterSeq), s.meta(sessionID), nil
	}
	return s.events.after(afterSeq), s.meta(sessionID), nil
}

// VisitAfter exposes up to two contiguous slices of stored events under the stream's read lock,
// avoiding an intermediate slice copy when the callback only reads/formats in memory.
func (m *MemoryStorage) VisitAfter(ctx context.Context, sessionID string, afterSeq uint64, commands bool, fn func(meta model.SessionMeta, part1, part2 []model.Event)) error {
	if err := checkArgs(ctx, sessionID); err != nil {
		return err
	}
	s := m.loadStream(sessionID)
	if s == nil {
		return ErrStreamNotFound
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.deleted {
		return ErrStreamNotFound
	}
	var p1, p2 []model.Event
	if commands {
		p1, p2 = s.commands.slicesAfter(afterSeq)
	} else {
		p1, p2 = s.events.slicesAfter(afterSeq)
	}
	fn(s.meta(sessionID), p1, p2)
	return nil
}

func (m *MemoryStorage) Touch(ctx context.Context, sessionIDs ...string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	now := m.clock()
	for _, id := range sessionIDs {
		s := m.loadStream(id)
		if s == nil {
			continue
		}
		s.mu.Lock()
		if !s.deleted {
			s.touch(now)
		}
		s.mu.Unlock()
	}
	return nil
}

func (m *MemoryStorage) Sweep(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	now := m.clock()
	m.streams.Range(func(k, v any) bool {
		id, okID := k.(string)
		s, okS := v.(*stream)
		if !okID || !okS {
			return true
		}
		s.mu.Lock()
		expired := !s.deleted && s.expired(now)
		if !s.deleted && !expired {
			s.evict(now)
		}
		s.mu.Unlock()
		if expired {
			m.dropIfExpired(id, s, now)
		}
		return true
	})
	return nil
}

func (m *MemoryStorage) dropIfExpired(id string, s *stream, now time.Time) {
	m.createMu.Lock()
	defer m.createMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.deleted || !s.expired(now) {
		return
	}
	s.deleted = true
	m.streams.Delete(id)
}

func (m *MemoryStorage) List(ctx context.Context) ([]model.SessionMeta, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var out []model.SessionMeta
	m.streams.Range(func(k, v any) bool {
		id, okID := k.(string)
		s, okS := v.(*stream)
		if !okID || !okS {
			return true
		}
		s.mu.RLock()
		if !s.deleted {
			out = append(out, s.meta(id))
		}
		s.mu.RUnlock()
		return true
	})

	sort.Slice(out, func(i, j int) bool {
		if !out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].CreatedAt.Before(out[j].CreatedAt)
		}
		return out[i].SessionID < out[j].SessionID
	})
	return out, nil
}
