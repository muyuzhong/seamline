package broker

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/muyuzhong/seamline/internal/hotwindow"
	"github.com/muyuzhong/seamline/internal/model"
)

var (
	ErrSlowSubscriber         = errors.New("subscriber evicted due to slow consumption")
	ErrInsufficientState      = errors.New("subscriber evicted: event history has a gap")
	ErrInvalidInput           = errors.New("invalid publish request")
	ErrEventTooLarge          = errors.New("event payload exceeds the maximum event size")
	ErrActiveRunQuotaExceeded = hotwindow.ErrActiveRunQuotaExceeded
	ErrActiveRunExists        = hotwindow.ErrActiveRunExists
	ErrNoActiveRun            = hotwindow.ErrNoActiveRun
	ErrRunMismatch            = hotwindow.ErrRunMismatch
	ErrApprovalNotPending     = hotwindow.ErrApprovalNotPending
	ErrRunNotInterruptible    = hotwindow.ErrRunNotInterruptible
	ErrBrokerClosed           = errors.New("broker closed")
)

const (
	DefaultSubscriberBufferSize = 128
	DefaultIdleSessionTTL       = 30 * time.Minute
	DefaultMaxEventBytes        = 256 << 10
	DefaultActiveRunIdleTimeout = 2 * time.Minute
	DefaultIdempotencyWindow    = 5 * time.Minute
	DefaultLeaseTTL             = 30 * time.Second

	defaultSweepInterval = time.Minute
)

type Config struct {
	SubscriberBufferSize int
	IdleSessionTTL       time.Duration
	SweepInterval        time.Duration
	InstanceID           string
	MaxEventBytes        int
	ActiveRunIdleTimeout time.Duration
	IdempotencyWindow    time.Duration
	LeaseTTL             time.Duration
}

func orDefault[T int | time.Duration](v, def T) T {
	if v <= 0 {
		return def
	}
	return v
}

func normalizeConfig(cfg Config) Config {
	cfg.SubscriberBufferSize = orDefault(cfg.SubscriberBufferSize, DefaultSubscriberBufferSize)
	cfg.IdleSessionTTL = orDefault(cfg.IdleSessionTTL, DefaultIdleSessionTTL)
	cfg.SweepInterval = orDefault(cfg.SweepInterval, defaultSweepInterval)
	cfg.MaxEventBytes = orDefault(cfg.MaxEventBytes, DefaultMaxEventBytes)
	cfg.ActiveRunIdleTimeout = orDefault(cfg.ActiveRunIdleTimeout, DefaultActiveRunIdleTimeout)
	cfg.IdempotencyWindow = orDefault(cfg.IdempotencyWindow, DefaultIdempotencyWindow)
	cfg.LeaseTTL = orDefault(cfg.LeaseTTL, DefaultLeaseTTL)
	if cfg.InstanceID == "" {
		cfg.InstanceID = randomHex(6)
	}
	return cfg
}

type Broker struct {
	store      hotwindow.Storage
	memStore   *hotwindow.MemoryStorage // non-nil only for unwrapped *hotwindow.MemoryStorage
	cfg        Config
	mu         sync.RWMutex
	closed     bool
	closedFlag atomic.Bool
	doneCh     chan struct{}
	actors     map[string]*sessionActor
	actorCache sync.Map // lock-free read-mostly mirror of actors for hot-path lookup
	activeRuns sync.Map // sessionID -> *sessionActor with ActiveRunStartSeq != 0
	sweepWg    sync.WaitGroup
	subWg      sync.WaitGroup
}

func New(store hotwindow.Storage, cfg Config) *Broker {
	if store == nil {
		store = hotwindow.NewMemoryStorage()
	}
	memStore, _ := store.(*hotwindow.MemoryStorage)
	b := &Broker{
		store:    store,
		memStore: memStore,
		cfg:      normalizeConfig(cfg),
		doneCh:   make(chan struct{}),
		actors:   make(map[string]*sessionActor),
	}
	b.sweepWg.Add(1)
	go b.sweepLoop()
	return b
}

func randomHex(numBytes int) string {
	buf := make([]byte, numBytes)
	if _, err := rand.Read(buf); err != nil {
		return fmt.Sprintf("%012x", time.Now().UnixNano()&0xffffffffffff)
	}
	return hex.EncodeToString(buf)
}

func (b *Broker) InstanceID() string {
	return b.cfg.InstanceID
}

func (b *Broker) MaxEventBytes() int {
	return b.cfg.MaxEventBytes
}

func (b *Broker) activeActorCount() int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return len(b.actors)
}

// checkOpen needs no lock: Close sets closedFlag inside the b.mu section that sets closed.
func (b *Broker) checkOpen(ctx context.Context) error {
	if b.closedFlag.Load() {
		return ErrBrokerClosed
	}
	return ctx.Err()
}

func (b *Broker) acquireActor(ctx context.Context, sessionID string) (*sessionActor, error) {
	if actor, err := b.pinnedActor(sessionID); err != nil || actor != nil {
		return actor, err
	}
	// Storage I/O runs outside b.mu so a slow stream never blocks other sessions.
	meta, err := b.store.EnsureStream(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	return b.registerActor(newSessionActor(meta, b.store, b.memStore, b.cfg.IdempotencyWindow, b.doneCh, &b.activeRuns))
}

func (b *Broker) pinnedActor(sessionID string) (*sessionActor, error) {
	if b.closedFlag.Load() {
		return nil, ErrBrokerClosed
	}
	if v, ok := b.actorCache.Load(sessionID); ok {
		if actor, ok := v.(*sessionActor); ok && actor.tryPin() {
			return actor, nil
		}
	}
	return nil, nil
}

func (b *Broker) registerActor(candidate *sessionActor) (*sessionActor, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, ErrBrokerClosed
	}
	if existing, ok := b.actors[candidate.sessionID]; ok {
		existing.pins.Add(1)
		return existing, nil
	}
	candidate.pins.Store(1)
	b.actors[candidate.sessionID] = candidate
	b.actorCache.Store(candidate.sessionID, candidate)
	if candidate.meta.ActiveRunStartSeq != 0 {
		b.activeRuns.Store(candidate.sessionID, candidate)
	}
	return candidate, nil
}

func (b *Broker) CreateSession(ctx context.Context, sessionID string) (model.SessionMeta, error) {
	if err := b.checkOpen(ctx); err != nil {
		return model.SessionMeta{}, err
	}
	if sessionID == "" {
		sessionID = "sess_" + randomHex(6)
	}
	return b.store.EnsureStream(ctx, sessionID)
}

func (b *Broker) Inspect(ctx context.Context, sessionID string) (model.SessionSnapshot, bool, error) {
	if err := b.checkOpen(ctx); err != nil {
		return model.SessionSnapshot{}, false, err
	}
	if sessionID == "" {
		return model.SessionSnapshot{}, false, nil
	}
	meta, ok, err := b.store.Stream(ctx, sessionID)
	if err != nil || !ok {
		return model.SessionSnapshot{}, false, err
	}
	return model.SessionSnapshot{Meta: meta, SubscriberCount: b.subscriberCount(sessionID)}, true, nil
}

func (b *Broker) ListSessions(ctx context.Context) ([]model.SessionSnapshot, error) {
	if err := b.checkOpen(ctx); err != nil {
		return nil, err
	}
	metas, err := b.store.List(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]model.SessionSnapshot, 0, len(metas))
	for _, meta := range metas {
		out = append(out, model.SessionSnapshot{Meta: meta, SubscriberCount: b.subscriberCount(meta.SessionID)})
	}
	return out, nil
}

func (b *Broker) subscriberCount(sessionID string) int {
	v, ok := b.actorCache.Load(sessionID)
	if !ok {
		return 0
	}
	actor, ok := v.(*sessionActor)
	if !ok {
		return 0
	}
	return int(actor.events.subCount.Load())
}

func (b *Broker) Close() error {
	b.mu.Lock()
	var actors map[string]*sessionActor
	if !b.closed {
		b.closed = true
		b.closedFlag.Store(true)
		close(b.doneCh)
		actors, b.actors = b.actors, make(map[string]*sessionActor)
		b.actorCache.Clear()
		b.activeRuns.Clear()
	}
	b.mu.Unlock()

	for _, actor := range actors {
		actor.closeSubscribers(ErrBrokerClosed)
	}
	b.sweepWg.Wait()
	b.subWg.Wait()
	return nil
}
