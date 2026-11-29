package hotwindow

import (
	"context"
	"errors"
	"time"

	"github.com/muyuzhong/seamline/internal/model"
)

var (
	ErrInvalidSessionID       = errors.New("hotwindow: session_id must not be empty")
	ErrStreamNotFound         = errors.New("hotwindow: session stream not found")
	ErrActiveRunQuotaExceeded = errors.New("hotwindow: active run would exceed MaxActiveRunBytes")
	ErrActiveRunExists        = errors.New("hotwindow: a run is already active")
	ErrNoActiveRun            = errors.New("hotwindow: no active run")
	ErrRunMismatch            = errors.New("hotwindow: run_id is not the active run")
	ErrApprovalNotPending     = errors.New("hotwindow: interrupt_id has no pending approval")
	ErrRunNotInterruptible    = errors.New("hotwindow: the active run has no run_id and cannot be interrupted")
)

const (
	DefaultHistoryTTL        = 15 * time.Minute
	DefaultMaxHistoryBytes   = 8 << 20
	DefaultMaxActiveRunBytes = 16 << 20
	DefaultMetaTTL           = 24 * time.Hour
)

type Retention struct {
	HistoryTTL        time.Duration
	MaxHistoryBytes   int64
	MaxActiveRunBytes int64
	MetaTTL           time.Duration
}

func (r Retention) normalized() Retention {
	if r.HistoryTTL <= 0 {
		r.HistoryTTL = DefaultHistoryTTL
	}
	if r.MaxHistoryBytes <= 0 {
		r.MaxHistoryBytes = DefaultMaxHistoryBytes
	}
	if r.MaxActiveRunBytes <= 0 {
		r.MaxActiveRunBytes = DefaultMaxActiveRunBytes
	}
	if r.MetaTTL <= 0 {
		r.MetaTTL = DefaultMetaTTL
	}
	return r
}

type Storage interface {
	EnsureStream(ctx context.Context, sessionID string) (model.SessionMeta, error)
	Stream(ctx context.Context, sessionID string) (model.SessionMeta, bool, error)
	Append(ctx context.Context, sessionID string, e model.Entry) ([]model.Event, model.SessionMeta, error)
	ReadAfter(ctx context.Context, sessionID string, afterSeq uint64) ([]model.Event, model.SessionMeta, error)
	AppendCommand(ctx context.Context, sessionID string, e model.Entry) ([]model.Event, model.SessionMeta, error)
	ReadCommandsAfter(ctx context.Context, sessionID string, afterSeq uint64) ([]model.Event, model.SessionMeta, error)
	RenewLease(ctx context.Context, sessionID, runID string, ttl time.Duration) (model.SessionMeta, error)
	Touch(ctx context.Context, sessionIDs ...string) error
	Sweep(ctx context.Context) error
	List(ctx context.Context) ([]model.SessionMeta, error)
}
