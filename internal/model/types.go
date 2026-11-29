package model

import (
	"encoding/json"
	"time"
)

type SessionState string

const (
	StateIdle        SessionState = "idle"
	StateRunning     SessionState = "running"
	StateCompleted   SessionState = "completed"
	StateFailed      SessionState = "failed"
	StateInterrupted SessionState = "interrupted"
)

const (
	TypeRunStarted     = "run_started"
	TypeRunFinished    = "run_finished"
	TypeRunFailed      = "run_failed"
	TypeRunInterrupted = "run_interrupted"
)

func TerminalState(eventType string) (SessionState, bool) {
	switch eventType {
	case TypeRunFinished:
		return StateCompleted, true
	case TypeRunFailed:
		return StateFailed, true
	case TypeRunInterrupted:
		return StateInterrupted, true
	default:
		return "", false
	}
}

type Event struct {
	Seq       uint64          `json:"seq"`
	Epoch     string          `json:"epoch"`
	Type      string          `json:"type"`
	Payload   json.RawMessage `json:"payload,omitempty"`
	CreatedAt time.Time       `json:"created_at"`
}

func (e Event) Cursor() Cursor {
	return Cursor{Epoch: e.Epoch, Seq: e.Seq}
}

type PublishRequest struct {
	Type           string          `json:"type"`
	Payload        json.RawMessage `json:"payload,omitempty"`
	IdempotencyKey string          `json:"idempotency_key,omitempty"`
}

type PublishResult struct {
	Epoch        string `json:"epoch"`
	Seq          uint64 `json:"seq"`
	Deduplicated bool   `json:"deduplicated,omitempty"`
}

func (r PublishResult) Cursor() Cursor {
	return Cursor{Epoch: r.Epoch, Seq: r.Seq}
}

const (
	ResetEpochMismatch = "epoch_mismatch"
	ResetCursorExpired = "cursor_expired"
	ResetCursorAhead   = "cursor_ahead"
)

type CursorReset struct {
	Reason            string `json:"reason"`
	RequestedEpoch    string `json:"requested_epoch"`
	RequestedSeq      uint64 `json:"requested_seq"`
	CurrentEpoch      string `json:"current_epoch"`
	EarliestSeq       uint64 `json:"earliest_seq"`
	LatestSeq         uint64 `json:"latest_seq"`
	ActiveRunStartSeq uint64 `json:"active_run_start_seq"`
}

type DeliveryKind string

const (
	DeliveryEvent       DeliveryKind = "event"
	DeliveryCursorReset DeliveryKind = "cursor_reset"
)

type Delivery struct {
	Kind  DeliveryKind
	Event Event
	Reset *CursorReset
}

type SessionMeta struct {
	SessionID         string       `json:"session_id"`
	Epoch             string       `json:"epoch"`
	State             SessionState `json:"state"`
	EarliestSeq       uint64       `json:"earliest_seq"`
	LatestSeq         uint64       `json:"latest_seq"`
	ActiveRunStartSeq uint64       `json:"active_run_start_seq"`
	CreatedAt         time.Time    `json:"created_at"`
	UpdatedAt         time.Time    `json:"updated_at"`
}

type SessionSnapshot struct {
	Meta            SessionMeta `json:"meta"`
	SubscriberCount int         `json:"subscriber_count"`
}
