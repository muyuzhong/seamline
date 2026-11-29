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

	StateWaitingApproval SessionState = "waiting_approval"
)

const (
	TypeRunStarted     = "run_started"
	TypeRunFinished    = "run_finished"
	TypeRunFailed      = "run_failed"
	TypeRunInterrupted = "run_interrupted"

	TypeApprovalRequested = "approval_requested"
	TypeApprovalResolved  = "approval_resolved"

	TypeCancel = "cancel"
	TypeSteer  = "steer"
)

type RunPolicy string

const (
	RunPolicyReject    RunPolicy = "reject"
	RunPolicyInterrupt RunPolicy = "interrupt"
	RunPolicyEnqueue   RunPolicy = "enqueue"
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

type Entry struct {
	Type        string
	RunID       string
	InterruptID string
	RunPolicy   RunPolicy
	Payload     json.RawMessage
}

type Event struct {
	Seq         uint64          `json:"seq"`
	Epoch       string          `json:"epoch"`
	Type        string          `json:"type"`
	RunID       string          `json:"run_id,omitempty"`
	InterruptID string          `json:"interrupt_id,omitempty"`
	Payload     json.RawMessage `json:"payload,omitempty"`
	CreatedAt   time.Time       `json:"created_at"`
}

func (e Event) Cursor() Cursor {
	return Cursor{Epoch: e.Epoch, Seq: e.Seq}
}

type PublishRequest struct {
	Type           string          `json:"type"`
	RunID          string          `json:"run_id,omitempty"`
	InterruptID    string          `json:"interrupt_id,omitempty"`
	RunPolicy      RunPolicy       `json:"run_policy,omitempty"`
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

type Lease struct {
	TTLMs     int64     `json:"ttl_ms"`
	ExpiresAt time.Time `json:"expires_at"`
}

type HeartbeatRequest struct {
	RunID      string `json:"run_id"`
	LeaseTTLMs int64  `json:"lease_ttl_ms,omitempty"`
}

type SessionMeta struct {
	SessionID           string       `json:"session_id"`
	Epoch               string       `json:"epoch"`
	State               SessionState `json:"state"`
	EarliestSeq         uint64       `json:"earliest_seq"`
	LatestSeq           uint64       `json:"latest_seq"`
	ActiveRunStartSeq   uint64       `json:"active_run_start_seq"`
	ActiveRunID         string       `json:"active_run_id,omitempty"`
	PendingInterruptIDs []string     `json:"pending_interrupt_ids,omitempty"`
	Lease               *Lease       `json:"lease,omitempty"`
	CommandEarliestSeq  uint64       `json:"command_earliest_seq"`
	CommandLatestSeq    uint64       `json:"command_latest_seq"`
	CreatedAt           time.Time    `json:"created_at"`
	UpdatedAt           time.Time    `json:"updated_at"`
}

type SessionSnapshot struct {
	Meta            SessionMeta `json:"meta"`
	SubscriberCount int         `json:"subscriber_count"`
}
