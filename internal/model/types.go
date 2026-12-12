package model

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

type (
	SessionState string
	RunPolicy    string
)

const (
	StateIdle            SessionState = "idle"
	StateRunning         SessionState = "running"
	StateCompleted       SessionState = "completed"
	StateFailed          SessionState = "failed"
	StateInterrupted     SessionState = "interrupted"
	StateWaitingApproval SessionState = "waiting_approval"

	TypeRunStarted        = "run_started"
	TypeRunFinished       = "run_finished"
	TypeRunFailed         = "run_failed"
	TypeRunInterrupted    = "run_interrupted"
	TypeApprovalRequested = "approval_requested"
	TypeApprovalResolved  = "approval_resolved"
	TypeCancel            = "cancel"
	TypeSteer             = "steer"

	RunPolicyReject    RunPolicy = "reject"
	RunPolicyInterrupt RunPolicy = "interrupt"
	RunPolicyEnqueue   RunPolicy = "enqueue"

	ResetEpochMismatch = "epoch_mismatch"
	ResetCursorExpired = "cursor_expired"
	ResetCursorAhead   = "cursor_ahead"
)

var (
	ErrInvalidCursor = errors.New("invalid cursor")
	terminalStates   = map[string]SessionState{TypeRunFinished: StateCompleted, TypeRunFailed: StateFailed, TypeRunInterrupted: StateInterrupted}
)

func TerminalState(eventType string) (SessionState, bool) {
	s, ok := terminalStates[eventType]
	return s, ok
}

func IsLifecycleEvent(eventType string) bool {
	_, term := terminalStates[eventType]
	return term || eventType == TypeApprovalRequested
}

type Cursor struct {
	Epoch string
	Seq   uint64
}

func ParseCursor(raw string) (Cursor, error) {
	if raw == "" {
		return Cursor{}, nil
	}
	var c Cursor
	seq := raw
	if i := strings.LastIndexByte(raw, ':'); i != -1 {
		if c.Epoch, seq = raw[:i], raw[i+1:]; c.Epoch == "" {
			return Cursor{}, fmt.Errorf("%w format", ErrInvalidCursor)
		}
	}
	n, err := strconv.ParseUint(seq, 10, 64)
	if err != nil {
		return Cursor{}, fmt.Errorf("%w seq: %w", ErrInvalidCursor, err)
	}
	c.Seq = n
	return c, nil
}

func (c Cursor) String() string        { return c.Epoch + ":" + strconv.FormatUint(c.Seq, 10) }
func (c Cursor) IsZero() bool          { return c.Epoch == "" && c.Seq == 0 }
func (e Event) Cursor() Cursor         { return Cursor{Epoch: e.Epoch, Seq: e.Seq} }
func (r PublishResult) Cursor() Cursor { return Cursor{Epoch: r.Epoch, Seq: r.Seq} }

type (
	Entry struct {
		Type, RunID, ParentRunID, InterruptID, IdempotencyKey string
		RunPolicy                                             RunPolicy
		Payload                                               json.RawMessage
		IdempotencyTTL                                        time.Duration
	}
	Event struct {
		Seq         uint64          `json:"seq"`
		Epoch       string          `json:"epoch"`
		Type        string          `json:"type"`
		RunID       string          `json:"run_id,omitempty"`
		ParentRunID string          `json:"parent_run_id,omitempty"`
		InterruptID string          `json:"interrupt_id,omitempty"`
		Payload     json.RawMessage `json:"payload,omitempty"`
		CreatedAt   time.Time       `json:"created_at"`
	}
	PublishRequest struct {
		Type           string          `json:"type"`
		RunID          string          `json:"run_id,omitempty"`
		ParentRunID    string          `json:"parent_run_id,omitempty"`
		InterruptID    string          `json:"interrupt_id,omitempty"`
		RunPolicy      RunPolicy       `json:"run_policy,omitempty"`
		Payload        json.RawMessage `json:"payload,omitempty"`
		IdempotencyKey string          `json:"idempotency_key,omitempty"`
	}
	PublishResult struct {
		Epoch        string `json:"epoch"`
		Seq          uint64 `json:"seq"`
		Deduplicated bool   `json:"deduplicated,omitempty"`
	}
	CursorReset struct {
		Reason            string `json:"reason"`
		RequestedEpoch    string `json:"requested_epoch"`
		RequestedSeq      uint64 `json:"requested_seq"`
		CurrentEpoch      string `json:"current_epoch"`
		EarliestSeq       uint64 `json:"earliest_seq"`
		LatestSeq         uint64 `json:"latest_seq"`
		ActiveRunStartSeq uint64 `json:"active_run_start_seq"`
	}
	RawEvent struct {
		Seq  uint64
		JSON []byte
	}
	Window struct {
		Epoch                                     string
		EarliestSeq, LatestSeq, ActiveRunStartSeq uint64
	}
	Lease struct {
		TTLMs     int64     `json:"ttl_ms"`
		ExpiresAt time.Time `json:"expires_at"`
	}
	SubRun struct {
		RunID       string `json:"run_id"`
		ParentRunID string `json:"parent_run_id"`
		StartSeq    uint64 `json:"start_seq"`
		Lease       *Lease `json:"lease,omitempty"`
	}
	HeartbeatRequest struct {
		RunID      string `json:"run_id"`
		LeaseTTLMs int64  `json:"lease_ttl_ms,omitempty"`
	}
	SessionMeta struct {
		SessionID           string       `json:"session_id"`
		Epoch               string       `json:"epoch"`
		State               SessionState `json:"state"`
		EarliestSeq         uint64       `json:"earliest_seq"`
		LatestSeq           uint64       `json:"latest_seq"`
		ActiveRunStartSeq   uint64       `json:"active_run_start_seq"`
		ActiveRunID         string       `json:"active_run_id,omitempty"`
		PendingInterruptIDs []string     `json:"pending_interrupt_ids,omitempty"`
		QueuedRunIDs        []string     `json:"queued_run_ids,omitempty"`
		Lease               *Lease       `json:"lease,omitempty"`
		SubRuns             []SubRun     `json:"sub_runs,omitempty"`
		CommandEarliestSeq  uint64       `json:"command_earliest_seq"`
		CommandLatestSeq    uint64       `json:"command_latest_seq"`
		CreatedAt           time.Time    `json:"created_at"`
		UpdatedAt           time.Time    `json:"updated_at"`
	}
	SessionSnapshot struct {
		Meta            SessionMeta `json:"meta"`
		SubscriberCount int         `json:"subscriber_count"`
	}
)

func SortSessions(sessions []SessionMeta) {
	// Compare by index to avoid copying two full snapshots per comparison.
	sort.Slice(sessions, func(i, j int) bool {
		if c := sessions[i].CreatedAt.Compare(sessions[j].CreatedAt); c != 0 {
			return c < 0
		}
		return sessions[i].SessionID < sessions[j].SessionID
	})
}
