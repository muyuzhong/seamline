package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/muyuzhong/seamline/internal/model"
)

type statusError struct {
	code int
	body string
}

func (e *statusError) Error() string {
	return fmt.Sprintf("status %d: %s", e.code, e.body)
}

func statusErrorOf(resp *http.Response) error {
	raw, _ := io.ReadAll(resp.Body)
	return &statusError{code: resp.StatusCode, body: strings.TrimSpace(string(raw))}
}

func fenced(err error) bool {
	var se *statusError
	return errors.As(err, &se) && se.code == http.StatusConflict
}

func retryable(ctx context.Context, err error) bool {
	if ctx.Err() != nil {
		return false
	}
	var se *statusError
	if errors.As(err, &se) {
		return se.code >= http.StatusInternalServerError
	}
	return true
}

type publisher struct {
	client   *http.Client
	endpoint string
	runID    string
	attempts int
	n        int
}

func (p *publisher) publish(ctx context.Context, eventType string, payload any) (model.PublishResult, error) {
	return p.send(ctx, model.PublishRequest{Type: eventType}, payload)
}

func (p *publisher) send(ctx context.Context, req model.PublishRequest, payload any) (model.PublishResult, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return model.PublishResult{}, err
	}
	p.n++
	req.RunID, req.Payload, req.IdempotencyKey = p.runID, raw, fmt.Sprintf("%s:%d", p.runID, p.n)
	client := p.client
	if req.RunPolicy == model.RunPolicyEnqueue {
		// No Timeout: an enqueued run_started is answered only once the active run has ended.
		client = &http.Client{}
	}

	for attempt := 1; ; attempt++ {
		var res model.PublishResult
		err := postJSON(ctx, client, p.endpoint, req, &res)
		if err == nil || attempt >= p.attempts || !retryable(ctx, err) {
			return res, err
		}
		if !sleepWithContext(ctx, time.Duration(attempt)*100*time.Millisecond) {
			return model.PublishResult{}, errInterrupted
		}
	}
}

func (p *publisher) abort(cause error) error {
	if fenced(cause) {
		return cause
	}
	eventType := model.TypeRunFailed
	if errors.Is(cause, errCancelled) || errors.Is(cause, errInterrupted) {
		eventType = model.TypeRunInterrupted
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, _ = p.publish(ctx, eventType, map[string]string{"run_id": p.runID, "reason": cause.Error()})
	return cause
}

func postJSON(ctx context.Context, client *http.Client, endpoint string, body, dst any) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	if resp.StatusCode != http.StatusOK {
		return statusErrorOf(resp)
	}
	return json.NewDecoder(resp.Body).Decode(dst)
}
