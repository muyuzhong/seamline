package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"

	"github.com/muyuzhong/seamline/internal/model"
)

func awaitApprovals(ctx context.Context, pub *publisher, resolved *inbox[model.Event], toolArgs [][]string, logger *slog.Logger) error {
	pending := make(map[string]bool, len(toolArgs))
	for t, parts := range toolArgs {
		id := callID(t)
		payload := map[string]any{"call_id": id, "name": "search", "args": json.RawMessage(strings.Join(parts, ""))}
		if _, err := pub.send(ctx, model.PublishRequest{Type: model.TypeApprovalRequested, InterruptID: id}, payload); err != nil {
			return err
		}
		pending[id] = true
	}
	logger.Info("waiting for approvals", "pending", len(pending))
	for len(pending) > 0 {
		select {
		case <-ctx.Done():
			return errInterrupted
		case <-resolved.wake:
		}
		if err := publishResults(ctx, pub, pending, resolved.drain()); err != nil {
			return err
		}
	}
	return nil
}

func publishResults(ctx context.Context, pub *publisher, pending map[string]bool, resolutions []model.Event) error {
	for _, cmd := range resolutions {
		if !pending[cmd.InterruptID] {
			continue
		}
		delete(pending, cmd.InterruptID)
		payload := map[string]string{"call_id": cmd.InterruptID, "decision": decisionOf(cmd.Payload)}
		if _, err := pub.publish(ctx, "tool_result", payload); err != nil {
			return err
		}
	}
	return nil
}

func decisionOf(payload json.RawMessage) string {
	var p struct {
		Decision string `json:"decision"`
	}
	if json.Unmarshal(payload, &p) != nil || p.Decision != "approve" {
		return "deny"
	}
	return "approve"
}
