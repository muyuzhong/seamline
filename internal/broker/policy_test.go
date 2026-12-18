package broker

import (
	"context"
	"errors"
	"testing"

	"github.com/muyuzhong/seamline/internal/hotwindow"
	"github.com/muyuzhong/seamline/internal/model"
)

func startReq(runID string, policy model.RunPolicy) model.PublishRequest {
	return model.PublishRequest{Type: model.TypeRunStarted, RunID: runID, RunPolicy: policy}
}

func TestRunPolicyRefusals(t *testing.T) {
	ctx := context.Background()
	b := New(hotwindow.NewMemoryStorage(), Config{})
	closeBroker(t, b)
	const sid = "legacy"
	mustPublish(t, b, sid, ev(model.TypeRunStarted, ""))

	cases := []struct {
		name string
		req  model.PublishRequest
		err  error
	}{
		{"unknown policy", startReq("run_x", "preempt"), ErrInvalidInput},
		{"policy on another type", model.PublishRequest{Type: "msg", RunPolicy: model.RunPolicyReject}, ErrInvalidInput},
		{"interrupt without run_id", startReq("", model.RunPolicyInterrupt), ErrInvalidInput},
		{"explicit reject", startReq("run_x", model.RunPolicyReject), ErrActiveRunExists},
		{"interrupt of an unfenced run", startReq("run_x", model.RunPolicyInterrupt), ErrRunNotInterruptible},
	}
	for _, tc := range cases {
		if _, err := b.Publish(ctx, sid, tc.req); !errors.Is(err, tc.err) {
			t.Fatalf("%s: want %v, got %v", tc.name, tc.err, err)
		}
	}
	if _, err := b.Submit(ctx, sid, model.PublishRequest{Type: model.TypeCancel, RunPolicy: model.RunPolicyReject}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("a command must not carry a run_policy, got %v", err)
	}
	if meta := mustInspect(t, b, sid); meta.LatestSeq != 1 || meta.ActiveRunStartSeq != 1 {
		t.Fatalf("refusals must change nothing: %+v", meta)
	}
}
