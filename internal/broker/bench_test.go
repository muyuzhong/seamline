package broker

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/muyuzhong/seamline/internal/hotwindow"
	"github.com/muyuzhong/seamline/internal/model"
)

func BenchmarkSweeperSeal10kIdleSessions(b *testing.B) {
	store := hotwindow.NewMemoryStorage()
	brk := New(store, Config{SweepInterval: time.Hour})
	defer func() { _ = brk.Close() }()
	ctx := context.Background()
	for i := 0; i < 10000; i++ {
		if _, err := brk.Publish(ctx, fmt.Sprintf("idle-%d", i), model.PublishRequest{Type: "msg"}); err != nil {
			b.Fatal(err)
		}
	}
	if _, err := brk.Publish(ctx, "active-1", model.PublishRequest{Type: model.TypeRunStarted}); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = store.SealExpiredRuns(ctx, DefaultActiveRunIdleTimeout)
	}
}
