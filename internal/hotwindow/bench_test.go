package hotwindow_test

import (
	"context"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/muyuzhong/seamline/internal/hotwindow"
	"github.com/muyuzhong/seamline/internal/model"
)

func BenchmarkRunTree(b *testing.B) {
	ctx := context.Background()
	now := time.Now()
	for _, n := range []int{1, 128, 2048} {
		chain := make([]model.Entry, n)
		siblings := make([]model.Entry, n)
		for i := range chain {
			chain[i] = model.Entry{Type: model.TypeRunStarted, RunID: strconv.Itoa(i)}
			siblings[i] = chain[i]
			if i > 0 {
				chain[i].ParentRunID = chain[i-1].RunID
				siblings[i].ParentRunID = siblings[0].RunID
			}
		}
		start := func(b *testing.B, entries []model.Entry) *hotwindow.MemoryStorage {
			s := hotwindow.NewMemoryStorage(hotwindow.WithClock(func() time.Time { return now }))
			if _, err := s.EnsureStream(ctx, "s"); err != nil {
				b.Fatal(err)
			}
			for _, e := range entries {
				if _, err := s.Append(ctx, "s", e); err != nil {
					b.Fatal(err)
				}
			}
			return s
		}
		b.Run(fmt.Sprintf("RenewLast/%d", n), func(b *testing.B) {
			s := start(b, siblings)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := s.RenewLease(ctx, "s", siblings[n-1].RunID, time.Minute); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("Chain/%d", n), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				s := start(b, chain)
				if _, err := s.AppendCommand(ctx, "s", model.Entry{Type: model.TypeCancel}); err != nil {
					b.Fatal(err)
				}
				if _, err := s.Append(ctx, "s", model.Entry{Type: model.TypeRunFinished, RunID: chain[0].RunID}); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("SealSiblings/%d", n), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				s := start(b, siblings)
				if _, err := s.RenewLease(ctx, "s", siblings[0].RunID, time.Minute); err != nil {
					b.Fatal(err)
				}
				if err := s.SealExpiredRuns(ctx, 0); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
