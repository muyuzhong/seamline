package redisstore

import (
	"context"
	"fmt"
	"hash/crc32"
	"maps"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/muyuzhong/seamline/internal/hotwindow"
	"github.com/muyuzhong/seamline/internal/model"
	"github.com/muyuzhong/seamline/internal/storagetest"
	"github.com/redis/go-redis/v9"
)

var prefixes atomic.Int64

func backend(t *testing.T) func(o storagetest.Options) *Storage {
	url := os.Getenv("SEAMLINE_TEST_REDIS_URL")
	if url == "" {
		t.Skip("set SEAMLINE_TEST_REDIS_URL to run the storage contract against Redis or Valkey")
	}
	cluster := os.Getenv("SEAMLINE_TEST_REDIS_CLUSTER") != ""
	prefix := fmt.Sprintf("sltest-%d-%d", time.Now().UnixNano(), prefixes.Add(1))
	return func(o storagetest.Options) *Storage {
		s, err := Open(url, cluster, WithPrefix(prefix), WithRetention(o.Retention), WithClock(o.Clock), WithEpochSource(o.Epochs))
		if err != nil {
			t.Fatalf("Open(%s): %v", url, err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	}
}

func TestRedisStorageContract(t *testing.T) {
	backend(t)
	storagetest.Run(t, func(t *testing.T, o storagetest.Options) func() hotwindow.Storage {
		open := backend(t)
		return func() hotwindow.Storage { return open(o) }
	})
}

func TestReadersWakeWhenTheSubscriptionDrops(t *testing.T) {
	s := backend(t)(storagetest.Options{})
	ctx, id := context.Background(), "drop"
	if _, err := s.EnsureStream(ctx, id); err != nil {
		t.Fatalf("EnsureStream: %v", err)
	}
	subscribed := func() <-chan struct{} {
		t.Helper()
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
			_, _, wake, err := s.Read(ctx, id, false, 0, 10, nil)
			if err != nil || wake == nil {
				t.Fatalf("Read at the head: wake=%v err=%v", wake, err)
			}
			select {
			case <-wake:
			case <-time.After(100 * time.Millisecond):
				return wake
			}
		}
		t.Fatal("the subscription never settled")
		return nil
	}
	woken := func(wake <-chan struct{}, why string) {
		t.Helper()
		select {
		case <-wake:
		case <-time.After(5 * time.Second):
			t.Fatalf("no wake within 5s after %s", why)
		}
	}

	wake := subscribed()
	kill := func(ctx context.Context, c *redis.Client) error {
		return c.ClientKillByFilter(ctx, "TYPE", "pubsub").Err()
	}
	if cc, ok := s.c.(*redis.ClusterClient); ok {
		_ = cc.ForEachShard(ctx, kill)
	} else if c, ok := s.c.(*redis.Client); ok {
		_ = kill(ctx, c)
	}
	woken(wake, "the subscription connection was killed")
	wake = subscribed()
	if _, err := s.Append(ctx, id, model.Entry{Type: "msg"}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	woken(wake, "a write on a re-subscribed session")

	wake = subscribed()
	s.hub.mu.Lock()
	shards := slices.Collect(maps.Values(s.hub.shards))
	s.hub.mu.Unlock()
	for _, ps := range shards {
		_ = ps.SUnsubscribe(ctx) // what the server sends when it gives the slot away
	}
	woken(wake, "the server unsubscribed the channel")
	wake = subscribed()
	if _, err := s.Append(ctx, id, model.Entry{Type: "msg"}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	woken(wake, "a write after re-subscribing")
}

func TestEpochRotatesWhenThePrimaryChanges(t *testing.T) {
	s := backend(t)(storagetest.Options{})
	ctx, id := context.Background(), "promoted"
	if _, err := s.EnsureStream(ctx, id); err != nil {
		t.Fatalf("EnsureStream: %v", err)
	}
	before, err := s.Append(ctx, id, model.Entry{Type: "msg"})
	if err != nil {
		t.Fatalf("Append: %v", err)
	}
	promote := func() {
		t.Helper()
		// what a promoted replica sees: the session was last written under another replication ID
		if err := s.c.HSet(ctx, s.bucket(crc32.ChecksumIEEE([]byte(id))%buckets)+"s:"+id+":m", "rp", "earlier-primary").Err(); err != nil {
			t.Fatalf("HSET: %v", err)
		}
	}
	promote()
	after, err := s.Append(ctx, id, model.Entry{Type: "msg"})
	if err != nil || after.Epoch == before.Epoch || after.Seq != 2 {
		t.Fatalf("the first write on a new primary must rotate the epoch and keep the log: before=%+v after=%+v err=%v", before, after, err)
	}
	if again, err := s.Append(ctx, id, model.Entry{Type: "msg"}); err != nil || again.Epoch != after.Epoch {
		t.Fatalf("the epoch must stay put while the primary does: %+v err=%v", again, err)
	}
	promote()
	m, err := s.EnsureStream(ctx, id)
	if err != nil || m.Epoch == after.Epoch || m.LatestSeq != 3 {
		t.Fatalf("a reconnect on a new primary must see a rotated epoch over the same log: %+v err=%v", m, err)
	}
	if w, evs, _, err := s.Read(ctx, id, false, 0, 10, nil); err != nil || w.Epoch != m.Epoch || len(evs) != 3 {
		t.Fatalf("Read after rotation: %+v events=%d err=%v", w, len(evs), err)
	}
}

func TestConcurrentReadersOwnTheirResults(t *testing.T) {
	s := backend(t)(storagetest.Options{})
	ctx, id := context.Background(), "coalesce"
	if _, err := s.EnsureStream(ctx, id); err != nil {
		t.Fatalf("EnsureStream: %v", err)
	}
	for range 3 {
		if _, err := s.Append(ctx, id, model.Entry{Type: "msg"}); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	got := make([][]model.RawEvent, 64)
	var wg sync.WaitGroup
	for i := range got {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, evs, _, err := s.Read(ctx, id, false, 0, 10, make([]model.RawEvent, 0, 4))
			if err == nil && len(evs) > 0 {
				evs[0].Seq = uint64(100 + i)
			}
			got[i] = evs
		}()
	}
	wg.Wait()
	for i, evs := range got {
		if len(evs) != 3 || evs[0].Seq != uint64(100+i) || evs[1].Seq != 2 || evs[2].Seq != 3 {
			t.Fatalf("reader %d got %+v, want its own copy of seqs 1..3", i, evs)
		}
	}
}

func TestHandOffResultsDoNotOutliveTheirWaiter(t *testing.T) {
	var nowMs atomic.Int64
	nowMs.Store(time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC).UnixMilli())
	open := backend(t)
	o := storagetest.Options{Clock: func() time.Time { return time.UnixMilli(nowMs.Load()) }, Retention: hotwindow.Retention{IdempotencyWindow: time.Minute}}
	s, gone := open(o), open(o)
	ctx, id := context.Background(), "handoff"
	results := func() int64 {
		t.Helper()
		n, err := s.c.HLen(ctx, s.bucket(crc32.ChecksumIEEE([]byte(id))%buckets)+"s:"+id+":qr").Result()
		if err != nil {
			t.Fatalf("HLEN: %v", err)
		}
		return n
	}
	start := func(st *Storage, runID string) <-chan error {
		done := make(chan error, 1)
		go func() {
			_, err := st.Append(ctx, id, model.Entry{Type: model.TypeRunStarted, RunID: runID, RunPolicy: model.RunPolicyEnqueue})
			done <- err
		}()
		return done
	}
	queued := func(want ...string) {
		t.Helper()
		for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
			if m, _, _ := s.Stream(ctx, id); slices.Equal(m.QueuedRunIDs, want) {
				return
			} else if time.Now().After(deadline) {
				t.Fatalf("queued_run_ids = %v, want %v", m.QueuedRunIDs, want)
			}
		}
	}
	recv := func(ch <-chan error) error {
		t.Helper()
		select {
		case err := <-ch:
			return err
		case <-time.After(5 * time.Second):
			t.Fatal("waiter did not return within 5s")
			return nil
		}
	}
	finish := func(runID string) {
		t.Helper()
		if _, err := s.Append(ctx, id, model.Entry{Type: model.TypeRunFinished, RunID: runID}); err != nil {
			t.Fatalf("finish %s: %v", runID, err)
		}
	}

	if _, err := s.EnsureStream(ctx, id); err != nil {
		t.Fatalf("EnsureStream: %v", err)
	}
	if err := recv(start(s, "run_a")); err != nil {
		t.Fatalf("run_a: %v", err)
	}
	live := start(s, "run_b")
	queued("run_b")
	orphan := start(gone, "run_c")
	queued("run_b", "run_c")
	_ = gone.Close()
	if err := recv(orphan); err == nil {
		t.Fatal("a waiter whose client closed must fail")
	}

	finish("run_a")
	if err := recv(live); err != nil || results() != 0 {
		t.Fatalf("a hand-off result must be deleted once its waiter reads it: err=%v results=%d", err, results())
	}
	finish("run_b")
	if got := results(); got != 1 {
		t.Fatalf("the orphaned waiter's hand-off result must be parked, got %d", got)
	}
	nowMs.Add(time.Minute.Milliseconds())
	if err := s.Sweep(ctx); err != nil || results() != 0 {
		t.Fatalf("Sweep must purge an orphaned hand-off result after the idempotency window: err=%v results=%d", err, results())
	}
}
