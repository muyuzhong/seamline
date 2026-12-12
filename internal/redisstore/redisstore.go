package redisstore

import (
	"cmp"
	"context"
	"crypto/rand"
	_ "embed"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/muyuzhong/seamline/internal/hotwindow"
	"github.com/muyuzhong/seamline/internal/model"
	"github.com/redis/go-redis/v9"
)

const buckets = 1024

var (
	//go:embed store.lua
	source string
	script = redis.NewScript(source)
	codes  = map[string]error{
		"not_found": hotwindow.ErrStreamNotFound, "quota": hotwindow.ErrActiveRunQuotaExceeded, "exists": hotwindow.ErrActiveRunExists,
		"no_run": hotwindow.ErrNoActiveRun, "mismatch": hotwindow.ErrRunMismatch, "not_pending": hotwindow.ErrApprovalNotPending,
		"not_interruptible": hotwindow.ErrRunNotInterruptible,
	}
)

type (
	Option  func(*Storage)
	Storage struct {
		c         redis.UniversalClient
		hub       *hub
		prefix    string
		keys      [buckets]string
		retention hotwindow.Retention
		clock     func() time.Time
		newEpoch  func() string
		mu        sync.Mutex
		flights   map[readKey]*flight
	}
	readKey struct {
		id       string
		commands bool
		after    uint64
		limit    int
	}
	flight struct {
		done chan struct{}
		w    model.Window
		evs  []model.RawEvent
		wake <-chan struct{}
		err  error
	}
)

func WithPrefix(p string) Option { return func(s *Storage) { s.prefix = p } }
func WithRetention(r hotwindow.Retention) Option {
	return func(s *Storage) { s.retention = r.Normalized() }
}
func WithClock(fn func() time.Time) Option { return func(s *Storage) { s.clock = fn } }
func WithEpochSource(fn func() string) Option {
	return func(s *Storage) {
		if fn != nil {
			s.newEpoch = fn
		}
	}
}
func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
func str(v any) string      { s, _ := v.(string); return s }
func num(v any) int64       { n, _ := v.(int64); return n }
func list(v any) []any      { l, _ := v.([]any); return l }
func at(ms int64) time.Time { return time.UnixMilli(ms).UTC() }

var _ hotwindow.Storage = (*Storage)(nil)

func checkArgs(ctx context.Context, id string) error {
	if id == "" {
		return cmp.Or(ctx.Err(), hotwindow.ErrInvalidSessionID)
	}
	return ctx.Err()
}

func Open(url string, cluster bool, opts ...Option) (*Storage, error) {
	c, err := dial(url, cluster)
	if err != nil {
		return nil, err
	}
	s := &Storage{c: c, hub: newHub(c, cluster), prefix: "sl1", retention: hotwindow.Retention{}.Normalized(), newEpoch: func() string { return randomHex(6) }, flights: map[readKey]*flight{}}
	for _, opt := range opts {
		opt(s)
	}
	for i := range s.keys {
		s.keys[i] = fmt.Sprintf("%s:{b%04d}:", s.prefix, i)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := script.Load(ctx, c).Err(); err != nil {
		_ = s.Close()
		return nil, err
	}
	return s, nil
}

func dial(url string, cluster bool) (redis.UniversalClient, error) {
	if cluster {
		o, err := redis.ParseClusterURL(url)
		if err != nil {
			return nil, err
		}
		return redis.NewClusterClient(o), nil
	}
	o, err := redis.ParseURL(url)
	if err != nil {
		return nil, err
	}
	return redis.NewClient(o), nil
}

func (s *Storage) Close() error {
	s.hub.close()
	return s.c.Close()
}

func (s *Storage) bucket(b uint32) string { return s.keys[b] }

func (s *Storage) argv(op, id string, args ...any) []any {
	now, r := "", s.retention
	if s.clock != nil {
		now = strconv.FormatInt(s.clock().UnixMilli(), 10)
	}
	v := make([]any, 0, 8+len(args))
	v = append(v, op, id, now, r.HistoryTTL.Milliseconds(), r.MaxHistoryBytes, r.MaxActiveRunBytes, r.MetaTTL.Milliseconds(), r.IdempotencyWindow.Milliseconds())
	return append(v, args...)
}

func (s *Storage) session(ctx context.Context, op, id string, args ...any) ([]any, error) {
	if err := checkArgs(ctx, id); err != nil {
		return nil, err
	}
	v, err := script.Run(ctx, s.c, []string{s.bucket(crc32.ChecksumIEEE([]byte(id)) % buckets)}, s.argv(op, id, args...)...).Slice()
	if err != nil {
		return nil, s.refresh(err)
	}
	if err, ok := codes[str(v[0])]; ok {
		return nil, err
	}
	return v, nil
}

func (s *Storage) batch(ctx context.Context, keys []string, argv [][]any) ([]*redis.Cmd, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	run := func() ([]*redis.Cmd, error) {
		cmds := make([]*redis.Cmd, len(keys))
		_, err := s.c.Pipelined(ctx, func(p redis.Pipeliner) error {
			for i, k := range keys {
				cmds[i] = script.EvalSha(ctx, p, []string{k}, argv[i]...)
			}
			return nil
		})
		return cmds, err
	}
	cmds, err := run()
	if err != nil && redis.HasErrorPrefix(err, "NOSCRIPT") {
		if err = script.Load(ctx, s.c).Err(); err == nil {
			cmds, err = run()
		}
	}
	return cmds, s.refresh(err)
}

func (s *Storage) refresh(err error) error {
	var re redis.Error
	if cc, ok := s.c.(*redis.ClusterClient); ok && err != nil && !errors.As(err, &re) && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		// go-redis refreshes its slot map only on MOVED or every 10s, which would stall a dead primary's slots until then
		cc.ReloadState(context.Background())
	}
	return err
}

func (s *Storage) everyBucket(ctx context.Context, op string, args ...any) ([]*redis.Cmd, error) {
	argv := make([][]any, buckets)
	for i := range argv {
		// With server time the arguments are identical across all slots.
		if i == 0 || s.clock != nil {
			argv[i] = s.argv(op, "", args...)
		} else {
			argv[i] = argv[0]
		}
	}
	return s.batch(ctx, s.keys[:], argv)
}

func (s *Storage) watch(id string, kind int) <-chan struct{} {
	b := crc32.ChecksumIEEE([]byte(id)) % buckets
	return s.hub.watch(s.bucket(b)+"w:"+id, b, kind)
}

func parseMeta(v []any) model.SessionMeta {
	m := model.SessionMeta{
		SessionID: str(v[1]), Epoch: str(v[2]), State: model.SessionState(str(v[3])), EarliestSeq: uint64(num(v[4])), LatestSeq: uint64(num(v[5])),
		CommandEarliestSeq: uint64(num(v[6])), CommandLatestSeq: uint64(num(v[7])), CreatedAt: at(num(v[8])), UpdatedAt: at(num(v[9])),
	}
	runs, queue := list(v[10]), list(v[11])
	m.SubRuns = slices.Grow(m.SubRuns, max(0, len(runs)-1))
	for i, x := range runs {
		r := list(x)
		for _, p := range list(r[5]) {
			m.PendingInterruptIDs = append(m.PendingInterruptIDs, str(p))
		}
		var lease *model.Lease
		if until := num(r[4]); until != 0 {
			lease = &model.Lease{TTLMs: num(r[3]), ExpiresAt: at(until)}
		}
		if i == 0 {
			m.ActiveRunID, m.ActiveRunStartSeq, m.Lease = str(r[0]), uint64(num(r[2])), lease
			continue
		}
		m.SubRuns = append(m.SubRuns, model.SubRun{RunID: str(r[0]), ParentRunID: str(r[1]), StartSeq: uint64(num(r[2])), Lease: lease})
	}
	if len(m.PendingInterruptIDs) > 0 {
		m.State = model.StateWaitingApproval
	}
	m.QueuedRunIDs = slices.Grow(m.QueuedRunIDs, len(queue))
	for _, q := range queue {
		m.QueuedRunIDs = append(m.QueuedRunIDs, str(q))
	}
	return m
}

func (s *Storage) EnsureStream(ctx context.Context, id string) (model.SessionMeta, error) {
	v, err := s.session(ctx, "ensure", id, s.newEpoch())
	if err != nil {
		return model.SessionMeta{}, err
	}
	return parseMeta(v), nil
}

func (s *Storage) Stream(ctx context.Context, id string) (model.SessionMeta, bool, error) {
	v, err := s.session(ctx, "meta", id)
	if errors.Is(err, hotwindow.ErrStreamNotFound) {
		return model.SessionMeta{}, false, nil
	}
	if err != nil {
		return model.SessionMeta{}, false, err
	}
	return parseMeta(v), true, nil
}

func (s *Storage) Append(ctx context.Context, id string, e model.Entry) (model.PublishResult, error) {
	return s.write(ctx, "append", id, e)
}

func (s *Storage) AppendCommand(ctx context.Context, id string, e model.Entry) (model.PublishResult, error) {
	return s.write(ctx, "command", id, e)
}

func (s *Storage) write(ctx context.Context, op, id string, e model.Entry) (model.PublishResult, error) {
	payload, err := model.SingleLinePayload(e.Payload)
	if err != nil {
		return model.PublishResult{}, err
	}
	ticket := ""
	if e.RunPolicy == model.RunPolicyEnqueue {
		ticket = randomHex(8)
	}
	v, err := s.session(ctx, op, id, e.Type, e.RunID, e.ParentRunID, e.InterruptID, []byte(payload), e.IdempotencyKey, e.IdempotencyTTL.Milliseconds(), string(e.RunPolicy), ticket)
	if err != nil {
		return model.PublishResult{}, err
	}
	if str(v[0]) == "queued" {
		return s.await(ctx, id, ticket)
	}
	return model.PublishResult{Epoch: str(v[1]), Seq: uint64(num(v[2])), Deduplicated: num(v[3]) == 1}, nil
}

func (s *Storage) await(ctx context.Context, id, ticket string) (model.PublishResult, error) {
	for {
		wake := s.watch(id, kindQueue)
		if res, done, err := s.take(ctx, id, ticket, "0"); done || err != nil {
			return res, err
		}
		select {
		case <-wake:
		case <-ctx.Done():
			return s.withdraw(ctx, id, ticket)
		}
	}
}

func (s *Storage) withdraw(ctx context.Context, id, ticket string) (model.PublishResult, error) {
	wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if res, done, err := s.take(wctx, id, ticket, "1"); done || err != nil {
		return res, err
	}
	return model.PublishResult{}, ctx.Err()
}

func (s *Storage) take(ctx context.Context, id, ticket, withdraw string) (model.PublishResult, bool, error) {
	v, err := s.session(ctx, "take", id, ticket, withdraw)
	if err != nil || str(v[0]) != "done" {
		return model.PublishResult{}, err != nil, err
	}
	res := str(v[2])
	if err, ok := codes[res]; ok {
		return model.PublishResult{}, true, err
	}
	seq, _ := strconv.ParseUint(res[1:], 10, 64)
	return model.PublishResult{Epoch: str(v[1]), Seq: seq, Deduplicated: res[0] == '~'}, true, nil
}

func (s *Storage) RenewLease(ctx context.Context, id, runID string, ttl time.Duration) (model.Lease, error) {
	v, err := s.session(ctx, "lease", id, runID, ttl.Milliseconds())
	if err != nil {
		return model.Lease{}, err
	}
	return model.Lease{TTLMs: num(v[1]), ExpiresAt: at(num(v[2]))}, nil
}

func (s *Storage) Read(ctx context.Context, id string, commands bool, after uint64, limit int, dst []model.RawEvent) (model.Window, []model.RawEvent, <-chan struct{}, error) {
	if err := checkArgs(ctx, id); err != nil {
		return model.Window{}, dst, nil, err
	}
	// subscribers of one session on this instance share each read; every caller copies into its own dst
	k := readKey{id, commands, after, limit}
	s.mu.Lock()
	f, joined := s.flights[k]
	if !joined {
		f = &flight{done: make(chan struct{})}
		s.flights[k] = f
	}
	s.mu.Unlock()
	if !joined {
		f.w, f.evs, f.wake, f.err = s.read(context.WithoutCancel(ctx), id, commands, after, limit)
		s.mu.Lock()
		delete(s.flights, k)
		s.mu.Unlock()
		close(f.done)
	}
	select {
	case <-f.done:
		return f.w, append(dst, f.evs...), f.wake, f.err
	case <-ctx.Done():
		return model.Window{}, dst, nil, ctx.Err()
	}
}

func (s *Storage) read(ctx context.Context, id string, commands bool, after uint64, limit int) (model.Window, []model.RawEvent, <-chan struct{}, error) {
	kind, flag := kindEvents, "0"
	if commands {
		kind, flag = kindCommands, "1"
	}
	wake := s.watch(id, kind)
	v, err := s.session(ctx, "read", id, flag, after, limit)
	if err != nil {
		return model.Window{}, nil, nil, err
	}
	w := model.Window{Epoch: str(v[1]), EarliestSeq: uint64(num(v[2])), LatestSeq: uint64(num(v[3])), ActiveRunStartSeq: uint64(num(v[4]))}
	recs := list(v[5])
	dst, last := make([]model.RawEvent, 0, len(recs)), after
	for _, x := range recs {
		rec := list(x)
		last, _ = strconv.ParseUint(strings.TrimSuffix(str(rec[0]), "-0"), 10, 64)
		ms, _ := strconv.ParseInt(str(rec[2]), 10, 64)
		dst = append(dst, model.RawEvent{Seq: last, JSON: encodeEvent(last, w.Epoch, str(rec[1]), ms)})
	}
	if limit <= 0 || last < w.LatestSeq {
		return w, dst, nil, nil
	}
	return w, dst, wake, nil
}

func encodeEvent(seq uint64, epoch, body string, ms int64) []byte {
	b := strconv.AppendUint(append(make([]byte, 0, len(body)+len(epoch)+80), `{"seq":`...), seq, 10)
	b = append(model.AppendJSONString(append(b, `,"epoch":`...), epoch), body...)
	b = at(ms).AppendFormat(append(b, `,"created_at":"`...), time.RFC3339Nano)
	return append(b, `"}`...)
}

func (s *Storage) SealExpiredRuns(ctx context.Context, idleTimeout time.Duration) error {
	_, err := s.everyBucket(ctx, "tick", idleTimeout.Milliseconds())
	return err
}

func (s *Storage) Sweep(ctx context.Context) error {
	_, err := s.everyBucket(ctx, "tick", -1)
	return err
}

func (s *Storage) Touch(ctx context.Context, ids ...string) error {
	if len(ids) == 0 {
		return ctx.Err()
	}
	keys, argv := make([]string, len(ids)), make([][]any, len(ids))
	for i, id := range ids {
		keys[i], argv[i] = s.bucket(crc32.ChecksumIEEE([]byte(id))%buckets), s.argv("touch", id)
	}
	_, err := s.batch(ctx, keys, argv)
	return err
}

func (s *Storage) List(ctx context.Context) ([]model.SessionMeta, error) {
	cmds, err := s.everyBucket(ctx, "list")
	if err != nil {
		return nil, err
	}
	var out []model.SessionMeta
	for _, c := range cmds {
		for _, v := range list(c.Val()) {
			out = append(out, parseMeta(list(v)))
		}
	}
	slices.SortFunc(out, func(a, b model.SessionMeta) int {
		return cmp.Or(a.CreatedAt.Compare(b.CreatedAt), cmp.Compare(a.SessionID, b.SessionID))
	})
	return out, nil
}
