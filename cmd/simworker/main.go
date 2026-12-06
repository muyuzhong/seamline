package main

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/muyuzhong/seamline/internal/model"
)

const (
	defaultSimText = "Seamline gives every event the next monotonic cursor <epoch>:<seq> and pins the active run, so a disconnect or an F5 in the middle of a long answer resumes exactly at the next event."
	reconnectDelay = 200 * time.Millisecond
)

var (
	errInterrupted = errors.New("interrupted")
	errCancelled   = errors.New("cancelled")
)

type (
	simConfig struct {
		base, session, runID, prompt, text string
		tools, attempts                    int
		delay, leaseTTL                    time.Duration
		approval                           bool
		policy                             model.RunPolicy
	}
	statusError struct {
		code int
		body string
	}
	publisher struct {
		client          *http.Client
		endpoint, runID string
		attempts, n     int
	}
	commandWatcher struct {
		url, runID string
		cancel     context.CancelCauseFunc
		steers     chan string
		approvals  chan model.Event
		logger     *slog.Logger
		cursor     model.Cursor
	}
)

func main() {
	var cfg simConfig
	var policy string
	var rb [6]byte
	flag.StringVar(&cfg.base, "server", "http://localhost:8080", "Seamline base URL")
	flag.StringVar(&cfg.session, "session", "demo-1", "target session ID")
	flag.DurationVar(&cfg.delay, "delay", 30*time.Millisecond, "delay between streamed rounds of events")
	flag.StringVar(&cfg.text, "text", defaultSimText, "assistant text to stream as assistant_delta events")
	flag.StringVar(&cfg.prompt, "prompt", "Simulate a resumable AI assistant run.", "user_message content")
	flag.StringVar(&cfg.runID, "run-id", "", "run ID used in payloads and idempotency keys (auto-generated if empty)")
	flag.IntVar(&cfg.tools, "tools", 0, "number of parallel tool calls whose JSON arguments stream interleaved with the text")
	flag.IntVar(&cfg.attempts, "attempts", 3, "attempts per publish; retries reuse the idempotency key")
	flag.BoolVar(&cfg.approval, "approval", false, "after streaming, wait for an approval_resolved command for every tool call (implies --tools 1)")
	flag.DurationVar(&cfg.leaseTTL, "lease-ttl", 0, "lease TTL requested by every heartbeat (0 uses the server default)")
	flag.StringVar(&policy, "run-policy", "", "run_started policy while another run is active: reject (default), interrupt or enqueue")
	flag.Parse()

	_, _ = rand.Read(rb[:])
	cfg.base, cfg.session = strings.TrimRight(strings.TrimSpace(cfg.base), "/"), strings.TrimSpace(cfg.session)
	cfg.runID, cfg.text = cmp.Or(strings.TrimSpace(cfg.runID), "run_"+hex.EncodeToString(rb[:])), cmp.Or(cfg.text, defaultSimText)
	cfg.tools, cfg.attempts, cfg.leaseTTL, cfg.policy = max(cfg.tools, 0), max(cfg.attempts, 1), max(cfg.leaseTTL, 0), model.RunPolicy(strings.TrimSpace(policy))
	if cfg.approval {
		cfg.tools = max(cfg.tools, 1)
	}
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	if cfg.session == "" {
		logger.Error("session ID must not be empty")
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if last, err := runSimulation(ctx, cfg, logger); errors.Is(err, errCancelled) {
		logger.Info("run cancelled", "run_id", cfg.runID)
	} else if err != nil {
		logger.Error("simulation failed", "run_id", cfg.runID, "fenced", fenced(err), "error", err)
		os.Exit(1)
	} else {
		logger.Info("run finished", "run_id", cfg.runID, "seamline_cursor", last.Cursor().String())
	}
}

func runSimulation(ctx context.Context, cfg simConfig, logger *slog.Logger) (model.PublishResult, error) {
	session, client := cfg.base+"/v1/sessions/"+url.PathEscape(cfg.session), &http.Client{Timeout: 10 * time.Second}
	pub := &publisher{client: client, endpoint: session + "/events", runID: cfg.runID, attempts: cfg.attempts}
	if _, err := pub.send(ctx, model.PublishRequest{Type: model.TypeRunStarted, RunPolicy: cfg.policy}, map[string]string{"run_id": cfg.runID}); err != nil {
		return model.PublishResult{}, err
	}
	runCtx, cancel := context.WithCancelCause(ctx)
	w := &commandWatcher{
		url: session + "/commands/stream", runID: cfg.runID, cancel: cancel,
		steers: make(chan string, 256), approvals: make(chan model.Event, 256), logger: logger,
	}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); w.run(runCtx) }()
	go func() {
		defer wg.Done()
		heartbeatLoop(runCtx, client, session+"/heartbeat", model.HeartbeatRequest{RunID: cfg.runID, LeaseTTLMs: cfg.leaseTTL.Milliseconds()}, cancel, logger)
	}()
	err := streamRun(runCtx, pub, w, cfg)
	if err != nil && ctx.Err() != nil {
		err = errInterrupted
	} else if err != nil && runCtx.Err() != nil {
		err = context.Cause(runCtx)
	}
	cancel(nil)
	wg.Wait()
	if err != nil {
		return model.PublishResult{}, pub.abort(err)
	}
	return pub.publish(ctx, model.TypeRunFinished, map[string]string{"run_id": cfg.runID})
}

func streamRun(ctx context.Context, pub *publisher, cmds *commandWatcher, cfg simConfig) error {
	if _, err := pub.publish(ctx, "user_message", map[string]string{"role": "user", "content": cfg.prompt}); err != nil {
		return err
	}
	chunks, toolArgs := chunkRunes(cfg.text, 6), make([][]string, cfg.tools)
	rounds := len(chunks)
	for t := range toolArgs {
		toolArgs[t] = chunkRunes(fmt.Sprintf(`{"query":"seamline resume test %d","limit":%d}`, t+1, 5+t), 6)
		rounds = max(rounds, len(toolArgs[t]))
	}
	for i := 0; ; i++ {
		if i > 0 && i < rounds && !sleepCtx(ctx, cfg.delay) {
			return errInterrupted
		}
		if err := drainSteers(ctx, pub, cmds.steers); err != nil {
			return err
		}
		if i == rounds {
			break
		}
		if err := publishRound(ctx, pub, i, chunks, toolArgs); err != nil {
			return err
		}
	}
	if !cfg.approval {
		return nil
	}
	return awaitApprovals(ctx, pub, cmds.approvals, toolArgs)
}

func drainSteers(ctx context.Context, pub *publisher, steers <-chan string) error {
	for len(steers) > 0 {
		if _, err := pub.publish(ctx, "user_message", map[string]any{"role": "user", "content": <-steers, "steer": true}); err != nil {
			return err
		}
	}
	return nil
}

func publishRound(ctx context.Context, pub *publisher, i int, chunks []string, toolArgs [][]string) error {
	if i < len(chunks) {
		if _, err := pub.publish(ctx, "assistant_delta", map[string]string{"text": chunks[i]}); err != nil {
			return err
		}
	}
	for t, parts := range toolArgs {
		if i < len(parts) {
			if _, err := pub.publish(ctx, "tool_call_delta", map[string]string{"call_id": fmt.Sprintf("call_%d", t+1), "name": "search", "args_delta": parts[i]}); err != nil {
				return err
			}
		}
	}
	return nil
}

func awaitApprovals(ctx context.Context, pub *publisher, approvals <-chan model.Event, toolArgs [][]string) error {
	pending := make(map[string]bool, len(toolArgs))
	for t, parts := range toolArgs {
		id := fmt.Sprintf("call_%d", t+1)
		payload := map[string]any{"call_id": id, "name": "search", "args": json.RawMessage(strings.Join(parts, ""))}
		if _, err := pub.send(ctx, model.PublishRequest{Type: model.TypeApprovalRequested, InterruptID: id}, payload); err != nil {
			return err
		}
		pending[id] = true
	}
	for len(pending) > 0 {
		select {
		case <-ctx.Done():
			return errInterrupted
		case cmd := <-approvals:
			if !pending[cmd.InterruptID] {
				continue
			}
			delete(pending, cmd.InterruptID)
			decision := "deny"
			if jsonField(cmd.Payload, "decision") == "approve" {
				decision = "approve"
			}
			if _, err := pub.publish(ctx, "tool_result", map[string]string{"call_id": cmd.InterruptID, "decision": decision}); err != nil {
				return err
			}
		}
	}
	return nil
}

func jsonField(raw json.RawMessage, key string) string {
	var m map[string]string
	_ = json.Unmarshal(raw, &m)
	return m[key]
}

func chunkRunes(text string, width int) []string {
	runes := []rune(text)
	if len(runes) == 0 {
		return []string{""}
	}
	out := make([]string, 0, (len(runes)+width-1)/width)
	for i := 0; i < len(runes); i += width {
		out = append(out, string(runes[i:min(i+width, len(runes))]))
	}
	return out
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

func (e *statusError) Error() string { return fmt.Sprintf("status %d: %s", e.code, e.body) }
func fenced(err error) bool {
	var se *statusError
	return errors.As(err, &se) && se.code == http.StatusConflict
}

func doHTTP(ctx context.Context, client *http.Client, method, endpoint string, body io.Reader, hdrs map[string]string, onOK func(io.Reader) error) error {
	req, err := http.NewRequestWithContext(ctx, method, endpoint, body)
	if err != nil {
		return err
	}
	for k, v := range hdrs {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return &statusError{code: resp.StatusCode, body: strings.TrimSpace(string(b))}
	}
	return onOK(resp.Body)
}

func postJSON(ctx context.Context, client *http.Client, endpoint string, body, dst any) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	return doHTTP(ctx, client, http.MethodPost, endpoint, bytes.NewReader(raw), map[string]string{"Content-Type": "application/json"}, func(r io.Reader) error { return json.NewDecoder(r).Decode(dst) })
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
		client = &http.Client{}
	}
	for attempt := 1; ; attempt++ {
		var res model.PublishResult
		err := postJSON(ctx, client, p.endpoint, req, &res)
		var se *statusError
		if err == nil || attempt >= p.attempts || ctx.Err() != nil || (errors.As(err, &se) && se.code < http.StatusInternalServerError) {
			return res, err
		}
		if !sleepCtx(ctx, time.Duration(attempt)*100*time.Millisecond) {
			return model.PublishResult{}, errInterrupted
		}
	}
}

func (p *publisher) abort(cause error) error {
	if !fenced(cause) {
		eventType := model.TypeRunFailed
		if errors.Is(cause, errCancelled) || errors.Is(cause, errInterrupted) {
			eventType = model.TypeRunInterrupted
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = p.publish(ctx, eventType, map[string]string{"run_id": p.runID, "reason": cause.Error()})
	}
	return cause
}

func heartbeatLoop(ctx context.Context, client *http.Client, endpoint string, req model.HeartbeatRequest, fence context.CancelCauseFunc, logger *slog.Logger) {
	for wait := reconnectDelay; ; {
		var lease model.Lease
		if err := postJSON(ctx, client, endpoint, req, &lease); err == nil {
			wait = max(time.Duration(lease.TTLMs)*time.Millisecond/3, time.Millisecond)
		} else if fenced(err) {
			fence(err)
			return
		} else if ctx.Err() == nil {
			logger.Warn("heartbeat failed", "error", err)
		}
		if !sleepCtx(ctx, wait) {
			return
		}
	}
}

func (w *commandWatcher) run(ctx context.Context) {
	client := &http.Client{}
	for {
		hdrs := map[string]string{"Accept": "text/event-stream"}
		if !w.cursor.IsZero() {
			hdrs["Last-Event-ID"] = w.cursor.String()
		}
		err := doHTTP(ctx, client, http.MethodGet, w.url, nil, hdrs, func(r io.Reader) error { return w.scanFrames(ctx, r) })
		if ctx.Err() != nil || !sleepCtx(ctx, reconnectDelay) {
			return
		}
		w.logger.Warn("command stream lost, reconnecting", "error", err, "cursor", w.cursor.String())
	}
}

func (w *commandWatcher) scanFrames(ctx context.Context, body io.Reader) error {
	sc := bufio.NewScanner(body)
	sc.Buffer(make([]byte, 0, 64<<10), 1<<20)
	for event, data := "", ""; sc.Scan(); {
		if line := sc.Text(); line == "" {
			if event == "" && data != "" {
				w.handle(ctx, data)
			}
			event, data = "", ""
		} else if k, v, _ := strings.Cut(line, ":"); k == "event" {
			event = strings.TrimPrefix(v, " ")
		} else if k == "data" {
			data = strings.TrimPrefix(data+"\n"+strings.TrimPrefix(v, " "), "\n")
		}
	}
	return cmp.Or(sc.Err(), io.ErrUnexpectedEOF)
}

func (w *commandWatcher) handle(ctx context.Context, data string) {
	var cmd model.Event
	if json.Unmarshal([]byte(data), &cmd) != nil || (cmd.Epoch == w.cursor.Epoch && cmd.Seq <= w.cursor.Seq) || cmd.RunID != w.runID {
		return
	}
	w.cursor = cmd.Cursor()
	if cmd.Type == model.TypeCancel {
		w.cancel(errCancelled)
	} else if cmd.Type == model.TypeSteer {
		if text := jsonField(cmd.Payload, "text"); text != "" {
			select {
			case w.steers <- text:
			case <-ctx.Done():
			}
		}
	} else if cmd.Type == model.TypeApprovalResolved {
		select {
		case w.approvals <- cmd:
		case <-ctx.Done():
		}
	}
}
