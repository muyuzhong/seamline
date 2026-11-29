package main

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode"

	"github.com/muyuzhong/seamline/internal/model"
)

const defaultSimText = "Seamline gives every event the next monotonic cursor <epoch>:<seq> and pins the active run, so a disconnect or an F5 in the middle of a long answer resumes exactly at the next event."

var (
	errInterrupted = errors.New("interrupted")
	errCancelled   = errors.New("cancelled")
)

type simConfig struct {
	base     string
	session  string
	runID    string
	prompt   string
	text     string
	tools    int
	delay    time.Duration
	attempts int
	approval bool
	leaseTTL time.Duration
	policy   model.RunPolicy
}

func main() {
	var (
		serverURL = flag.String("server", "http://localhost:8080", "Seamline base URL")
		sessionID = flag.String("session", "demo-1", "target session ID")
		delay     = flag.Duration("delay", 30*time.Millisecond, "delay between streamed rounds of events")
		text      = flag.String("text", defaultSimText, "assistant text to stream as assistant_delta events")
		prompt    = flag.String("prompt", "Simulate a resumable AI assistant run.", "user_message content")
		runID     = flag.String("run-id", "", "run ID used in payloads and idempotency keys (auto-generated if empty)")
		tools     = flag.Int("tools", 0, "number of parallel tool calls whose JSON arguments stream interleaved with the text")
		attempts  = flag.Int("attempts", 3, "attempts per publish; retries reuse the idempotency key")
		approval  = flag.Bool("approval", false, "after streaming, wait for an approval_resolved command for every tool call (implies --tools 1)")
		leaseTTL  = flag.Duration("lease-ttl", 0, "lease TTL requested by every heartbeat (0 uses the server default)")
		policy    = flag.String("run-policy", "", "run_started policy while another run is active: reject (default), interrupt or enqueue")
	)
	flag.Parse()

	toolCalls := max(*tools, 0)
	if *approval {
		toolCalls = max(toolCalls, 1)
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg := simConfig{
		base:     strings.TrimRight(strings.TrimSpace(*serverURL), "/"),
		session:  strings.TrimSpace(*sessionID),
		runID:    cmp.Or(strings.TrimSpace(*runID), newRunID()),
		prompt:   *prompt,
		text:     cmp.Or(*text, defaultSimText),
		tools:    toolCalls,
		delay:    *delay,
		attempts: max(*attempts, 1),
		approval: *approval,
		leaseTTL: max(*leaseTTL, 0),
		policy:   model.RunPolicy(strings.TrimSpace(*policy)),
	}
	if cfg.session == "" {
		logger.Error("session ID must not be empty")
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	last, err := runSimulation(ctx, cfg, logger)
	switch {
	case errors.Is(err, errCancelled):
		logger.Info("run cancelled", "run_id", cfg.runID)
	case fenced(err):
		logger.Warn("run fenced: another run owns the session", "run_id", cfg.runID, "error", err)
		os.Exit(1)
	case err != nil:
		logger.Error("simulation failed", "run_id", cfg.runID, "error", err)
		os.Exit(1)
	default:
		logger.Info("run finished", "run_id", cfg.runID, "seamline_cursor", last.Cursor().String())
	}
}

func newRunID() string {
	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("run_%d", time.Now().UnixNano())
	}
	return "run_" + hex.EncodeToString(b[:])
}

func runSimulation(ctx context.Context, cfg simConfig, logger *slog.Logger) (model.PublishResult, error) {
	session := cfg.base + "/v1/sessions/" + url.PathEscape(cfg.session)
	client := &http.Client{Timeout: 10 * time.Second}
	pub := &publisher{client: client, endpoint: session + "/events", runID: cfg.runID, attempts: cfg.attempts}
	if err := startRun(ctx, pub, cfg, logger); err != nil {
		return model.PublishResult{}, err
	}

	runCtx, cancel := context.WithCancelCause(ctx)
	watcher := newCommandWatcher(session+"/commands/stream", cfg.runID, cancel, logger)
	beat := &heartbeater{client: client, endpoint: session + "/heartbeat", fence: cancel, logger: logger,
		req: model.HeartbeatRequest{RunID: cfg.runID, LeaseTTLMs: cfg.leaseTTL.Milliseconds()}}
	var wg sync.WaitGroup
	for _, loop := range []func(context.Context){watcher.run, beat.run} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			loop(runCtx)
		}()
	}
	err := streamRun(runCtx, pub, watcher, cfg, logger)
	if err != nil {
		err = runFailure(ctx, runCtx, err)
	}
	cancel(nil)
	wg.Wait()
	if err != nil {
		return model.PublishResult{}, pub.abort(err)
	}
	return pub.publish(ctx, model.TypeRunFinished, map[string]string{"run_id": cfg.runID})
}

func startRun(ctx context.Context, pub *publisher, cfg simConfig, logger *slog.Logger) error {
	logger.Info("starting run", "run_id", cfg.runID, "run_policy", cfg.policy)
	res, err := pub.send(ctx, model.PublishRequest{Type: model.TypeRunStarted, RunPolicy: cfg.policy}, map[string]string{"run_id": cfg.runID})
	if err == nil {
		logger.Info("run started", "run_id", cfg.runID, "cursor", res.Cursor().String())
	}
	return err
}

func runFailure(ctx, runCtx context.Context, err error) error {
	switch {
	case ctx.Err() != nil:
		return errInterrupted
	case runCtx.Err() != nil:
		return context.Cause(runCtx)
	default:
		return err
	}
}

func streamRun(ctx context.Context, pub *publisher, cmds *commandWatcher, cfg simConfig, logger *slog.Logger) error {
	if _, err := pub.publish(ctx, "user_message", map[string]string{"role": "user", "content": cfg.prompt}); err != nil {
		return err
	}
	chunks, toolArgs := chunkText(cfg.text), buildToolArgs(cfg.tools)
	logger.Info("streaming run", "run_id", cfg.runID, "text_chunks", len(chunks), "tools", len(toolArgs), "delay", cfg.delay.String())
	rounds := len(chunks)
	for _, parts := range toolArgs {
		rounds = max(rounds, len(parts))
	}
	for i := 0; i < rounds; i++ {
		if i > 0 && !sleepWithContext(ctx, cfg.delay) {
			return errInterrupted
		}
		if err := publishSteers(ctx, pub, cmds.steers.drain()); err != nil {
			return err
		}
		if err := publishRound(ctx, pub, i, chunks, toolArgs); err != nil {
			return err
		}
	}
	if err := publishSteers(ctx, pub, cmds.steers.drain()); err != nil {
		return err
	}
	if !cfg.approval {
		return nil
	}
	return awaitApprovals(ctx, pub, cmds.approvals, toolArgs, logger)
}

func publishSteers(ctx context.Context, pub *publisher, texts []string) error {
	for _, text := range texts {
		if _, err := pub.publish(ctx, "user_message", map[string]any{"role": "user", "content": text, "steer": true}); err != nil {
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
		if i >= len(parts) {
			continue
		}
		payload := map[string]string{"call_id": callID(t), "name": "search", "args_delta": parts[i]}
		if _, err := pub.publish(ctx, "tool_call_delta", payload); err != nil {
			return err
		}
	}
	return nil
}

func callID(t int) string {
	return fmt.Sprintf("call_%d", t+1)
}

func buildToolArgs(n int) [][]string {
	out := make([][]string, n)
	for t := range out {
		args := fmt.Sprintf(`{"query":"seamline resume test %d","limit":%d}`, t+1, 5+t)
		out[t] = chunkFixedRunes([]rune(args), 6)
	}
	return out
}

func sleepWithContext(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func chunkText(text string) []string {
	runes := []rune(text)
	if len(runes) == 0 {
		return []string{""}
	}
	if len(runes) <= 120 {
		return chunkFixedRunes(runes, 2)
	}
	return chunkNaturalTokens(runes, 8)
}

func chunkFixedRunes(runes []rune, width int) []string {
	out := make([]string, 0, (len(runes)+width-1)/width)
	for i := 0; i < len(runes); i += width {
		end := min(i+width, len(runes))
		out = append(out, string(runes[i:end]))
	}
	return out
}

func chunkNaturalTokens(runes []rune, maxBytes int) []string {
	var chunks []string
	var cur strings.Builder
	for i, r := range runes {
		cur.WriteRune(r)
		space := unicode.IsSpace(r)
		wordEnd := space && i+1 < len(runes) && !unicode.IsSpace(runes[i+1])
		if wordEnd || (!space && cur.Len() >= maxBytes) {
			chunks = append(chunks, cur.String())
			cur.Reset()
		}
	}
	if cur.Len() > 0 {
		chunks = append(chunks, cur.String())
	}
	return chunks
}
