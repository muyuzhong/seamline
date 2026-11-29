package main

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/muyuzhong/seamline/internal/model"
)

const reconnectDelay = 200 * time.Millisecond

type steerQueue struct {
	mu    sync.Mutex
	texts []string
}

func (q *steerQueue) push(text string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.texts = append(q.texts, text)
}

func (q *steerQueue) drain() []string {
	q.mu.Lock()
	defer q.mu.Unlock()
	texts := q.texts
	q.texts = nil
	return texts
}

type commandWatcher struct {
	client *http.Client
	url    string
	runID  string
	cancel context.CancelCauseFunc
	steers *steerQueue
	logger *slog.Logger
	cursor model.Cursor
}

func newCommandWatcher(url, runID string, cancel context.CancelCauseFunc, logger *slog.Logger) *commandWatcher {
	// No client Timeout: it would cut the long-lived SSE response.
	return &commandWatcher{client: &http.Client{}, url: url, runID: runID, cancel: cancel, steers: &steerQueue{}, logger: logger}
}

func (w *commandWatcher) run(ctx context.Context) {
	for {
		err := w.listen(ctx)
		if ctx.Err() != nil {
			return
		}
		w.logger.Warn("command stream lost, reconnecting", "error", err, "cursor", w.cursor.String())
		if !sleepWithContext(ctx, reconnectDelay) {
			return
		}
	}
}

func (w *commandWatcher) listen(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, w.url, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "text/event-stream")
	if !w.cursor.IsZero() {
		req.Header.Set("Last-Event-ID", w.cursor.String())
	}
	resp, err := w.client.Do(req)
	if err != nil {
		return err
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	if resp.StatusCode != http.StatusOK {
		return statusErrorOf(resp)
	}
	return readFrames(resp.Body, w.handle)
}

func (w *commandWatcher) handle(f sseFrame) {
	// cursor_reset is followed by the replay; stream_error by EOF and a reconnect.
	if f.event != "" || f.data == "" {
		return
	}
	var cmd model.Event
	if json.Unmarshal([]byte(f.data), &cmd) != nil || !w.advance(cmd) || cmd.RunID != w.runID {
		return
	}
	w.logger.Info("command received", "type", cmd.Type, "seq", cmd.Seq)
	switch cmd.Type {
	case model.TypeCancel:
		w.cancel(errCancelled)
	case model.TypeSteer:
		if text := steerText(cmd.Payload); text != "" {
			w.steers.push(text)
		}
	}
}

func (w *commandWatcher) advance(cmd model.Event) bool {
	if cmd.Epoch == w.cursor.Epoch && cmd.Seq <= w.cursor.Seq {
		return false
	}
	w.cursor = cmd.Cursor()
	return true
}

func steerText(payload json.RawMessage) string {
	var p struct {
		Text string `json:"text"`
	}
	_ = json.Unmarshal(payload, &p)
	return p.Text
}

type sseFrame struct {
	event string
	data  string
}

func (f *sseFrame) add(line string) {
	field, value, _ := strings.Cut(line, ":")
	value = strings.TrimPrefix(value, " ")
	switch field {
	case "event":
		f.event = value
	case "data":
		if f.data != "" {
			f.data += "\n"
		}
		f.data += value
	}
}

func readFrames(body io.Reader, handle func(sseFrame)) error {
	sc := bufio.NewScanner(body)
	sc.Buffer(make([]byte, 0, 64<<10), 1<<20)
	var f sseFrame
	for sc.Scan() {
		if line := sc.Text(); line != "" {
			f.add(line)
			continue
		}
		handle(f)
		f = sseFrame{}
	}
	if err := sc.Err(); err != nil {
		return err
	}
	return io.ErrUnexpectedEOF
}
