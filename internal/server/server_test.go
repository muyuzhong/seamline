package server_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/muyuzhong/seamline/internal/broker"
	"github.com/muyuzhong/seamline/internal/hotwindow"
	"github.com/muyuzhong/seamline/internal/model"
	"github.com/muyuzhong/seamline/internal/server"
)

type sseFrame struct {
	Comment string
	ID      string
	Event   string
	Data    string
}

type sseClient struct {
	frames     chan sseFrame
	errCh      chan error
	cancel     context.CancelFunc
	body       io.Closer
	corsOrigin string
}

func openSSEStream(t *testing.T, url string, headers map[string]string) *sseClient {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		cancel()
		t.Fatalf("NewRequest: %v", err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}

	resp, err := http.DefaultClient.Do(req) //nolint:bodyclose
	if err != nil {
		cancel()
		t.Fatalf("GET %s: %v", url, err)
	}
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		cancel()
		t.Fatalf("GET %s expected 200, got %d: %s", url, resp.StatusCode, string(raw))
	}

	sc := &sseClient{
		frames:     make(chan sseFrame, 256),
		errCh:      make(chan error, 1),
		cancel:     cancel,
		body:       resp.Body,
		corsOrigin: resp.Header.Get("Access-Control-Allow-Origin"),
	}

	go func() {
		defer close(sc.frames)
		defer func() {
			_ = resp.Body.Close()
		}()

		scanner := bufio.NewScanner(resp.Body)
		scanner.Buffer(make([]byte, 0, 64*1024), 2*1024*1024)

		var (
			curID      string
			curEvent   string
			curComment []string
			curData    []string
		)

		flushFrame := func() {
			if curID == "" && curEvent == "" && len(curComment) == 0 && len(curData) == 0 {
				return
			}
			frame := sseFrame{
				Comment: strings.Join(curComment, "\n"),
				ID:      curID,
				Event:   curEvent,
				Data:    strings.Join(curData, "\n"),
			}
			curID = ""
			curEvent = ""
			curComment = nil
			curData = nil
			select {
			case sc.frames <- frame:
			case <-ctx.Done():
			}
		}

		for scanner.Scan() {
			line := scanner.Text()
			if line == "" {
				flushFrame()
				continue
			}
			if strings.HasPrefix(line, ":") {
				curComment = append(curComment, strings.TrimSpace(strings.TrimPrefix(line, ":")))
			} else if strings.HasPrefix(line, "id:") {
				curID = strings.TrimSpace(strings.TrimPrefix(line, "id:"))
			} else if strings.HasPrefix(line, "event:") {
				curEvent = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
			} else if strings.HasPrefix(line, "data:") {
				curData = append(curData, strings.TrimSpace(strings.TrimPrefix(line, "data:")))
			}
		}
		if err := scanner.Err(); err != nil && ctx.Err() == nil {
			sc.errCh <- err
		}
	}()

	t.Cleanup(func() {
		sc.Close()
	})

	return sc
}

func (c *sseClient) Close() {
	c.cancel()
	_ = c.body.Close()
}

func (c *sseClient) nextFrame(t *testing.T, timeout time.Duration) sseFrame {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case f, ok := <-c.frames:
		if !ok {
			select {
			case err := <-c.errCh:
				t.Fatalf("SSE stream closed unexpectedly with error: %v", err)
			default:
				t.Fatalf("SSE stream closed unexpectedly")
			}
		}
		return f
	case <-timer.C:
		t.Fatalf("timed out after %v waiting for SSE frame", timeout)
		return sseFrame{}
	}
}

func (c *sseClient) nextEvent(t *testing.T, timeout time.Duration) (sseFrame, model.Event) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		rem := time.Until(deadline)
		if rem <= 0 {
			t.Fatalf("timed out after %v waiting for non-comment SSE event", timeout)
		}
		f := c.nextFrame(t, rem)
		if f.Event == "" && f.Data == "" {
			continue
		}
		if f.Event != "" {
			t.Fatalf("expected a business event frame, got event: %s (%s)", f.Event, f.Data)
		}
		var ev model.Event
		if err := json.Unmarshal([]byte(f.Data), &ev); err != nil {
			t.Fatalf("unmarshal Event (%q): %v", f.Data, err)
		}
		return f, ev
	}
}

func newTestEnv(t *testing.T, epoch string, bCfg broker.Config, sCfg server.Config, opts ...hotwindow.Option) (*broker.Broker, *httptest.Server) {
	t.Helper()
	store := hotwindow.NewMemoryStorage(append([]hotwindow.Option{hotwindow.WithEpochSource(func() string { return epoch })}, opts...)...)
	brk := broker.New(store, bCfg)
	srv := httptest.NewServer(server.NewHandler(brk, sCfg))
	t.Cleanup(func() {
		_ = brk.Close()
		srv.Close()
	})
	return brk, srv
}

func doPostJSON(t *testing.T, url string, body any, wantStatus int, dst any) {
	t.Helper()
	var r io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal body: %v", err)
		}
		r = bytes.NewReader(raw)
	}
	resp, err := http.Post(url, "application/json", r)
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	rawResp, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read POST %s body: %v", url, err)
	}
	if resp.StatusCode != wantStatus {
		t.Fatalf("POST %s status=%d (want %d): %s", url, resp.StatusCode, wantStatus, strings.TrimSpace(string(rawResp)))
	}
	if dst != nil {
		if err := json.Unmarshal(rawResp, dst); err != nil {
			t.Fatalf("decode POST %s JSON (%s): %v", url, string(rawResp), err)
		}
	}
}

func doGet(t *testing.T, url string, wantStatus int, headers map[string]string) string {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatalf("NewRequest GET %s: %v", url, err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	rawResp, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read GET %s body: %v", url, err)
	}
	if resp.StatusCode != wantStatus {
		t.Fatalf("GET %s status=%d (want %d): %s", url, resp.StatusCode, wantStatus, strings.TrimSpace(string(rawResp)))
	}
	return string(rawResp)
}

func doGetJSON(t *testing.T, url string, wantStatus int, dst any) {
	t.Helper()
	raw := doGet(t, url, wantStatus, nil)
	if dst != nil {
		if err := json.Unmarshal([]byte(raw), dst); err != nil {
			t.Fatalf("decode GET %s JSON (%s): %v", url, raw, err)
		}
	}
}

func doPostRaw(t *testing.T, url, body string, wantStatus int) map[string]string {
	t.Helper()
	resp, err := http.Post(url, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	var out map[string]string
	_ = json.NewDecoder(resp.Body).Decode(&out)
	if resp.StatusCode != wantStatus {
		t.Fatalf("POST %s status=%d (want %d): %v", url, resp.StatusCode, wantStatus, out)
	}
	return out
}

func ev(eventType string, payload any) model.PublishRequest {
	req := model.PublishRequest{Type: eventType}
	if payload != nil {
		raw, _ := json.Marshal(payload)
		req.Payload = raw
	}
	return req
}

func textEv(s string) model.PublishRequest {
	return ev("assistant_delta", map[string]string{"text": s})
}

func payloadText(t *testing.T, e model.Event) string {
	t.Helper()
	var p struct {
		Text string `json:"text"`
	}
	if err := json.Unmarshal(e.Payload, &p); err != nil {
		t.Fatalf("unmarshal payload (%s): %v", e.Payload, err)
	}
	return p.Text
}

func TestMidStreamDisconnectAndReconnectWithLastEventID(t *testing.T) {
	_, srv := newTestEnv(t, "ep1234", broker.Config{}, server.Config{KeepaliveInterval: 5 * time.Second})
	base := srv.URL + "/v1/sessions/resume-sess"

	var res model.PublishResult
	doPostJSON(t, base+"/events", ev(model.TypeRunStarted, nil), http.StatusOK, &res)
	if res.Seq != 1 || res.Epoch != "ep1234" {
		t.Fatalf("unexpected publish result %+v", res)
	}
	doPostJSON(t, base+"/events", ev("user_message", map[string]string{"role": "user", "content": "hi"}), http.StatusOK, nil)

	c1 := openSSEStream(t, base+"/stream", nil)
	if c1.corsOrigin != "*" {
		t.Fatalf("expected CORS header *, got %q", c1.corsOrigin)
	}
	if f := c1.nextFrame(t, 2*time.Second); !strings.Contains(f.Comment, "connected epoch=ep1234") {
		t.Fatalf("expected connected comment, got %+v", f)
	}
	for seq := uint64(1); seq <= 2; seq++ {
		if f, e := c1.nextEvent(t, 2*time.Second); f.ID != fmt.Sprintf("ep1234:%d", seq) || e.Seq != seq {
			t.Fatalf("frame %d: %+v / %+v", seq, f, e)
		}
	}

	const total = 60
	chunks := make([]string, total)
	for i := range chunks {
		chunks[i] = fmt.Sprintf("[tok-%02d]", i+1)
	}
	for i := 0; i < 15; i++ {
		doPostJSON(t, base+"/events", textEv(chunks[i]), http.StatusOK, nil)
	}
	var text strings.Builder
	var lastID string
	for i := 0; i < 15; i++ {
		f, e := c1.nextEvent(t, 2*time.Second)
		if f.ID != fmt.Sprintf("ep1234:%d", e.Seq) || e.Seq != uint64(3+i) {
			t.Fatalf("every event frame must carry id <epoch>:<seq>: %+v / %+v", f, e)
		}
		text.WriteString(payloadText(t, e))
		lastID = f.ID
	}
	c1.Close()

	for i := 15; i < 38; i++ {
		doPostJSON(t, base+"/events", textEv(chunks[i]), http.StatusOK, nil)
	}
	c2 := openSSEStream(t, base+"/stream", map[string]string{"Last-Event-ID": lastID})
	for i := 38; i < total; i++ {
		doPostJSON(t, base+"/events", textEv(chunks[i]), http.StatusOK, nil)
	}
	doPostJSON(t, base+"/events", ev(model.TypeRunFinished, nil), http.StatusOK, nil)

	for seq := uint64(18); seq <= 63; seq++ {
		f, e := c2.nextEvent(t, 2*time.Second)
		if e.Seq != seq || f.ID != fmt.Sprintf("ep1234:%d", seq) {
			t.Fatalf("resumed stream: got seq %d (id %q), want %d", e.Seq, f.ID, seq)
		}
		if e.Type == "assistant_delta" {
			text.WriteString(payloadText(t, e))
		}
		if seq == 63 && e.Type != model.TypeRunFinished {
			t.Fatalf("last event must be run_finished, got %s", e.Type)
		}
	}
	if text.String() != strings.Join(chunks, "") {
		t.Fatalf("reconstructed text mismatch:\n got %q\nwant %q", text.String(), strings.Join(chunks, ""))
	}

	q := openSSEStream(t, base+"/stream?after_seq=ep1234:60", nil)
	if _, e := q.nextEvent(t, 2*time.Second); e.Seq != 61 {
		t.Fatalf("?after_seq=ep1234:60 must resume at 61, got %d", e.Seq)
	}
}

func TestSSEKeepaliveHeartbeat(t *testing.T) {
	_, srv := newTestEnv(t, "hb0001", broker.Config{}, server.Config{KeepaliveInterval: 30 * time.Millisecond})

	sc := openSSEStream(t, srv.URL+"/v1/sessions/idle-hb/stream", nil)
	if first := sc.nextFrame(t, time.Second); !strings.Contains(first.Comment, "connected epoch=hb0001") {
		t.Fatalf("expected connected comment, got %+v", first)
	}
	keepalives := 0
	deadline := time.Now().Add(500 * time.Millisecond)
	for keepalives < 2 {
		rem := time.Until(deadline)
		if rem <= 0 {
			t.Fatalf("expected at least 2 keepalive frames, got %d", keepalives)
		}
		if f := sc.nextFrame(t, rem); f.Comment == "keepalive" {
			keepalives++
		}
	}
}

func TestActiveRunQuotaAnswers413(t *testing.T) {
	_, srv := newTestEnv(t, "quota", broker.Config{}, server.Config{}, hotwindow.WithRetention(hotwindow.Retention{MaxActiveRunBytes: 2048}))
	events := srv.URL + "/v1/sessions/q/events"

	doPostJSON(t, events, ev(model.TypeRunStarted, nil), http.StatusOK, nil)
	big := `{"type":"assistant_delta","payload":"` + strings.Repeat("y", 900) + `"}`
	doPostRaw(t, events, big, http.StatusOK)
	doPostRaw(t, events, big, http.StatusOK)
	if out := doPostRaw(t, events, big, http.StatusRequestEntityTooLarge); out["code"] != "active_run_quota_exceeded" {
		t.Fatalf("active run quota: %v", out)
	}

	doPostJSON(t, events, ev(model.TypeRunFinished, nil), http.StatusOK, nil)
}

func TestErrorStatusMappingAndRESTEndpoints(t *testing.T) {
	_, srv := newTestEnv(t, "err999", broker.Config{InstanceID: "inst-err999", MaxEventBytes: 1024}, server.Config{})
	api := srv.URL + "/v1/sessions"

	var health map[string]string
	doGetJSON(t, srv.URL+"/healthz", http.StatusOK, &health)
	if health["status"] != "ok" || health["instance_id"] != "inst-err999" {
		t.Fatalf("unexpected /healthz: %+v", health)
	}
	if raw := doGet(t, api, http.StatusOK, nil); strings.TrimSpace(raw) != "[]" {
		t.Fatalf("expected [], got %s", raw)
	}
	var notFound map[string]string
	doGetJSON(t, api+"/does-not-exist", http.StatusNotFound, &notFound)
	if notFound["code"] != "not_found" {
		t.Fatalf("404 body: %+v", notFound)
	}
	var created model.SessionMeta
	doPostJSON(t, api, nil, http.StatusCreated, &created)
	if created.SessionID == "" || created.Epoch != "err999" || created.State != model.StateIdle {
		t.Fatalf("created session: %+v", created)
	}

	events := api + "/s-err/events"
	codes := []struct {
		name   string
		body   string
		status int
		code   string
	}{
		{"missing type", `{"payload":{}}`, http.StatusBadRequest, "invalid_request"},
		{"malformed JSON", `{"type":"x","payload":{`, http.StatusBadRequest, "invalid_request"},
		{"trailing garbage", `{"type":"x"} garbage`, http.StatusBadRequest, "invalid_request"},
		{"unknown run_policy", `{"type":"run_started","run_id":"r","run_policy":"preempt"}`, http.StatusBadRequest, "invalid_request"},
		{"payload over MaxEventBytes", `{"type":"x","payload":"` + strings.Repeat("x", 2000) + `"}`, http.StatusRequestEntityTooLarge, "event_too_large"},
		{"body over the request limit", `{"type":"x","payload":"` + strings.Repeat("x", 40000) + `"}`, http.StatusRequestEntityTooLarge, "event_too_large"},
	}
	for _, tc := range codes {
		if out := doPostRaw(t, events, tc.body, tc.status); out["code"] != tc.code {
			t.Fatalf("%s: code %q, want %q (%v)", tc.name, out["code"], tc.code, out)
		}
	}

	_ = doGet(t, api+"/s-err/stream", http.StatusBadRequest, map[string]string{"Last-Event-ID": "not-a-valid-cursor"})
}

func TestCommandEndpointsAndResumableCommandStream(t *testing.T) {
	_, srv := newTestEnv(t, "epcmd", broker.Config{}, server.Config{KeepaliveInterval: 5 * time.Second})
	base := srv.URL + "/v1/sessions/ctl"

	conflicts := []struct {
		path, body, code string
	}{
		{"/commands", `{"type":"cancel"}`, "no_active_run"},
		{"/events", `{"type":"run_started","run_id":"run_a"}`, ""},
		{"/events", `{"type":"run_started","run_id":"run_b"}`, "active_run_exists"},
		{"/events", `{"type":"assistant_delta","run_id":"run_b"}`, "run_mismatch"},
		{"/commands", `{"type":"steer","run_id":"run_b"}`, "run_mismatch"},
	}
	for _, tc := range conflicts {
		status := http.StatusConflict
		if tc.code == "" {
			status = http.StatusOK
		}
		if out := doPostRaw(t, base+tc.path, tc.body, status); out["code"] != tc.code {
			t.Fatalf("POST %s %s: code %q, want %q", tc.path, tc.body, out["code"], tc.code)
		}
	}
	if out := doPostRaw(t, base+"/commands", `{"payload":{}}`, http.StatusBadRequest); out["code"] != "invalid_request" {
		t.Fatalf("a command without type: %v", out)
	}
	doPostRaw(t, base+"/commands", `{"type":"steer","payload":{"text":"focus"}}`, http.StatusOK)
	doPostRaw(t, base+"/commands", `{"type":"cancel","run_id":"run_a"}`, http.StatusOK)

	c1 := openSSEStream(t, base+"/commands/stream", nil)
	if f := c1.nextFrame(t, 2*time.Second); !strings.Contains(f.Comment, "connected epoch=epcmd") {
		t.Fatalf("expected connected comment, got %+v", f)
	}
	if f, cmd := c1.nextEvent(t, 2*time.Second); f.ID != "epcmd:1" || cmd.Type != model.TypeSteer || cmd.RunID != "run_a" {
		t.Fatalf("first command frame: %+v / %+v", f, cmd)
	}
	c1.Close()

	c2 := openSSEStream(t, base+"/commands/stream", map[string]string{"Last-Event-ID": "epcmd:1"})
	if f, cmd := c2.nextEvent(t, 2*time.Second); f.ID != "epcmd:2" || cmd.Type != model.TypeCancel {
		t.Fatalf("resumed command frame: %+v / %+v", f, cmd)
	}
	var snap model.SessionSnapshot
	doGetJSON(t, base, http.StatusOK, &snap)
	if snap.Meta.ActiveRunID != "run_a" || snap.Meta.LatestSeq != 1 || snap.Meta.CommandLatestSeq != 2 {
		t.Fatalf("session meta: %+v", snap.Meta)
	}
}

func TestApprovalAndHeartbeatEndpoints(t *testing.T) {
	_, srv := newTestEnv(t, "epgate", broker.Config{LeaseTTL: 15 * time.Second}, server.Config{KeepaliveInterval: 5 * time.Second})
	base := srv.URL + "/v1/sessions/gate"

	calls := []struct {
		path, body string
		status     int
		code       string
	}{
		{"/heartbeat", `{"run_id":"run_a"}`, http.StatusConflict, "no_active_run"},
		{"/events", `{"type":"run_started","run_id":"run_a"}`, http.StatusOK, ""},
		{"/events", `{"type":"approval_requested","run_id":"run_a"}`, http.StatusBadRequest, "invalid_request"},
		{"/events", `{"type":"approval_requested","run_id":"run_a","interrupt_id":"call_1","payload":{"name":"search"}}`, http.StatusOK, ""},
		{"/commands", `{"type":"approval_resolved","payload":{}}`, http.StatusBadRequest, "invalid_request"},
		{"/heartbeat", `{"lease_ttl_ms":1000}`, http.StatusBadRequest, "invalid_request"},
		{"/heartbeat", `{"run_id":"run_a","lease_ttl_ms":-1}`, http.StatusBadRequest, "invalid_request"},
		{"/heartbeat", `{"run_id":"run_b"}`, http.StatusConflict, "run_mismatch"},
	}
	for _, tc := range calls {
		if out := doPostRaw(t, base+tc.path, tc.body, tc.status); out["code"] != tc.code {
			t.Fatalf("POST %s %s: code %q, want %q", tc.path, tc.body, out["code"], tc.code)
		}
	}
	var lease model.Lease
	doPostJSON(t, base+"/heartbeat", model.HeartbeatRequest{RunID: "run_a"}, http.StatusOK, &lease)
	if lease.TTLMs != 15000 || time.Until(lease.ExpiresAt) <= 0 {
		t.Fatalf("heartbeat must answer the lease with the server default TTL: %+v", lease)
	}
	sc := openSSEStream(t, base+"/stream?after_seq=epgate:1", nil)
	if f, e := sc.nextEvent(t, 2*time.Second); f.ID != "epgate:2" || e.Type != model.TypeApprovalRequested || e.InterruptID != "call_1" {
		t.Fatalf("the approval_requested frame must carry interrupt_id: %+v / %+v", f, e)
	}
	var snap model.SessionSnapshot
	doGetJSON(t, base, http.StatusOK, &snap)
	if m := snap.Meta; m.State != model.StateWaitingApproval || !slices.Equal(m.PendingInterruptIDs, []string{"call_1"}) || m.Lease == nil || m.Lease.TTLMs != 15000 {
		t.Fatalf("session meta while waiting: %+v", m)
	}

	tabA := model.PublishRequest{Type: model.TypeApprovalResolved, RunID: "run_a", InterruptID: "call_1", Payload: json.RawMessage(`{"decision":"approve"}`), IdempotencyKey: "tab-a"}
	tabB := tabA
	tabB.Payload, tabB.IdempotencyKey = json.RawMessage(`{"decision":"deny"}`), "tab-b"
	var first, retry model.PublishResult
	var conflict map[string]string
	doPostJSON(t, base+"/commands", tabA, http.StatusOK, &first)
	doPostJSON(t, base+"/commands", tabB, http.StatusConflict, &conflict)
	doPostJSON(t, base+"/commands", tabA, http.StatusOK, &retry)
	if conflict["code"] != "approval_not_pending" || !retry.Deduplicated || retry.Seq != first.Seq {
		t.Fatalf("a second tab must get 409 while a retry is deduplicated: conflict=%v first=%+v retry=%+v", conflict, first, retry)
	}
	var resolved model.SessionSnapshot
	doGetJSON(t, base, http.StatusOK, &resolved)
	if resolved.Meta.State != model.StateRunning || len(resolved.Meta.PendingInterruptIDs) != 0 {
		t.Fatalf("the resolved gate must return the run to running: %+v", resolved.Meta)
	}
}

type refusalSignal struct {
	*hotwindow.MemoryStorage
	refused chan string
}

func (s *refusalSignal) Append(ctx context.Context, id string, e model.Entry) (model.PublishResult, []model.Event, model.SessionMeta, error) {
	res, evs, meta, err := s.MemoryStorage.Append(ctx, id, e)
	if errors.Is(err, hotwindow.ErrActiveRunExists) {
		select {
		case s.refused <- e.RunID:
		default:
		}
	}
	return res, evs, meta, err
}

func waitFor[T comparable](t *testing.T, ch <-chan T, want T) {
	t.Helper()
	timeout := time.After(2 * time.Second)
	for {
		select {
		case got := <-ch:
			if got == want {
				return
			}
		case <-timeout:
			t.Fatalf("timed out waiting for %v", want)
		}
	}
}

type postReply struct {
	status int
	body   string
	err    error
}

func postAsync(url, body string) <-chan postReply {
	ch := make(chan postReply, 1)
	go func() {
		resp, err := http.Post(url, "application/json", strings.NewReader(body))
		if err != nil {
			ch <- postReply{err: err}
			return
		}
		defer func() {
			_ = resp.Body.Close()
		}()
		raw, err := io.ReadAll(resp.Body)
		ch <- postReply{status: resp.StatusCode, body: string(raw), err: err}
	}()
	return ch
}

func awaitReply(t *testing.T, ch <-chan postReply, status int, dst any) {
	t.Helper()
	select {
	case r := <-ch:
		if r.err != nil || r.status != status {
			t.Fatalf("reply %d (want %d): %s err=%v", r.status, status, r.body, r.err)
		}
		if err := json.Unmarshal([]byte(r.body), dst); err != nil {
			t.Fatalf("decode reply %q: %v", r.body, err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("no reply within 2s")
	}
}

func TestRunPoliciesOverHTTPAndEnqueuedClientDisconnect(t *testing.T) {
	store := &refusalSignal{MemoryStorage: hotwindow.NewMemoryStorage(), refused: make(chan string, 16)}
	brk := broker.New(store, broker.Config{})
	closed := make(chan string, 16)
	srv := httptest.NewUnstartedServer(server.NewHandler(brk, server.Config{}))
	srv.Config.ConnState = func(c net.Conn, s http.ConnState) {
		if s == http.StateClosed {
			select {
			case closed <- c.RemoteAddr().String():
			default:
			}
		}
	}
	srv.Start()
	t.Cleanup(func() {
		_ = brk.Close()
		srv.Close()
	})
	legacy, base := srv.URL+"/v1/sessions/legacy", srv.URL+"/v1/sessions/queue"

	doPostRaw(t, legacy+"/events", `{"type":"run_started"}`, http.StatusOK)
	if out := doPostRaw(t, legacy+"/events", `{"type":"run_started","run_id":"run_x","run_policy":"interrupt"}`, http.StatusConflict); out["code"] != "run_not_interruptible" {
		t.Fatalf("interrupting an unfenced run: %v", out)
	}
	if out := doPostRaw(t, legacy+"/commands", `{"type":"cancel","run_policy":"reject"}`, http.StatusBadRequest); out["code"] != "invalid_request" {
		t.Fatalf("a command with run_policy: %v", out)
	}

	doPostRaw(t, base+"/events", `{"type":"run_started","run_id":"run_a"}`, http.StatusOK)
	conn, err := net.Dial("tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	body := `{"type":"run_started","run_id":"run_b","run_policy":"enqueue"}`
	if _, err := fmt.Fprintf(conn, "POST /v1/sessions/queue/events HTTP/1.1\r\nHost: seamline\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n%x\r\n%s\r\n", len(body), body); err != nil {
		t.Fatalf("write request: %v", err)
	}
	// The last chunk arrives on its own: a decoder that stops at the end of the JSON value never reads it, so the hang-up would go unnoticed.
	time.Sleep(50 * time.Millisecond)
	if _, err := io.WriteString(conn, "0\r\n\r\n"); err != nil {
		t.Fatalf("write last chunk: %v", err)
	}
	waitFor(t, store.refused, "run_b")
	_ = conn.Close()
	waitFor(t, closed, conn.LocalAddr().String())

	enqueueC := `{"type":"run_started","run_id":"run_c","run_policy":"enqueue","idempotency_key":"run_c:1"}`
	stale := postAsync(base+"/events", enqueueC)
	waitFor(t, store.refused, "run_c")
	retry := postAsync(base+"/events", enqueueC)
	var superseded map[string]string
	awaitReply(t, stale, http.StatusConflict, &superseded)
	if superseded["code"] != "active_run_exists" {
		t.Fatalf("a superseded attempt still connected must get a 409 body: %v", superseded)
	}
	doPostRaw(t, base+"/events", `{"type":"run_finished","run_id":"run_a"}`, http.StatusOK)
	var started model.PublishResult
	awaitReply(t, retry, http.StatusOK, &started)
	if started.Seq != 3 {
		t.Fatalf("the retry must start in the inherited slot right after the run end: %+v", started)
	}
	var snap model.SessionSnapshot
	doGetJSON(t, base, http.StatusOK, &snap)
	if snap.Meta.ActiveRunID != "run_c" || snap.Meta.ActiveRunStartSeq != 3 {
		t.Fatalf("the disconnected client's run must never start: %+v", snap.Meta)
	}
}

type stallResponseWriter struct {
	header      http.Header
	status      int
	connectedCh chan struct{}
	unblockCh   chan struct{}
	buf         bytes.Buffer
}

func (w *stallResponseWriter) Header() http.Header {
	return w.header
}

func (w *stallResponseWriter) WriteHeader(statusCode int) {
	w.status = statusCode
}

func (w *stallResponseWriter) Write(p []byte) (int, error) {
	return w.buf.Write(p)
}

func (w *stallResponseWriter) Flush() {
	select {
	case <-w.connectedCh:
	default:
		close(w.connectedCh)
		<-w.unblockCh
	}
}

func TestSlowSubscriberEmitsSSEErrorFrame(t *testing.T) {
	brk := broker.New(hotwindow.NewMemoryStorage(), broker.Config{SubscriberBufferSize: 2})
	defer func() {
		_ = brk.Close()
	}()
	h := server.NewHandler(brk, server.Config{KeepaliveInterval: 10 * time.Second})

	rw := &stallResponseWriter{header: make(http.Header), connectedCh: make(chan struct{}), unblockCh: make(chan struct{})}
	req := httptest.NewRequest(http.MethodGet, "/v1/sessions/slow-sess/stream", nil)
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.ServeHTTP(rw, req)
	}()
	<-rw.connectedCh

	for i := 1; i <= 12; i++ {
		if _, err := brk.Publish(context.Background(), "slow-sess", textEv(fmt.Sprintf("chunk-%d ", i))); err != nil {
			t.Fatalf("Publish %d: %v", i, err)
		}
	}
	close(rw.unblockCh)
	<-done

	wire := rw.buf.String()
	if rw.status != http.StatusOK || !strings.Contains(wire, "event: stream_error\ndata: {\"error\":\"slow_subscriber\"}\n\n") {
		t.Fatalf("expected slow_subscriber stream_error frame (status %d), got:\n%s", rw.status, wire)
	}
	if strings.Contains(wire, "event: error\n") {
		t.Fatalf("must not emit a colliding event: error frame:\n%s", wire)
	}
}

func TestCursorResetFrameOnEpochMismatch(t *testing.T) {
	_, srv := newTestEnv(t, "newepoch", broker.Config{}, server.Config{KeepaliveInterval: 5 * time.Second})
	doPostJSON(t, srv.URL+"/v1/sessions/ep-sess/events", ev("user_message", map[string]string{"content": "kept"}), http.StatusOK, nil)

	sc := openSSEStream(t, srv.URL+"/v1/sessions/ep-sess/stream?after_seq=old_stale_epoch:99", nil)
	if f := sc.nextFrame(t, 2*time.Second); !strings.Contains(f.Comment, "connected epoch=newepoch") {
		t.Fatalf("expected connected comment with the session epoch, got %+v", f)
	}
	reset := sc.nextFrame(t, 2*time.Second)
	if reset.Event != "cursor_reset" || reset.ID != "" {
		t.Fatalf("expected cursor_reset frame without id, got %+v", reset)
	}
	var got model.CursorReset
	if err := json.Unmarshal([]byte(reset.Data), &got); err != nil {
		t.Fatalf("decode cursor_reset data %q: %v", reset.Data, err)
	}
	want := model.CursorReset{Reason: model.ResetEpochMismatch, RequestedEpoch: "old_stale_epoch", RequestedSeq: 99, CurrentEpoch: "newepoch", EarliestSeq: 1, LatestSeq: 1}
	if got != want {
		t.Fatalf("cursor_reset data = %+v, want %+v", got, want)
	}
	if f, e := sc.nextEvent(t, 2*time.Second); f.ID != "newepoch:1" || e.Seq != 1 {
		t.Fatalf("expected event newepoch:1 after the reset, got %+v / %+v", f, e)
	}
}

type gappyStore struct {
	*hotwindow.MemoryStorage
	dropSeq uint64
}

func (g *gappyStore) ReadAfter(ctx context.Context, id string, after uint64) ([]model.Event, model.SessionMeta, error) {
	events, meta, err := g.MemoryStorage.ReadAfter(ctx, id, after)
	return slices.DeleteFunc(events, func(e model.Event) bool { return e.Seq == g.dropSeq }), meta, err
}

func readStreamUntilClosed(t *testing.T, url string, afterConnect func()) string {
	t.Helper()
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()
	br := bufio.NewReader(resp.Body)
	if line, err := br.ReadString('\n'); err != nil || !strings.HasPrefix(line, ": connected epoch=") {
		t.Fatalf("expected connected comment, got %q (%v)", line, err)
	}
	afterConnect()
	rest, err := io.ReadAll(br)
	if err != nil {
		t.Fatalf("stream must end on its own: %v", err)
	}
	return string(rest)
}

func TestTerminalStreamFrames(t *testing.T) {
	t.Run("insufficient_state", func(t *testing.T) {
		brk := broker.New(&gappyStore{MemoryStorage: hotwindow.NewMemoryStorage(), dropSeq: 2}, broker.Config{})
		srv := httptest.NewServer(server.NewHandler(brk, server.Config{}))
		t.Cleanup(func() {
			_ = brk.Close()
			srv.Close()
		})
		base := srv.URL + "/v1/sessions/gap"
		for i := 1; i <= 3; i++ {
			doPostJSON(t, base+"/events", textEv(fmt.Sprint(i)), http.StatusOK, nil)
		}

		wire := readStreamUntilClosed(t, base+"/stream", func() {})
		if !strings.HasSuffix(wire, "event: stream_error\ndata: {\"error\":\"insufficient_state\"}\n\n") {
			t.Fatalf("a replay gap must end the stream with insufficient_state:\n%s", wire)
		}
		if strings.Contains(wire, `"seq":3`) {
			t.Fatalf("events after the gap must not be sent:\n%s", wire)
		}
	})

	t.Run("broker closed", func(t *testing.T) {
		brk, srv := newTestEnv(t, "closing", broker.Config{}, server.Config{KeepaliveInterval: 5 * time.Second})
		wire := readStreamUntilClosed(t, srv.URL+"/v1/sessions/closing/stream", func() { _ = brk.Close() })
		if strings.Contains(wire, "stream_error") {
			t.Fatalf("a broker shutdown must end the stream without stream_error:\n%s", wire)
		}
	})
}

func TestCORSPreflightAndErrorResponses(t *testing.T) {
	_, srv := newTestEnv(t, "cors01", broker.Config{}, server.Config{})

	req, err := http.NewRequest(http.MethodOptions, srv.URL+"/v1/sessions/s/events", nil)
	if err != nil {
		t.Fatalf("NewRequest OPTIONS: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("OPTIONS: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent || resp.Header.Get("Access-Control-Allow-Origin") != "*" ||
		!strings.Contains(resp.Header.Get("Access-Control-Allow-Headers"), "Last-Event-ID") {
		t.Fatalf("OPTIONS response: status=%d headers=%v", resp.StatusCode, resp.Header)
	}

	errResp, err := http.Get(srv.URL + "/v1/sessions/missing")
	if err != nil {
		t.Fatalf("GET missing: %v", err)
	}
	_ = errResp.Body.Close()
	if errResp.StatusCode != http.StatusNotFound || errResp.Header.Get("Access-Control-Allow-Origin") != "*" {
		t.Fatalf("404 response must carry CORS header: status=%d headers=%v", errResp.StatusCode, errResp.Header)
	}
}

type canceledErrStore struct {
	*hotwindow.MemoryStorage
}

func (s *canceledErrStore) Append(_ context.Context, _ string, _ model.Entry) (model.PublishResult, []model.Event, model.SessionMeta, error) {
	return model.PublishResult{}, nil, model.SessionMeta{}, fmt.Errorf("upstream aborted: %w", context.Canceled)
}

func TestWrappedContextCanceledWritesErrorStatus(t *testing.T) {
	brk := broker.New(&canceledErrStore{MemoryStorage: hotwindow.NewMemoryStorage()}, broker.Config{})
	srv := httptest.NewServer(server.NewHandler(brk, server.Config{}))
	t.Cleanup(func() {
		_ = brk.Close()
		srv.Close()
	})
	out := doPostRaw(t, srv.URL+"/v1/sessions/c/events", `{"type":"msg"}`, http.StatusInternalServerError)
	if out["code"] != "internal_error" {
		t.Fatalf("wrapped context.Canceled with live client must answer 500 internal_error, not empty 200: %v", out)
	}
}
