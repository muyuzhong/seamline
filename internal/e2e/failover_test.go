package e2e

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/muyuzhong/seamline/internal/model"
)

type (
	tally struct {
		Trials, Acked, Lost, Rotated, ReusedSessions, SilentForks, StuckAhead, Behind, ExplicitResets, Resolved, DoubleApprovals int
		Promotion, Recovery                                                                                                      time.Duration
	}
	ack struct {
		epoch   string
		seq     uint64
		content string
	}
	session struct {
		id     string
		acked  []ack
		gates  []string
		mu     sync.Mutex
		frames []frame
	}
)

var writeClient = &http.Client{Timeout: 5 * time.Second}

func TestFailoverExperiment(t *testing.T) {
	server := os.Getenv("SEAMLINE_FAILOVER_SERVER")
	if server == "" {
		t.Skip("set SEAMLINE_FAILOVER_SERVER=/usr/bin/valkey-server to run the failover experiment")
	}
	for _, mode := range []struct {
		name   string
		trials int
	}{{"kill", 20}, {"lagged", 10}, {"planned", 1}} {
		var sum tally
		for i := range mode.trials {
			t.Run(fmt.Sprint(mode.name, "-", i), func(t *testing.T) { sum.add(failoverTrial(t, server, mode.name)) })
		}
		t.Logf("%s: %+v", mode.name, sum)
	}
}

func (a *tally) add(b tally) {
	a.Trials++
	a.Acked += b.Acked
	a.Lost += b.Lost
	a.Rotated += b.Rotated
	a.ReusedSessions += b.ReusedSessions
	a.SilentForks += b.SilentForks
	a.StuckAhead += b.StuckAhead
	a.Behind += b.Behind
	a.ExplicitResets += b.ExplicitResets
	a.Resolved += b.Resolved
	a.DoubleApprovals += b.DoubleApprovals
	a.Promotion = max(a.Promotion, b.Promotion)
	a.Recovery = max(a.Recovery, b.Recovery)
}

func failoverTrial(t *testing.T, server, mode string) tally {
	addrs, procs := startCluster(t, server)
	victim, heir := primaryWithReplica(t, addrs)
	nodes := nodesAt(t, "redis://"+addrs[0]+"?addr="+addrs[1]+"&addr="+addrs[2], true, 3, nil)
	writeCtx, stopWrites := context.WithCancel(context.Background())
	readCtx, stopReads := context.WithCancel(context.Background())
	defer stopReads()
	var writers, readers sync.WaitGroup
	sessions := make([]*session, 100)
	for i := range sessions {
		s := &session{id: fmt.Sprintf("s%03d", i)}
		sessions[i] = s
		if !until(10*time.Second, func() bool {
			return s.publish(nodes[i%3].url+s.id+"/events", `{"type":"run_started","run_id":"r"}`, model.Event{})
		}) {
			t.Fatalf("%s: run_started not accepted within 10s of cluster start", s.id)
		}
		readers.Add(1)
		go func() { defer readers.Done(); s.follow(readCtx, nodes[(i+1)%3].url+s.id+"/stream") }()
		writers.Add(1)
		go func() { defer writers.Done(); s.write(writeCtx, nodes) }()
	}
	time.Sleep(time.Second)
	start, survivors := time.Now(), addrs
	switch mode {
	case "planned":
		if _, err := command(addrs[heir], "CLUSTER", "FAILOVER"); err != nil {
			t.Fatalf("CLUSTER FAILOVER: %v", err)
		}
	case "lagged":
		// a replica that stops reading leaves acknowledged writes in the primary's output buffer
		go func() { _, _ = command(addrs[heir], "DEBUG", "SLEEP", "0.9") }()
		time.Sleep(600 * time.Millisecond)
		fallthrough
	default:
		_ = procs[victim].Process.Kill()
		survivors = slices.Delete(slices.Clone(addrs), victim, victim+1)
	}
	if !until(30*time.Second, func() bool { return isPrimary(addrs[heir]) && clusterOK(survivors) }) {
		t.Fatal("no promotion within 30s")
	}
	res := tally{Promotion: time.Since(start)}
	if !until(60*time.Second, func() bool { return readable(nodes, sessions) }) {
		t.Fatal("sessions not readable through every instance within 60s")
	}
	res.Recovery = time.Since(start)
	time.Sleep(time.Second)
	stopWrites()
	writers.Wait()
	for _, s := range sessions {
		s.settle(t, nodes[0], &res)
	}
	stopReads()
	readers.Wait()
	t.Logf("%+v", res)
	return res
}

func startCluster(t *testing.T, server string) ([]string, []*exec.Cmd) {
	t.Helper()
	dir := t.TempDir()
	addrs, procs := make([]string, 6), make([]*exec.Cmd, 6)
	for i := range addrs {
		port := fmt.Sprint(7301 + i)
		addrs[i] = "127.0.0.1:" + port
		procs[i] = exec.Command(server, "--port", port, "--bind", "127.0.0.1", "--cluster-enabled", "yes",
			"--cluster-config-file", "nodes-"+port+".conf", "--cluster-node-timeout", "1000",
			"--save", "", "--appendonly", "no", "--maxmemory-policy", "noeviction", "--enable-debug-command", "local", "--dir", dir)
		if err := procs[i].Start(); err != nil {
			t.Fatalf("start %s: %v", server, err)
		}
		p := procs[i]
		t.Cleanup(func() { _ = p.Process.Kill(); _ = p.Wait() })
	}
	if !until(10*time.Second, func() bool { return ping(addrs) }) {
		t.Fatal("cluster nodes did not start within 10s")
	}
	args := append(append([]string{"--cluster", "create"}, addrs...), "--cluster-replicas", "1", "--cluster-yes")
	if out, err := exec.Command(strings.Replace(server, "-server", "-cli", 1), args...).CombinedOutput(); err != nil {
		t.Fatalf("cluster create: %v\n%s", err, out)
	}
	if !until(30*time.Second, func() bool { return clusterOK(addrs) }) {
		t.Fatal("cluster not ready within 30s")
	}
	return addrs, procs
}

func readable(nodes []*node, sessions []*session) bool {
	for _, n := range nodes {
		for _, s := range sessions {
			resp, err := http.Get(n.url + s.id)
			if err != nil {
				return false
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				return false
			}
		}
	}
	return true
}

func ping(addrs []string) bool {
	for _, a := range addrs {
		if _, err := command(a, "PING"); err != nil {
			return false
		}
	}
	return true
}

func clusterOK(addrs []string) bool {
	for _, a := range addrs {
		info, err := command(a, "CLUSTER", "INFO")
		if err != nil || !strings.Contains(info, "cluster_state:ok") {
			return false
		}
		repl, err := command(a, "INFO", "replication")
		if err != nil || strings.Contains(repl, "role:slave") && !strings.Contains(repl, "master_link_status:up") {
			return false
		}
	}
	return true
}

func isPrimary(addr string) bool {
	repl, err := command(addr, "INFO", "replication")
	return err == nil && strings.Contains(repl, "role:master")
}

func primaryWithReplica(t *testing.T, addrs []string) (int, int) {
	t.Helper()
	out, err := command(addrs[0], "CLUSTER", "NODES")
	if err != nil {
		t.Fatalf("CLUSTER NODES: %v", err)
	}
	var rows [][]string
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		rows = append(rows, strings.Fields(line))
	}
	for _, p := range rows {
		for _, r := range rows {
			if r[3] == p[0] {
				addr := func(f []string) int { a, _, _ := strings.Cut(f[1], "@"); return slices.Index(addrs, a) }
				return addr(p), addr(r)
			}
		}
	}
	t.Fatalf("no replicated primary in\n%s", out)
	return 0, 0
}

func content(ev model.Event) string {
	return fmt.Sprint(ev.Type, " ", ev.RunID, " ", ev.InterruptID, " ", string(ev.Payload))
}

func (s *session) publish(url, body string, ev model.Event) bool {
	resp, err := writeClient.Post(url, "application/json", strings.NewReader(body))
	if err != nil {
		return false
	}
	defer func() { _ = resp.Body.Close() }()
	var r model.PublishResult
	if resp.StatusCode/100 != 2 || json.NewDecoder(resp.Body).Decode(&r) != nil {
		return false
	}
	if ev.Type != "" {
		s.acked = append(s.acked, ack{r.Epoch, r.Seq, content(ev)})
	}
	return true
}

func (s *session) write(ctx context.Context, nodes []*node) {
	for k := 1; ctx.Err() == nil; k++ {
		url := nodes[k%len(nodes)].url + s.id
		ok := false
		if gate := fmt.Sprint("g", k); k%20 == 0 {
			ok = s.publish(url+"/events", `{"type":"approval_requested","run_id":"r","interrupt_id":"`+gate+`"}`,
				model.Event{Type: model.TypeApprovalRequested, RunID: "r", InterruptID: gate}) &&
				s.publish(url+"/commands", `{"type":"approval_resolved","interrupt_id":"`+gate+`"}`, model.Event{})
			if ok {
				s.gates = append(s.gates, gate)
			}
		} else {
			payload := fmt.Sprintf(`{"k":%d}`, k)
			ok = s.publish(url+"/events", `{"type":"delta","run_id":"r","payload":`+payload+`}`,
				model.Event{Type: "delta", RunID: "r", Payload: json.RawMessage(payload)})
		}
		if !ok {
			time.Sleep(20 * time.Millisecond)
		}
	}
}

func (s *session) follow(ctx context.Context, url string) {
	last := ""
	for ctx.Err() == nil {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if last != "" {
			req.Header.Set("Last-Event-ID", last)
		}
		if resp, err := http.DefaultClient.Do(req); err == nil {
			scan(resp.Body, func(f frame) {
				s.mu.Lock()
				defer s.mu.Unlock()
				s.frames = append(s.frames, f)
				last = cmp.Or(f.id, last)
			})
			_ = resp.Body.Close()
		}
		select {
		case <-ctx.Done():
		case <-time.After(3 * time.Second): // the browser EventSource default reconnection delay
		}
	}
}

func (s *session) settle(t *testing.T, n *node, res *tally) {
	m := meta(t, n.url+s.id)
	sub := subscribe(t, n.url+s.id+"/stream", "")
	log := map[uint64]string{}
	for range m.LatestSeq - m.EarliestSeq + 1 {
		_, ev := sub.next(t)
		log[ev.Seq] = content(ev)
	}
	reused, rotated := false, false
	for _, a := range s.acked {
		res.Acked++
		rotated = rotated || a.epoch != m.Epoch
		if got, ok := log[a.seq]; got != a.content {
			res.Lost++
			reused = reused || a.epoch == m.Epoch && ok
		}
	}
	if reused {
		res.ReusedSessions++
	}
	if rotated {
		res.Rotated++
	}
	tail := m.Epoch + ":" + fmt.Sprint(m.LatestSeq)
	until(10*time.Second, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return len(s.frames) > 0 && s.frames[len(s.frames)-1].id == tail
	})
	s.mu.Lock()
	seg := s.frames
	for i, f := range s.frames {
		if f.event != "" {
			seg = s.frames[i+1:]
			res.ExplicitResets++
		}
	}
	hi, forked := diverged(seg, log, m.Epoch)
	s.mu.Unlock()
	switch {
	case forked || hi > m.LatestSeq:
		res.SilentForks++
		if hi > m.LatestSeq {
			res.StuckAhead++
		}
	case hi < m.LatestSeq:
		res.Behind++
	}
	for _, g := range s.gates {
		res.Resolved++
		if status, _, _ := send(n.url+s.id+"/commands", `{"type":"approval_resolved","interrupt_id":"`+g+`"}`); status/100 == 2 {
			res.DoubleApprovals++
		}
	}
}

func diverged(seg []frame, log map[uint64]string, epoch string) (hi uint64, forked bool) {
	for _, f := range seg {
		var ev model.Event
		_ = json.Unmarshal([]byte(f.data), &ev)
		forked = forked || ev.Epoch != epoch || log[ev.Seq] != content(ev) || hi > 0 && ev.Seq != hi+1
		hi = ev.Seq
	}
	return hi, forked
}
