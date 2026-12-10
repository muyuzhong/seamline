package e2e

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/muyuzhong/seamline/internal/hotwindow"
	"github.com/muyuzhong/seamline/internal/model"
)

type quiet struct {
	hotwindow.Storage
	reads *atomic.Int64
}

func (q quiet) Read(ctx context.Context, id string, isCmd bool, after uint64, limit int, buf []model.RawEvent) (model.Window, []model.RawEvent, <-chan struct{}, error) {
	q.reads.Add(1)
	return q.Storage.Read(ctx, id, isCmd, after, limit, buf)
}

func (quiet) SealExpiredRuns(context.Context, time.Duration) error { return nil }
func (quiet) Sweep(context.Context) error                          { return nil }

func command(addr string, args ...string) (string, error) {
	c, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		return "", err
	}
	defer func() { _ = c.Close() }()
	_ = c.SetDeadline(time.Now().Add(10 * time.Second))
	var w bytes.Buffer
	fmt.Fprintf(&w, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(&w, "$%d\r\n%s\r\n", len(a), a)
	}
	if _, err := c.Write(w.Bytes()); err != nil {
		return "", err
	}
	r := bufio.NewReader(c)
	line, err := r.ReadString('\n')
	if err != nil {
		return "", err
	}
	body := strings.TrimSpace(line[1:])
	switch line[0] {
	case '+', ':':
		return body, nil
	case '-':
		return "", errors.New(body)
	case '$':
		n, _ := strconv.Atoi(body)
		if n < 0 {
			return "", nil
		}
		buf := make([]byte, n+2)
		_, err := io.ReadFull(r, buf)
		return string(buf[:n]), err
	}
	return "", fmt.Errorf("unexpected reply %q", line)
}

func serverStats(tb testing.TB, addr string) (scripts, scriptUsec, cpuUsec float64) {
	tb.Helper()
	info, err := command(addr, "INFO", "everything")
	if err != nil {
		tb.Fatalf("INFO on %s: %v", addr, err)
	}
	for _, line := range strings.Split(info, "\r\n") {
		k, v, _ := strings.Cut(line, ":")
		switch k {
		case "used_cpu_user", "used_cpu_sys":
			f, _ := strconv.ParseFloat(v, 64)
			cpuUsec += f * 1e6
		case "cmdstat_evalsha":
			for _, kv := range strings.Split(v, ",") {
				if n, ok := strings.CutPrefix(kv, "usec="); ok {
					scriptUsec, _ = strconv.ParseFloat(n, 64)
				}
				if n, ok := strings.CutPrefix(kv, "calls="); ok {
					scripts, _ = strconv.ParseFloat(n, 64)
				}
			}
		}
	}
	return scripts, scriptUsec, cpuUsec
}

func BenchmarkRedisFanout(b *testing.B) {
	for _, subs := range []int{0, 1, 10, 100} {
		for _, rate := range []int{100, 0} {
			name := fmt.Sprintf("subs=%d/paced", subs)
			if rate == 0 {
				name = fmt.Sprintf("subs=%d/max", subs)
			}
			b.Run(name, func(b *testing.B) { fanout(b, subs, rate) })
		}
	}
}

func fanout(b *testing.B, subs, rate int) {
	raw, _ := redisURL(b)
	u, err := url.Parse(raw)
	if err != nil {
		b.Fatalf("parse %s: %v", raw, err)
	}
	var reads atomic.Int64
	nodes := startNodes(b, 3, func(s hotwindow.Storage) hotwindow.Storage { return quiet{Storage: s, reads: &reads} })
	id := "fan"
	post(b, nodes[0].url+id+"/events", `{"type":"run_started","run_id":"r"}`)
	lats := make(chan []time.Duration, subs)
	for i := range subs {
		s := subscribe(b, nodes[i%len(nodes)].url+id+"/stream", "")
		s.next(b)
		go func() {
			mine := make([]time.Duration, 0, b.N)
			for f := range s.frames {
				var ev struct{ Payload struct{ T int64 } }
				_ = json.Unmarshal([]byte(f.data), &ev)
				if mine = append(mine, f.at.Sub(time.Unix(0, ev.Payload.T))); len(mine) == b.N {
					break
				}
			}
			lats <- mine
		}()
	}
	reads.Store(0)
	calls0, script0, cpu0 := serverStats(b, u.Host)
	b.ResetTimer()
	start, tick := time.Now(), time.Second/time.Duration(max(rate, 1))
	for i := 0; i < b.N; i++ {
		if rate > 0 {
			time.Sleep(time.Until(start.Add(time.Duration(i) * tick)))
		}
		post(b, nodes[i%len(nodes)].url+id+"/events", fmt.Sprintf(`{"type":"delta","run_id":"r","payload":{"t":%d}}`, time.Now().UnixNano()))
	}
	var all []time.Duration
	for range subs {
		select {
		case l := <-lats:
			all = append(all, l...)
		case <-time.After(30 * time.Second):
			b.Fatal("subscribers did not receive every event within 30s")
		}
	}
	elapsed := time.Since(start)
	b.StopTimer()
	calls1, script1, cpu1 := serverStats(b, u.Host)
	n := float64(b.N)
	b.ReportMetric(n/elapsed.Seconds(), "ev/s")
	b.ReportMetric((script1-script0)/n, "script-µs/ev")
	b.ReportMetric((cpu1-cpu0)/n, "redis-cpu-µs/ev")
	b.ReportMetric(float64(reads.Load())/n, "reads/ev")
	b.ReportMetric((calls1-calls0)/n, "scripts/ev")
	if len(all) > 0 {
		slices.Sort(all)
		b.ReportMetric(float64(all[len(all)/2].Microseconds())/1e3, "p50-ms")
		b.ReportMetric(float64(all[len(all)*99/100].Microseconds())/1e3, "p99-ms")
	}
}
