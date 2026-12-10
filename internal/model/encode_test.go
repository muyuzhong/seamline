package model

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestAppendEventJSONMatchesStdlib(t *testing.T) {
	jst := time.FixedZone("JST", 9*3600)
	base := time.Date(2026, 12, 6, 9, 50, 29, 0, time.UTC)
	events := []Event{
		{Seq: 1, Epoch: "9f8e7d6c5b4a", Type: "assistant_delta", Payload: json.RawMessage(`{"text":"hello world"}`), CreatedAt: base},
		{Seq: 2, Epoch: "9f8e7d6c5b4a", Type: "assistant_delta", RunID: "run_1", InterruptID: "call_1", Payload: json.RawMessage(`{"text":"quote \" and slash \\ end"}`), CreatedAt: base.Add(5 * time.Nanosecond)},
		{Seq: 3, Epoch: "9f8e7d6c5b4a", Type: "html<>&\"type", RunID: "run<1>", ParentRunID: "run&0", InterruptID: "id&2", Payload: json.RawMessage(`{"html":"<b>a & b</b>"}`), CreatedAt: base.Add(120 * time.Millisecond)},
		{Seq: 4, Epoch: "9f8e7d6c5b4a", Type: "pretty", Payload: json.RawMessage("{\n  \"b\": [1, 2],\n  \"a\": \"中文\u2028\u2029\"\n}"), CreatedAt: base.Add(999999999 * time.Nanosecond)},
		{Seq: 5, Epoch: "9f8e7d6c5b4a", Type: "empty_payload", CreatedAt: base.Add(time.Second).In(jst)},
		{Seq: 6, Epoch: strings.Repeat("a", 50), Type: "long_epoch", Payload: json.RawMessage(`null`), CreatedAt: base.Add(2 * time.Second)},
	}
	for _, ev := range events {
		line := ev
		var err error
		if line.Payload, err = SingleLinePayload(ev.Payload); err != nil {
			t.Fatalf("SingleLinePayload(%s): %v", ev.Payload, err)
		}
		got := AppendEventJSON(nil, &line)
		var decoded Event
		if err := json.Unmarshal(got, &decoded); err != nil || bytes.ContainsAny(got, "\r\n") {
			t.Fatalf("seq %d: frame JSON must be one valid line: %q err=%v", ev.Seq, got, err)
		}
		want, _ := json.Marshal(ev)
		if round, _ := json.Marshal(decoded); string(round) != string(want) {
			t.Fatalf("seq %d decodes differently from stdlib:\ngot:  %s\nwant: %s", ev.Seq, round, want)
		}
		if !bytes.ContainsAny(ev.Payload, "\r\n") && !bytes.Contains(got, ev.Payload) {
			t.Fatalf("seq %d: a single-line payload must be embedded verbatim: %s", ev.Seq, got)
		}
	}
	if _, err := SingleLinePayload(json.RawMessage("{broken\n")); err == nil {
		t.Fatalf("an invalid multi-line payload must be rejected")
	}
}
