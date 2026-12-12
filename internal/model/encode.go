package model

import (
	"bytes"
	"encoding/json"
	"slices"
	"strconv"
	"time"
)

func SingleLinePayload(p json.RawMessage) (json.RawMessage, error) {
	if bytes.IndexByte(p, '\n') < 0 && bytes.IndexByte(p, '\r') < 0 {
		return p, nil
	}
	var buf bytes.Buffer
	err := json.Compact(&buf, p)
	return buf.Bytes(), err
}

func AppendJSONString(dst []byte, s string) []byte {
	for i := 0; i < len(s); i++ {
		if c := s[i]; c < 0x20 || c >= 0x80 || c == '"' || c == '\\' || c == '<' || c == '>' || c == '&' {
			raw, _ := json.Marshal(s)
			return append(dst, raw...)
		}
	}
	return append(append(append(dst, '"'), s...), '"')
}

// Size the common unescaped case for a uint64 sequence and a UTC timestamp.
func eventJSONSize(ev *Event) int {
	const fixed = len(`{"seq":18446744073709551615,"epoch":"","type":"","created_at":"2006-01-02T15:04:05.999999999Z"}`)
	n := fixed + len(ev.Epoch) + len(ev.Type)
	if ev.RunID != "" {
		n += len(`,"run_id":""`) + len(ev.RunID)
	}
	if ev.ParentRunID != "" {
		n += len(`,"parent_run_id":""`) + len(ev.ParentRunID)
	}
	if ev.InterruptID != "" {
		n += len(`,"interrupt_id":""`) + len(ev.InterruptID)
	}
	if len(ev.Payload) > 0 {
		n += len(`,"payload":`) + len(ev.Payload)
	}
	return n
}

func AppendEventJSON(dst []byte, ev *Event) []byte {
	dst = slices.Grow(dst, eventJSONSize(ev))
	dst = append(dst, `{"seq":`...)
	dst = strconv.AppendUint(dst, ev.Seq, 10)
	dst = append(dst, `,"epoch":`...)
	dst = AppendJSONString(dst, ev.Epoch)
	dst = append(dst, `,"type":`...)
	dst = AppendJSONString(dst, ev.Type)
	if ev.RunID != "" {
		dst = append(dst, `,"run_id":`...)
		dst = AppendJSONString(dst, ev.RunID)
	}
	if ev.ParentRunID != "" {
		dst = append(dst, `,"parent_run_id":`...)
		dst = AppendJSONString(dst, ev.ParentRunID)
	}
	if ev.InterruptID != "" {
		dst = append(dst, `,"interrupt_id":`...)
		dst = AppendJSONString(dst, ev.InterruptID)
	}
	if len(ev.Payload) > 0 {
		dst = append(dst, `,"payload":`...)
		dst = append(dst, ev.Payload...)
	}
	dst = append(dst, `,"created_at":"`...)
	dst = ev.CreatedAt.AppendFormat(dst, time.RFC3339Nano)
	return append(dst, `"}`...)
}
