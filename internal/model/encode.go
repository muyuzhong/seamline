package model

import (
	"bytes"
	"encoding/json"
	"strconv"
	"time"
)

func SingleLinePayload(p json.RawMessage) (json.RawMessage, error) {
	if !bytes.ContainsAny(p, "\r\n") {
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

func AppendEventJSON(dst []byte, ev *Event) []byte {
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
