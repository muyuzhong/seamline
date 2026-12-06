package server

import (
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"github.com/muyuzhong/seamline/internal/model"
)

const digits2 = "00010203040506070809" +
	"10111213141516171819" +
	"20212223242526272829" +
	"30313233343536373839" +
	"40414243444546474849" +
	"50515253545556575859" +
	"60616263646566676869" +
	"70717273747576777879" +
	"80818283848586878889" +
	"90919293949596979899"

var (
	// 0=safe ASCII, 1=needs escape/compact, 2=quote, 3=backslash, 4=space
	jsonCharKind = buildJSONCharKind()
	jsonStrSafe  = buildJSONStrSafe()
)

func buildJSONCharKind() [256]uint8 {
	var t [256]uint8
	for i := 0; i < 0x20; i++ {
		t[i] = 1
	}
	for i := 0x80; i < 256; i++ {
		t[i] = 1
	}
	t['<'], t['>'], t['&'] = 1, 1, 1
	t['"'] = 2
	t['\\'] = 3
	t[' '] = 4
	return t
}

func buildJSONStrSafe() [256]bool {
	var t [256]bool
	for i := 0x20; i < 0x80; i++ {
		t[i] = true
	}
	t['"'], t['\\'], t['<'], t['>'], t['&'] = false, false, false, false, false
	return t
}

type timeCache struct {
	sec    int64
	valid  bool
	prefix [20]byte // "2006-01-02T15:04:05
}

func (tc *timeCache) appendJSON(dst []byte, t time.Time) []byte {
	sec := t.Unix()
	if t.Location() != time.UTC || sec < -62135596800 || sec > 253402300799 {
		dst = append(dst, '"')
		dst = t.AppendFormat(dst, time.RFC3339Nano)
		return append(dst, '"')
	}
	if !tc.valid || tc.sec != sec {
		tc.fillPrefix(t, sec)
	}
	dst = append(dst, tc.prefix[:]...)
	if ns := t.Nanosecond(); ns != 0 {
		dst = appendFrac(dst, ns)
	}
	return append(dst, 'Z', '"')
}

func (tc *timeCache) fillPrefix(t time.Time, sec int64) {
	y, m, d := t.Date()
	hh, mm, ss := t.Clock()
	p := &tc.prefix
	p[0] = '"'
	put2(p[1:3], y/100)
	put2(p[3:5], y%100)
	p[5] = '-'
	put2(p[6:8], int(m))
	p[8] = '-'
	put2(p[9:11], d)
	p[11] = 'T'
	put2(p[12:14], hh)
	p[14] = ':'
	put2(p[15:17], mm)
	p[17] = ':'
	put2(p[18:20], ss)
	tc.sec, tc.valid = sec, true
}

func put2(b []byte, v int) {
	i := v * 2
	b[0], b[1] = digits2[i], digits2[i+1]
}

func put3(b []byte, v int) {
	b[0] = byte('0' + v/100)
	put2(b[1:3], v%100)
}

func appendFrac(dst []byte, ns int) []byte {
	var frac [10]byte
	frac[0] = '.'
	hi := ns / 1_000_000
	rem := ns - hi*1_000_000
	mid := rem / 1_000
	lo := rem - mid*1_000
	put3(frac[1:4], hi)
	put3(frac[4:7], mid)
	put3(frac[7:10], lo)
	end := 10
	for end > 2 && frac[end-1] == '0' {
		end--
	}
	return append(dst, frac[:end]...)
}

func appendJSONString(dst []byte, s string) []byte {
	for i := 0; i < len(s); i++ {
		if !jsonStrSafe[s[i]] {
			raw, _ := json.Marshal(s)
			return append(dst, raw...)
		}
	}
	dst = append(dst, '"')
	dst = append(dst, s...)
	return append(dst, '"')
}

func isCompactSafeJSON(b []byte) bool {
	inStr := false
	for i := 0; i < len(b); i++ {
		k := jsonCharKind[b[i]]
		if k == 0 {
			continue
		}
		if k == 2 {
			inStr = !inStr
			continue
		}
		if k == 3 && inStr {
			i++
			if i < len(b) && jsonCharKind[b[i]] != 1 {
				continue
			}
		}
		if k == 4 && inStr {
			continue
		}
		return false
	}
	return true
}

func appendJSONPayload(dst []byte, raw json.RawMessage) []byte {
	if isCompactSafeJSON(raw) {
		return append(dst, raw...)
	}
	enc, _ := json.Marshal(raw)
	return append(dst, enc...)
}

func appendControlFrame(dst []byte, event string, v any) ([]byte, error) {
	data, err := json.Marshal(v)
	if err != nil {
		return dst, err
	}
	dst = append(dst, "event: "...)
	dst = append(dst, event...)
	dst = append(dst, "\ndata: "...)
	dst = append(dst, data...)
	return append(dst, "\n\n"...), nil
}

func writePublishResult(w http.ResponseWriter, res model.PublishResult) {
	var stack [128]byte
	b := append(stack[:0], `{"epoch":`...)
	b = appendJSONString(b, res.Epoch)
	b = append(b, `,"seq":`...)
	b = strconv.AppendUint(b, res.Seq, 10)
	if res.Deduplicated {
		b = append(b, `,"deduplicated":true`...)
	}
	b = append(b, "}\n"...)
	w.Header()["Content-Type"] = hdrContentTypeJSON
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(b)
}
