package model

import (
	"errors"
	"testing"
)

func TestParseCursor(t *testing.T) {
	cases := []struct {
		raw     string
		want    Cursor
		zero    bool
		invalid bool
	}{
		{raw: "", zero: true},
		{raw: "0", zero: true},
		{raw: "3", want: Cursor{Seq: 3}},
		{raw: "ep:0", want: Cursor{Epoch: "ep"}},
		{raw: "ep:42", want: Cursor{Epoch: "ep", Seq: 42}},
		{raw: ":5", invalid: true},
		{raw: "ep:", invalid: true},
		{raw: "ep:bad", invalid: true},
	}
	for _, tc := range cases {
		got, err := ParseCursor(tc.raw)
		if tc.invalid {
			if !errors.Is(err, ErrInvalidCursor) {
				t.Errorf("ParseCursor(%q) error = %v, want ErrInvalidCursor", tc.raw, err)
			}
			continue
		}
		if err != nil || got != tc.want || got.IsZero() != tc.zero {
			t.Errorf("ParseCursor(%q) = %+v (zero=%v, err=%v), want %+v (zero=%v)", tc.raw, got, got.IsZero(), err, tc.want, tc.zero)
		}
	}
}
