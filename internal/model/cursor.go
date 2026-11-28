package model

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

var ErrInvalidCursor = errors.New("invalid cursor")

type Cursor struct {
	Epoch string
	Seq   uint64
}

func ParseCursor(raw string) (Cursor, error) {
	if raw == "" {
		return Cursor{}, nil
	}
	var c Cursor
	seq := raw
	if i := strings.LastIndexByte(raw, ':'); i != -1 {
		c.Epoch, seq = raw[:i], raw[i+1:]
		if c.Epoch == "" {
			return Cursor{}, fmt.Errorf("%w format", ErrInvalidCursor)
		}
	}
	n, err := strconv.ParseUint(seq, 10, 64)
	if err != nil {
		return Cursor{}, fmt.Errorf("%w seq: %w", ErrInvalidCursor, err)
	}
	c.Seq = n
	return c, nil
}

func (c Cursor) String() string {
	return c.Epoch + ":" + strconv.FormatUint(c.Seq, 10)
}

func (c Cursor) IsZero() bool {
	return c.Epoch == "" && c.Seq == 0
}
