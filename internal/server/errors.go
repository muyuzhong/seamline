package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sync"

	"github.com/muyuzhong/seamline/internal/broker"
	"github.com/muyuzhong/seamline/internal/model"
)

const (
	codeInvalidRequest         = "invalid_request"
	codeNotFound               = "not_found"
	codeEventTooLarge          = "event_too_large"
	codeActiveRunQuotaExceeded = "active_run_quota_exceeded"
	codeActiveRunExists        = "active_run_exists"
	codeNoActiveRun            = "no_active_run"
	codeRunMismatch            = "run_mismatch"
	codeApprovalNotPending     = "approval_not_pending"
	codeRunNotInterruptible    = "run_not_interruptible"
	codeBrokerClosed           = "broker_closed"
	codeInternal               = "internal_error"

	bodyMaxPoolCap = 64 << 10
)

var (
	errInvalidBody          = errors.New("invalid JSON request body")
	errBodyTooLarge         = errors.New("request body exceeds the maximum event size")
	errSessionNotFound      = errors.New("session not found")
	errStreamingUnsupported = errors.New("streaming unsupported by response writer")

	hdrContentTypeJSON = []string{"application/json; charset=utf-8"}

	bodyBufPool = sync.Pool{
		New: func() any { return bytes.NewBuffer(make([]byte, 0, 512)) },
	}
)

var errorCodes = []struct {
	err    error
	status int
	code   string
}{
	{errInvalidBody, http.StatusBadRequest, codeInvalidRequest},
	{model.ErrInvalidCursor, http.StatusBadRequest, codeInvalidRequest},
	{broker.ErrInvalidInput, http.StatusBadRequest, codeInvalidRequest},
	{errSessionNotFound, http.StatusNotFound, codeNotFound},
	{errBodyTooLarge, http.StatusRequestEntityTooLarge, codeEventTooLarge},
	{broker.ErrEventTooLarge, http.StatusRequestEntityTooLarge, codeEventTooLarge},
	{broker.ErrActiveRunQuotaExceeded, http.StatusRequestEntityTooLarge, codeActiveRunQuotaExceeded},
	{broker.ErrActiveRunExists, http.StatusConflict, codeActiveRunExists},
	{broker.ErrNoActiveRun, http.StatusConflict, codeNoActiveRun},
	{broker.ErrRunMismatch, http.StatusConflict, codeRunMismatch},
	{broker.ErrApprovalNotPending, http.StatusConflict, codeApprovalNotPending},
	{broker.ErrRunNotInterruptible, http.StatusConflict, codeRunNotInterruptible},
	{broker.ErrBrokerClosed, http.StatusServiceUnavailable, codeBrokerClosed},
}

func decodeJSON(w http.ResponseWriter, r *http.Request, limit int64, dst any) (func(), error) {
	buf, _ := bodyBufPool.Get().(*bytes.Buffer)
	buf.Reset()
	release := func() {
		if buf.Cap() <= bodyMaxPoolCap {
			buf.Reset()
			bodyBufPool.Put(buf)
		}
	}
	// Reading to EOF starts net/http's background read, which cancels r.Context() when the client goes away.
	_, err := buf.ReadFrom(http.MaxBytesReader(w, r.Body, limit))
	var tooLarge *http.MaxBytesError
	switch {
	case errors.As(err, &tooLarge):
		release()
		return nil, errBodyTooLarge
	case err != nil || json.Unmarshal(buf.Bytes(), dst) != nil:
		release()
		return nil, errInvalidBody
	default:
		return release, nil
	}
}

func decodeOptionalJSON(w http.ResponseWriter, r *http.Request, limit int64, dst any) error {
	if r.Body == nil || r.Body == http.NoBody {
		return nil
	}
	err := json.NewDecoder(http.MaxBytesReader(w, r.Body, limit)).Decode(dst)
	if err == nil || errors.Is(err, io.EOF) {
		return nil
	}
	return errInvalidBody
}

func writeErr(w http.ResponseWriter, r *http.Request, err error) {
	// Only a request whose own client is gone stays silent; any other error must never fall back to an empty 200.
	if errors.Is(r.Context().Err(), context.Canceled) {
		return
	}
	status, code := http.StatusInternalServerError, codeInternal
	for _, m := range errorCodes {
		if errors.Is(err, m.err) {
			status, code = m.status, m.code
			break
		}
	}
	writeJSON(w, status, map[string]string{"error": err.Error(), "code": code})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header()["Content-Type"] = hdrContentTypeJSON
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
