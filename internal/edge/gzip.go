package edge

import (
	"bytes"
	"compress/gzip"
	"io"
	"net/http"
	"strings"
)

// readBody replaces r's body with its decoded content, gunzipped when its
// Content-Encoding is gzip (docs/specs/008-job-logs.md), reading no more
// than limit+1 decoded bytes so a body past limit is refused before it is
// read whole. Any other encoding but identity is refused 415.
func readBody(r *http.Request, limit int64) *Error {
	if r.Body == nil || r.Body == http.NoBody {
		return nil
	}
	defer func() { _ = r.Body.Close() }()
	encoding := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Encoding")))
	if encoding != "" && encoding != "identity" && encoding != "gzip" {
		return &Error{Status: http.StatusUnsupportedMediaType, Message: MsgEncoding}
	}
	gzipped := encoding == "gzip"
	if !gzipped && r.ContentLength > limit {
		return &Error{Status: http.StatusRequestEntityTooLarge, Message: MsgTooLarge}
	}
	var src io.Reader = r.Body
	if gzipped {
		zr, err := gzip.NewReader(r.Body)
		if err != nil {
			return &Error{Status: http.StatusBadRequest, Message: MsgBadEncoding}
		}
		src = zr
	}
	body, err := io.ReadAll(io.LimitReader(src, limit+1))
	switch {
	case int64(len(body)) > limit:
		return &Error{Status: http.StatusRequestEntityTooLarge, Message: MsgTooLarge}
	case err != nil && gzipped:
		return &Error{Status: http.StatusBadRequest, Message: MsgBadEncoding}
	case err != nil:
		return &Error{Status: http.StatusBadRequest, Message: MsgUnreadable}
	}
	if gzipped {
		r.Header.Del("Content-Encoding")
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	r.ContentLength = int64(len(body))
	return nil
}

// readEncoded replaces r's body with its bytes as sent, reading no more
// than limit+1 of them so a body past limit is refused before it is read
// whole.
func readEncoded(r *http.Request, limit int64) *Error {
	if r.Body == nil || r.Body == http.NoBody {
		return nil
	}
	defer func() { _ = r.Body.Close() }()
	if r.ContentLength > limit {
		return &Error{Status: http.StatusRequestEntityTooLarge, Message: MsgTooLarge}
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
	switch {
	case int64(len(body)) > limit:
		return &Error{Status: http.StatusRequestEntityTooLarge, Message: MsgTooLarge}
	case err != nil:
		return &Error{Status: http.StatusBadRequest, Message: MsgUnreadable}
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	r.ContentLength = int64(len(body))
	return nil
}
