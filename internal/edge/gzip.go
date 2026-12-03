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
// than max+1 decoded bytes so a body past max is refused before it is
// read whole.
func readBody(r *http.Request, max int64) *Error {
	if r.Body == nil || r.Body == http.NoBody {
		return nil
	}
	defer func() { _ = r.Body.Close() }()
	var src io.Reader = r.Body
	gzipped := strings.EqualFold(strings.TrimSpace(r.Header.Get("Content-Encoding")), "gzip")
	if gzipped {
		zr, err := gzip.NewReader(r.Body)
		if err != nil {
			return &Error{Status: http.StatusBadRequest, Message: MsgBadEncoding}
		}
		src = zr
	}
	body, err := io.ReadAll(io.LimitReader(src, max+1))
	switch {
	case int64(len(body)) > max:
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
