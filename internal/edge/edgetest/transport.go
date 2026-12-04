// Package edgetest helps specs drive the edge router with the pinned
// agent's own API client, in process.
package edgetest

import (
	"net/http"
	"net/http/httptest"
)

// Transport sends requests to h without a network, with the
// Authorization header the agent's own transport would set: the agent
// leaves authorization to an HTTP client it is given.
func Transport(h http.Handler, token string) http.RoundTripper {
	return inProcess{h, token}
}

type inProcess struct {
	h     http.Handler
	token string
}

func (t inProcess) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Token "+t.token)
	rec := httptest.NewRecorder()
	t.h.ServeHTTP(rec, r)
	resp := rec.Result()
	resp.Request = r
	return resp, nil
}
