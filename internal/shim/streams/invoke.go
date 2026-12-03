package streams

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
)

// Invoker invokes the function with one payload and returns its response.
// An error means the invocation didn't complete, so the function may or
// may not have run: a mapping retries it without counting a retry, as
// Lambda retries an invocation it couldn't make. A function error is a
// response, not an error.
type Invoker interface {
	Invoke(ctx context.Context, payload []byte) ([]byte, error)
}

// Pool invokes functions running under the Lambda Runtime Interface
// Emulator. The emulator serves one invocation at a time and dies on a
// second (docs/adr/0007-local-emulation.md), so Pool sends each replica's
// URL at most one invocation at a time and makes the rest wait for a free
// replica. Cancelling ctx ends a wait for a replica, but not an invocation
// a replica has taken: the replica stays taken until the function
// answers, as it is still running. So a shim stopping waits for its calls
// in flight, each bounded by the emulator's function timeout; a container
// stopped sooner loses their responses, which at-least-once delivery
// redelivers.
type Pool struct {
	free   chan string
	client *http.Client
}

// NewPool returns a Pool over the replicas' invoke URLs, such as
// http://<container>:8080/2015-03-31/functions/function/invocations.
func NewPool(urls []string) *Pool {
	free := make(chan string, len(urls))
	for _, u := range urls {
		free <- u
	}
	return &Pool{free: free, client: &http.Client{}}
}

// Invoke waits for a free replica and invokes it.
func (p *Pool) Invoke(ctx context.Context, payload []byte) ([]byte, error) {
	var url string
	select {
	case url = <-p.free:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	// select picks at random when both are ready.
	if err := ctx.Err(); err != nil {
		p.free <- url
		return nil, err
	}
	defer func() { p.free <- url }()
	req, err := http.NewRequestWithContext(context.WithoutCancel(ctx), http.MethodPost, url, bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	resp, err := p.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("invoke %s: %s: %s", url, resp.Status, bytes.TrimSpace(body))
	}
	return body, nil
}

// FunctionError reports whether a response is a function error. The
// emulator answers one with status 200 and no X-Amz-Function-Error
// header, which the Invoke API would set
// (https://docs.aws.amazon.com/lambda/latest/api/API_Invoke.html), so the
// body tells it from a result: an errorType, or the plain-text line the
// emulator sends when the function times out.
func FunctionError(response []byte) bool {
	if bytes.HasPrefix(bytes.TrimSpace(response), []byte("Task timed out after")) {
		return true
	}
	var e struct {
		ErrorType *string `json:"errorType"`
	}
	return json.Unmarshal(response, &e) == nil && e.ErrorType != nil
}
