package gateway

import (
	"context"
	"encoding/json"
)

// Func invokes a Lambda handler in process, encoding its event and
// response as the Runtime API does, and its error as the function error
// Lambda returns.
func Func[E, R any](h func(context.Context, E) (R, error)) Invoker {
	return funcInvoker[E, R](h)
}

type funcInvoker[E, R any] func(context.Context, E) (R, error)

func (f funcInvoker[E, R]) Invoke(ctx context.Context, payload []byte) ([]byte, error) {
	var e E
	if err := json.Unmarshal(payload, &e); err != nil {
		return nil, err
	}
	r, err := f(ctx, e)
	if err != nil {
		return json.Marshal(map[string]string{"errorType": "error", "errorMessage": err.Error()})
	}
	return json.Marshal(r)
}

// Hold invokes inv without letting the client's request cancel the
// invocation. The Runtime Interface Emulator takes one invocation at a
// time and dies on a second (docs/adr/0007-local-emulation.md), so a
// replica must stay taken until it answers, even after the gateway has
// answered 504.
func Hold(inv Invoker) Invoker { return held{inv} }

type held struct{ inv Invoker }

func (h held) Invoke(ctx context.Context, payload []byte) ([]byte, error) {
	return h.inv.Invoke(context.WithoutCancel(ctx), payload)
}
