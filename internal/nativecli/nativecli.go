// Package nativecli assembles the thresh binary: the native API's command
// line and MCP server, both generated from the surface tables in gen/
// (docs/requirements.md R29), and the documents generated from them
// (docs/cli.md, docs/mcp.md).
package nativecli

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"github.com/spf13/pflag"
	"github.com/steading-ai/workshop/config"
	"github.com/steading-ai/workshop/rpcerror"
	"github.com/steading-ai/workshop/surface"

	threshv1 "github.com/steading-ai/thresh/gen/thresh/v1"
)

// Tables are the native API's services, in the order their commands and
// tools are listed.
func Tables() []surface.Table {
	return []surface.Table{
		threshv1.BuildServiceSurface,
		threshv1.JobServiceSurface,
		threshv1.LogServiceSurface,
		threshv1.EventServiceSurface,
		threshv1.ArtifactServiceSurface,
		threshv1.ReportServiceSurface,
		threshv1.CapacityServiceSurface,
		threshv1.OperatorServiceSurface,
	}
}

// Config is the binary's configuration. The flags are the root flags
// surfacecli reserves for them.
var Config = config.Table{
	Prefix: "THRESH",
	Keys: []config.Key{
		{Name: "endpoint", Flag: "address", Usage: "the native API's URL, such as https://thresh.example.com"},
		{Name: "token", Flag: "token", Secret: true, Usage: "a native API token, sent as Authorization: Bearer"},
		{Name: "token_file", Flag: "token-file", Usage: "a file holding a native API token, read when token is unset; whitespace around the token is ignored"},
	},
}

// Settings is Config loaded.
type Settings struct {
	Endpoint  string `config:"endpoint"`
	Token     string `config:"token"`
	TokenFile string `config:"token_file"`
}

// Connection is the API client every command and tool calls through. It
// loads Config when first used, after the command line is parsed.
type Connection struct {
	flags *pflag.FlagSet
	env   func(string) string
	// callerToken makes each call use only the token its context carries
	// (WithBearer), never the configured one: the MCP HTTP transport,
	// whose every caller authenticates itself.
	callerToken bool

	once   sync.Once
	client *connect.Client
}

// Client returns the API client.
func (c *Connection) Client() *connect.Client {
	c.once.Do(func() {
		s, _, err := config.Load[Settings](Config, c.flags, c.env)
		if err == nil && !c.callerToken {
			// Callers bring their own tokens; the file would go unused.
			err = s.readToken()
		}
		// An unset endpoint still needs a transport; the interceptor
		// refuses every call before it reaches it.
		base := cmp.Or(s.Endpoint, "http://thresh-endpoint.invalid")
		hc := &http.Client{Transport: streamRouter{next: http.DefaultTransport, streaming: streamingProcedures()}}
		c.client = connect.NewClient(connecthttp.NewTransport(hc, base), c.authorize(s, err))
	})
	return c.client
}

// readToken sets Token from TokenFile when Token is unset and TokenFile
// names a file.
func (s *Settings) readToken() error {
	if s.Token != "" || s.TokenFile == "" {
		return nil
	}
	b, err := os.ReadFile(s.TokenFile)
	if err != nil {
		return fmt.Errorf("reading THRESH_TOKEN_FILE: %w", err)
	}
	s.Token = strings.TrimSpace(string(b))
	return nil
}

type bearerKey struct{}

// WithBearer returns ctx carrying a caller's token, which calls made with
// it send in place of the configured one.
func WithBearer(ctx context.Context, token string) context.Context {
	return context.WithValue(ctx, bearerKey{}, token)
}

// authorize refuses a call that can't be sent, before sending it: Config
// that didn't load, no endpoint, or no token. It sends the token as
// Authorization: Bearer.
func (c *Connection) authorize(s Settings, loadErr error) connect.ClientInterceptor {
	return func(next connect.ClientFunc) connect.ClientFunc {
		return func(ctx context.Context, spec connect.Spec) (connect.ClientStream, error) {
			token, _ := ctx.Value(bearerKey{}).(string)
			if !c.callerToken {
				token = cmp.Or(token, s.Token)
			}
			switch {
			case loadErr != nil:
				return nil, rpcerror.New(threshv1.ClientErrorReason_CLIENT_ERROR_REASON_CONFIG_INVALID, loadErr.Error())
			case s.Endpoint == "":
				return nil, rpcerror.New(threshv1.ClientErrorReason_CLIENT_ERROR_REASON_ENDPOINT_UNSET, "no native API endpoint: THRESH_ENDPOINT is not set")
			case token == "" && c.callerToken:
				return nil, rpcerror.New(threshv1.ClientErrorReason_CLIENT_ERROR_REASON_UNAUTHENTICATED, "no native API token: the MCP request carried no Authorization: Bearer")
			case token == "" && s.TokenFile != "":
				return nil, rpcerror.New(threshv1.ClientErrorReason_CLIENT_ERROR_REASON_UNAUTHENTICATED, "no native API token: THRESH_TOKEN is not set and the file THRESH_TOKEN_FILE names is empty")
			case token == "":
				return nil, rpcerror.New(threshv1.ClientErrorReason_CLIENT_ERROR_REASON_UNAUTHENTICATED, "no native API token: neither THRESH_TOKEN nor THRESH_TOKEN_FILE is set")
			}
			info, ok := connect.CallInfoForClientContext(ctx)
			if !ok {
				// Without call info the token can't be sent; the call
				// would reach the API unauthenticated.
				return nil, errors.New("nativecli: the call has no request headers to carry the token")
			}
			info.RequestHeader().Set("Authorization", "Bearer "+token)
			return next(ctx, spec)
		}
	}
}

// streamingProcedures are the native API's server-streaming procedures.
func streamingProcedures() map[string]bool {
	streaming := map[string]bool{}
	for _, t := range Tables() {
		for _, m := range t.Methods {
			if m.Stream != surface.Unary {
				streaming[m.Procedure] = true
			}
		}
	}
	return streaming
}

// streamRouter sends a streaming procedure's request under the endpoint's
// /stream path, where the API serves streams, and every other request
// unchanged (docs/api.md, ADR 0006 "Topology").
type streamRouter struct {
	next      http.RoundTripper
	streaming map[string]bool
}

func (t streamRouter) RoundTrip(r *http.Request) (*http.Response, error) {
	for p := range t.streaming {
		if prefix, ok := strings.CutSuffix(r.URL.Path, p); ok {
			r = r.Clone(r.Context())
			r.URL.Path = prefix + "/stream" + p
			r.URL.RawPath = ""
			break
		}
	}
	return t.next.RoundTrip(r)
}
