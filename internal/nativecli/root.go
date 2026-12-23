package nativecli

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/spf13/cobra"
	"github.com/steading-ai/workshop/cli"
	"github.com/steading-ai/workshop/config"
	"github.com/steading-ai/workshop/mcpserver"
	"github.com/steading-ai/workshop/surface/surfacecli"
	"github.com/steading-ai/workshop/surface/surfacemcp"

	"github.com/steading-ai/thresh/gen/thresh/v1/threshv1connect"
)

// Instructions is what the MCP server tells a client about its tools.
const Instructions = "Thresh runs Buildkite-compatible CI builds. Submit a build with submit_build, " +
	"follow it with get_build and get_build_graph, whose jobs carry the reason each one waits, " +
	"and read a job's output with get_log. Mutations take a request_id: on a retry after a timeout, " +
	"pass back the one the failed call returned, so the change happens once."

// Root returns the thresh command tree, configured from env and the root
// flags. version is what thresh version prints and the MCP server
// reports.
func Root(env func(string) string, version string) (*cobra.Command, error) {
	conn := &Connection{env: env}
	root, err := surfacecli.Build(Tables(), surfacecli.Deps{Caller: func(string) *connect.Client { return conn.Client() }},
		surfacecli.Replace("log watch", logWatch(conn)), surfacecli.Replace("token create", tokenCreate(conn)))
	if err != nil {
		return nil, err
	}
	root.Use = "thresh"
	root.Short = "Thresh's native API: builds, jobs, logs and the installation's configuration"
	root.Long = root.Short + ".\n\n" + config.Reference(Config)
	if err := config.Bind(Config, root.PersistentFlags()); err != nil {
		return nil, err
	}
	conn.flags = root.PersistentFlags()
	root.AddCommand(mcpCommand(conn, version), versionCommand(version))
	return root, nil
}

func versionCommand(version string) *cobra.Command {
	return &cobra.Command{
		Use:   "version",
		Short: "Print thresh's version",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return cli.PrinterFrom(cmd).Write([]byte(version + "\n"))
		},
	}
}

// Server returns the MCP server of every table's tools, calling the API
// through conn. wrap, when set, wraps every tool's handler. get_log returns
// the log as text (textLog), and watch_log says why it returned no log
// bytes (waitingWatch), reading the job inside wrap.
func Server(conn *Connection, version string, wrap func(mcp.ToolHandler) mcp.ToolHandler) (*mcpserver.Server, error) {
	jobs := threshv1connect.NewJobServiceClient(conn.Client())
	logs := logClient{LogServiceClient: threshv1connect.NewLogServiceClient(conn.Client())}
	var tools []mcpserver.Tool
	for _, t := range Tables() {
		var opts []surfacemcp.Option
		for _, m := range t.Methods {
			if m.Tool != nil && wrap != nil && m.Tool.Name != watchTool {
				opts = append(opts, surfacemcp.Wrap(m.Tool.Name, wrap))
			}
		}
		ts, err := surfacemcp.Tools(t, conn.Client(), opts...)
		if err != nil {
			return nil, err
		}
		for i := range ts {
			switch ts[i].Def.Name {
			case logTool:
				if ts[i], err = textLog(ts[i]); err != nil {
					return nil, err
				}
			case watchTool:
				if ts[i], err = waitingWatch(ts[i], jobs.GetJob, probeComplete(logs.WatchLog)); err != nil {
					return nil, err
				}
				if wrap != nil {
					ts[i].Handler = wrap(ts[i].Handler)
				}
			}
		}
		tools = append(tools, ts...)
	}
	return mcpserver.New(mcpserver.Config{Name: "thresh", Version: version, Instructions: Instructions, Tools: tools})
}

func mcpCommand(conn *Connection, version string) *cobra.Command {
	var describe bool
	cmd := &cobra.Command{
		Use:   "mcp",
		Short: "Serve, or describe, Thresh's MCP tools",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if !describe {
				return cmd.Help()
			}
			s, err := Server(conn, version, nil)
			if err != nil {
				return err
			}
			return cli.PrinterFrom(cmd).Write(append(s.Describe(), '\n'))
		},
	}
	cmd.Flags().BoolVar(&describe, "describe", false, "print the tools and instructions as one line of JSON, without serving them")

	var stdio bool
	var addr string
	serve := &cobra.Command{
		Use:   "serve",
		Short: "Serve the MCP tools over stdio, or over HTTP to callers that each send a native API token",
		Args: func(*cobra.Command, []string) error {
			if stdio == (addr != "") {
				return errors.New("give exactly one of --stdio and --http")
			}
			return nil
		},
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx, stop := signal.NotifyContext(cmd.Context(), os.Interrupt)
			defer stop()
			if stdio {
				s, err := Server(conn, version, nil)
				if err != nil {
					return err
				}
				return s.ServeStdio(ctx, cmd.InOrStdin(), cli.Stdout(cmd))
			}
			l, err := net.Listen("tcp", addr)
			if err != nil {
				return err
			}
			return ServeHTTP(ctx, l, conn, version)
		},
	}
	serve.Flags().BoolVar(&stdio, "stdio", false, "serve one client on stdin and stdout, calling the API with the configured token")
	serve.Flags().StringVar(&addr, "http", "", "listen on this address, such as :8080, for MCP's stateless Streamable HTTP transport")
	cmd.AddCommand(serve)
	return cmd
}

// ServeHTTP serves the tools on l until ctx ends. Every request must carry
// a native API token as Authorization: Bearer, and its tool calls send that
// token to the API, never the configured one: the API authorises each
// call as its caller.
func ServeHTTP(ctx context.Context, l net.Listener, conn *Connection, version string) error {
	callers := &Connection{flags: conn.flags, env: conn.env, callerToken: true}
	s, err := Server(callers, version, func(next mcp.ToolHandler) mcp.ToolHandler {
		return func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			if req.Extra != nil {
				if token, ok := bearer(req.Extra.Header); ok {
					ctx = WithBearer(ctx, token)
				}
			}
			return next(ctx, req)
		}
	})
	if err != nil {
		return err
	}
	h := s.Handler()
	srv := &http.Server{
		ReadHeaderTimeout: 10 * time.Second,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if _, ok := bearer(r.Header); !ok {
				w.Header().Set("WWW-Authenticate", "Bearer")
				http.Error(w, "a native API token is required, as Authorization: Bearer <token>", http.StatusUnauthorized)
				return
			}
			h.ServeHTTP(w, r)
		}),
	}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(l) }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		// Calls in flight get a grace period; connections still open
		// after it are closed.
		shut, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(shut); errors.Is(err, context.DeadlineExceeded) {
			return srv.Close()
		} else if err != nil {
			return err
		}
		return nil
	}
}

// bearer returns the credential of h's Authorization: Bearer.
func bearer(h http.Header) (string, bool) {
	scheme, credential, ok := strings.Cut(h.Get("Authorization"), " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") || credential == "" || strings.ContainsAny(credential, " \t") {
		return "", false
	}
	return credential, true
}
