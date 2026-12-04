// Command thresh-load is the load driver: it hosts the synthetic
// backend's environments, each a synthetic agent speaking the real agent
// protocol to the edge, and serves the control API the reactor's
// synthetic backend provisions them through (internal/exec/synthetic).
// It reads an environment's acquisition token from SSM by the name its
// spec carries, as an environment does, honouring AWS_ENDPOINT_URL_SSM.
// It is test infrastructure, never deployed to AWS.
//
// With --healthcheck it asks a running driver on the same address
// whether it answers, for the container's healthcheck.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/spf13/pflag"
	wsconfig "github.com/steading-ai/workshop/config"

	"github.com/steading-ai/thresh/internal/adapters/acquisition"
	"github.com/steading-ai/thresh/internal/exec"
	"github.com/steading-ai/thresh/internal/exec/synthetic"
)

// settings is the driver's configuration.
type settings struct {
	Listen string `config:"listen"`
	Rate   int    `config:"rate"`
	Burst  int    `config:"burst"`
}

var table = wsconfig.Table{Prefix: "THRESH_LOAD", Keys: []wsconfig.Key{
	{Name: "listen", Default: ":8090", Usage: "the address the control API listens on"},
	{Name: "rate", Default: fmt.Sprint(synthetic.DefaultLimits.Rate), Usage: "environments a second the driver accepts, across every backend; positive"},
	{Name: "burst", Default: fmt.Sprint(synthetic.DefaultLimits.Burst), Usage: "environments the driver accepts at once before the rate applies; positive"},
}}

func main() { os.Exit(exit(os.Args[1:])) }

func exit(args []string) int {
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	flags := pflag.NewFlagSet("thresh-load", pflag.ContinueOnError)
	health := flags.Bool("healthcheck", false, "exit 0 when the driver on the listen address answers")
	s, err := load(flags, args, os.Getenv)
	if err != nil {
		log.Error("thresh-load", "error", err.Error())
		return 2
	}
	if *health {
		return report(log, healthcheck(s.Listen))
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return report(log, run(ctx, s, log))
}

func report(log *slog.Logger, err error) int {
	if err != nil {
		log.Error("thresh-load", "error", err.Error())
		return 1
	}
	return 0
}

func load(flags *pflag.FlagSet, args []string, getenv func(string) string) (settings, error) {
	if err := wsconfig.Bind(table, flags); err != nil {
		return settings{}, err
	}
	if err := flags.Parse(args); err != nil {
		return settings{}, err
	}
	s, _, err := wsconfig.Load[settings](table, flags, getenv)
	if err != nil {
		return settings{}, err
	}
	if s.Rate <= 0 || s.Burst <= 0 {
		return settings{}, fmt.Errorf("thresh-load: rate and burst must be positive, got %d and %d", s.Rate, s.Burst)
	}
	return s, nil
}

func run(ctx context.Context, s settings, log *slog.Logger) error {
	tokens, err := acquisition.OpenReader(ctx)
	if err != nil {
		return err
	}
	d := synthetic.NewDriver(synthetic.DriverOptions{
		Resolver: tokens, Limits: exec.Limits{Rate: float64(s.Rate), Burst: s.Burst}, Log: log,
		Client: &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 256, IdleConnTimeout: 90 * time.Second}},
	})
	defer d.Close()
	// Requests run in serving, which ends before Shutdown, so a long
	// poll for events answers at once rather than holding it up.
	serving, stopServing := context.WithCancel(context.Background())
	defer stopServing()
	srv := &http.Server{
		Addr: s.Listen, Handler: d.Handler(), ReadHeaderTimeout: 10 * time.Second,
		BaseContext: func(net.Listener) context.Context { return serving },
	}
	errs := make(chan error, 1)
	go func() {
		if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			errs <- err
		}
	}()
	log.Info("load driver listening", "listen", s.Listen, "rate", s.Rate, "burst", s.Burst)
	select {
	case <-ctx.Done():
	case err := <-errs:
		return err
	}
	stopServing()
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return srv.Shutdown(shutdown)
}

// healthcheck asks the driver listening on listen whether it answers.
func healthcheck(listen string) error {
	host, port, err := net.SplitHostPort(listen)
	if err != nil {
		return err
	}
	if host == "" {
		host = "127.0.0.1"
	}
	c := &http.Client{Timeout: 2 * time.Second}
	res, err := c.Get("http://" + net.JoinHostPort(host, port) + "/healthz")
	if err != nil {
		return err
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusNoContent {
		return fmt.Errorf("thresh-load: the driver answered %d", res.StatusCode)
	}
	return nil
}
