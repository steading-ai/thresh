// Command thresh-dev submits builds to the development route and follows
// them (internal/devroute): submit, status, logs and wait, and cancels
// builds and jobs and unblocks jobs: cancel and unblock. It reaches the
// gateway at THRESH_GATEWAY_URL, or the checkout's current local stack's,
// with the token in THRESH_DEV_TOKEN, or the stack's default.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"time"

	"github.com/steading-ai/thresh/internal/creds/apitoken"
	"github.com/steading-ai/thresh/internal/devroute"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/ids"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
)

// DefaultToken is the development token compose.yaml gives the api
// function.
const DefaultToken = "thresh-dev"

// statusError is the route's refusal of a request.
type statusError struct {
	status int
	msg    string
}

func (e *statusError) Error() string { return e.msg }

// poll is how often wait and logs --follow ask again.
const poll = time.Second

const usage = `usage:
  thresh-dev submit [-pipeline slug] [-branch b] [-commit c] [-message m] <file.yml>
  thresh-dev status <build>
  thresh-dev wait <build>
  thresh-dev logs [-follow] <job>
  thresh-dev cancel [-reason r] <build|job>
  thresh-dev unblock <job> [-field key=value ...]
  thresh-dev bootstrap-token [-scopes operate] [-description d] [-pipeline slug ...]`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	code := run(ctx, os.Args[1:], os.Getenv, os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

// openTokens returns the token service of the stack getenv names.
var openTokens = stackTokens

func run(ctx context.Context, args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		_, _ = fmt.Fprintln(stderr, usage)
		return 2
	}
	if args[0] == "bootstrap-token" {
		return bootstrap(ctx, args[1:], getenv, stdout, stderr)
	}
	c, err := newClient(getenv)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "thresh-dev:", err)
		return 1
	}
	fs := flag.NewFlagSet(args[0], flag.ContinueOnError)
	fs.SetOutput(stderr)
	var (
		pipelineSlug = fs.String("pipeline", "hello", "the pipeline's slug")
		branch       = fs.String("branch", "main", "the branch")
		commit       = fs.String("commit", "HEAD", "the commit")
		message      = fs.String("message", "", "the build's message")
		follow       = fs.Bool("follow", false, "keep reading until the job ends")
		reason       = fs.String("reason", "", "why the build or job is canceled")
		fields       = fieldsFlag{}
	)
	fs.Var(fields, "field", "a field's value, key=value; repeatable")
	// Flags may also follow the argument.
	if err := fs.Parse(args[1:]); err != nil || fs.NArg() < 1 {
		_, _ = fmt.Fprintln(stderr, usage)
		return 2
	}
	arg := fs.Arg(0)
	if err := fs.Parse(fs.Args()[1:]); err != nil || fs.NArg() != 0 {
		_, _ = fmt.Fprintln(stderr, usage)
		return 2
	}
	switch args[0] {
	case "submit":
		err = c.submit(ctx, stdout, devroute.SubmitRequest{Pipeline: *pipelineSlug, Branch: *branch, Commit: *commit, Message: *message}, arg)
	case "status":
		err = c.status(ctx, stdout, arg)
	case "wait":
		err = c.wait(ctx, stdout, arg)
	case "logs":
		err = c.logs(ctx, stdout, arg, *follow)
	case "cancel":
		err = c.cancel(ctx, stdout, arg, *reason)
	case "unblock":
		err = c.unblock(ctx, stdout, arg, fields)
	default:
		_, _ = fmt.Fprintln(stderr, usage)
		return 2
	}
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "thresh-dev:", err)
		return 1
	}
	return 0
}

type client struct {
	base  string
	token string
	http  *http.Client
}

func newClient(getenv func(string) string) (*client, error) {
	c := &client{base: getenv("THRESH_GATEWAY_URL"), token: getenv("THRESH_DEV_TOKEN"), http: &http.Client{Timeout: 30 * time.Second}}
	if c.token == "" {
		c.token = DefaultToken
	}
	if c.base == "" {
		root, err := devstack.Root()
		if err != nil {
			return nil, err
		}
		project := getenv("THRESH_PROJECT")
		if project == "" {
			if project, err = devstack.Current(root); err != nil {
				return nil, fmt.Errorf("no THRESH_GATEWAY_URL, THRESH_PROJECT or current stack: %w", err)
			}
		}
		e, err := devstack.Load(root, project)
		if err != nil {
			return nil, err
		}
		c.base = e.Gateway
	}
	c.base = strings.TrimSuffix(c.base, "/")
	return c, nil
}

// bootstrap issues a native API token straight into the local stack's
// table and prints it, once: the first operator token, which nothing
// else can issue (docs/security.md "Native API token").
func bootstrap(ctx context.Context, args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("bootstrap-token", flag.ContinueOnError)
	fs.SetOutput(stderr)
	scopes := fs.String("scopes", "operate", "the token's scope: read, submit or operate")
	description := fs.String("description", "bootstrap operator token", "who or what uses the token")
	var pipelines []string
	fs.Func("pipeline", "restrict the token to the pipeline with this slug; repeat for more", func(slug string) error {
		pipelines = append(pipelines, slug)
		return nil
	})
	if err := fs.Parse(args); err != nil || fs.NArg() != 0 {
		_, _ = fmt.Fprintln(stderr, usage)
		return 2
	}
	scope, err := apitoken.ParseScope(*scopes)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "thresh-dev:", err)
		return 2
	}
	tokens, err := openTokens(ctx, getenv)
	if err == nil {
		var bearer string
		if _, bearer, err = tokens.Issue(ctx, apitoken.Token{Description: *description, Scope: scope, Pipelines: pipelines}, nil); err == nil {
			_, err = fmt.Fprintln(stdout, bearer)
		}
	}
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "thresh-dev:", err)
		return 1
	}
	return 0
}

// stackTokens opens the table of the local stack THRESH_PROJECT, or the
// current one, through its DynamoDB endpoint and the stack's fixed
// credentials, so it never reaches AWS.
func stackTokens(ctx context.Context, getenv func(string) string) (*apitoken.Service, error) {
	root, err := devstack.Root()
	if err != nil {
		return nil, err
	}
	project := getenv("THRESH_PROJECT")
	if project == "" {
		if project, err = devstack.Current(root); err != nil {
			return nil, fmt.Errorf("no THRESH_PROJECT or current stack: %w", err)
		}
	}
	e, err := devstack.Load(root, project)
	if err != nil {
		return nil, err
	}
	endpoint, err := localEndpoint(e.DynamoDB)
	if err != nil {
		return nil, fmt.Errorf("stack %s: %w", project, err)
	}
	for k, v := range map[string]string{
		"AWS_REGION": devstack.Region, "AWS_ACCESS_KEY_ID": devstack.AccessKeyID, "AWS_SECRET_ACCESS_KEY": devstack.SecretAccessKey,
	} {
		if err := os.Setenv(k, v); err != nil {
			return nil, err
		}
	}
	t, err := store.Open(ctx, store.Options{Table: defs.Thresh.Name, Endpoint: endpoint})
	if err != nil {
		return nil, err
	}
	return &apitoken.Service{Store: items.APITokens{Table: t}, NewID: func() string { return ids.ULID(time.Now()) }}, nil
}

// localEndpoint returns endpoint when it is a loopback URL, as a local
// stack's are, and refuses anything else, an empty one included, which
// would send the SDK to AWS.
func localEndpoint(endpoint string) (string, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Host == "" {
		return "", fmt.Errorf("no DynamoDB endpoint recorded: %q", endpoint)
	}
	if u.Hostname() != "localhost" {
		if ip := net.ParseIP(u.Hostname()); ip == nil || !ip.IsLoopback() {
			return "", fmt.Errorf("DynamoDB endpoint %s isn't a local stack's", endpoint)
		}
	}
	return endpoint, nil
}

// do sends a request to the route and returns its body and headers,
// refusing any status but want.
func (c *client) do(ctx context.Context, method, path string, body any, want int) ([]byte, http.Header, error) {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, nil, err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+devroute.Prefix+path, rd)
	if err != nil {
		return nil, nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	res, err := c.http.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = res.Body.Close() }()
	b, err := io.ReadAll(res.Body)
	if err != nil {
		return nil, nil, err
	}
	if res.StatusCode != want {
		msg := method + " " + path + ": " + res.Status
		var e devroute.Error
		if json.Unmarshal(b, &e) == nil && e.Error != "" {
			msg += ": " + e.Error
		}
		return nil, nil, &statusError{status: res.StatusCode, msg: msg}
	}
	return b, res.Header, nil
}

func (c *client) submit(ctx context.Context, w io.Writer, req devroute.SubmitRequest, file string) error {
	yaml, err := os.ReadFile(file)
	if err != nil {
		return err
	}
	req.YAML = string(yaml)
	b, _, err := c.do(ctx, http.MethodPost, "builds", req, http.StatusCreated)
	if err != nil {
		return err
	}
	var out devroute.SubmitResponse
	if err := json.Unmarshal(b, &out); err != nil {
		return err
	}
	_, err = fmt.Fprintln(w, out.BuildID)
	return err
}

func (c *client) build(ctx context.Context, id string) (devroute.BuildResponse, error) {
	var out devroute.BuildResponse
	b, _, err := c.do(ctx, http.MethodGet, "builds/"+id, nil, http.StatusOK)
	if err != nil {
		return out, err
	}
	return out, json.Unmarshal(b, &out)
}

func (c *client) status(ctx context.Context, w io.Writer, id string) error {
	b, err := c.build(ctx, id)
	if err != nil {
		return err
	}
	return printBuild(w, b)
}

func printBuild(w io.Writer, b devroute.BuildResponse) error {
	if _, err := fmt.Fprintf(w, "build %s %s\n", b.BuildID, b.State); err != nil {
		return err
	}
	for _, j := range b.Jobs {
		line := fmt.Sprintf("  job %s %s", j.ID, j.State)
		if j.ExitStatus != "" {
			line += " exit " + j.ExitStatus
		}
		if _, err := fmt.Fprintln(w, line); err != nil {
			return err
		}
	}
	return nil
}

// buildEnded is the build states that are final.
var buildEnded = map[string]bool{"passed": true, "failed": true, "canceled": true, "skipped": true, "not_run": true}

// wait polls the build until it ends, prints it, and fails unless it
// passed.
func (c *client) wait(ctx context.Context, w io.Writer, id string) error {
	for {
		b, err := c.build(ctx, id)
		if err != nil {
			return err
		}
		if buildEnded[b.State] {
			if err := printBuild(w, b); err != nil {
				return err
			}
			if b.State != "passed" {
				return fmt.Errorf("build %s %s", id, b.State)
			}
			return nil
		}
		if err := sleep(ctx); err != nil {
			return err
		}
	}
}

// jobEnded is the job states that are final.
var jobEnded = map[string]bool{
	"finished": true, "canceled": true, "timed_out": true, "skipped": true, "broken": true, "expired": true, "lost": true,
}

// logs prints the job's log; with follow, it keeps reading until the job
// has ended and its log is read through.
func (c *client) logs(ctx context.Context, w io.Writer, id string, follow bool) error {
	var (
		offset uint64
		// cursor resumes at offset without searching for it.
		cursor string
		// ended is set once the job has ended: one more read through
		// takes what it uploaded before its finish.
		ended bool
	)
	for {
		q := "offset=" + strconv.FormatUint(offset, 10)
		if cursor != "" {
			q = "cursor=" + url.QueryEscape(cursor)
		}
		b, h, err := c.do(ctx, http.MethodGet, "jobs/"+id+"/log?"+q, nil, http.StatusOK)
		if err != nil {
			return err
		}
		if _, err := w.Write(b); err != nil {
			return err
		}
		if next, err := strconv.ParseUint(h.Get(devroute.HeaderNextOffset), 10, 64); err == nil {
			offset = next
		}
		cursor = h.Get(devroute.HeaderCursor)
		if len(b) > 0 {
			continue
		}
		if !follow || ended {
			return nil
		}
		jb, _, err := c.do(ctx, http.MethodGet, "jobs/"+id, nil, http.StatusOK)
		if err != nil {
			return err
		}
		var j devroute.Job
		if err := json.Unmarshal(jb, &j); err != nil {
			return err
		}
		if ended = jobEnded[j.State]; ended {
			continue
		}
		if err := sleep(ctx); err != nil {
			return err
		}
	}
}

// fieldsFlag collects -field key=value flags.
type fieldsFlag map[string]string

func (f fieldsFlag) String() string { return "" }

func (f fieldsFlag) Set(v string) error {
	k, val, ok := strings.Cut(v, "=")
	if !ok || k == "" {
		return fmt.Errorf("%q isn't key=value", v)
	}
	f[k] = val
	return nil
}

// cancel cancels build or job id, whichever it names.
func (c *client) cancel(ctx context.Context, w io.Writer, id, reason string) error {
	req := devroute.CancelRequest{Reason: reason}
	_, _, err := c.do(ctx, http.MethodPost, "builds/"+url.PathEscape(id)+"/cancel", req, http.StatusNoContent)
	if se := (*statusError)(nil); errors.As(err, &se) && se.status == http.StatusNotFound {
		_, _, err = c.do(ctx, http.MethodPost, "jobs/"+url.PathEscape(id)+"/cancel", req, http.StatusNoContent)
	}
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(w, "canceled", id)
	return err
}

// unblock unblocks job id with fields.
func (c *client) unblock(ctx context.Context, w io.Writer, id string, fields map[string]string) error {
	_, _, err := c.do(ctx, http.MethodPost, "jobs/"+url.PathEscape(id)+"/unblock", devroute.UnblockRequest{Fields: fields}, http.StatusNoContent)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(w, "unblocked", id)
	return err
}

func sleep(ctx context.Context) error {
	t := time.NewTimer(poll)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return errors.New("interrupted")
	case <-t.C:
		return nil
	}
}
