package e2e_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// cutter forwards TCP connections to the stack's gateway, and on cut
// closes every connection it holds, as a network failure would, so a
// stream breaks off mid-way.
type cutter struct {
	ln    net.Listener
	mu    sync.Mutex
	conns map[net.Conn]bool
}

// newCutter listens on a free port of this host until the spec ends.
func newCutter() *cutter {
	GinkgoHelper()
	gateway, err := url.Parse(s.Endpoints.Gateway)
	Expect(err).NotTo(HaveOccurred())
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	Expect(err).NotTo(HaveOccurred())
	c := &cutter{ln: ln, conns: map[net.Conn]bool{}}
	DeferCleanup(func() {
		_ = ln.Close()
		c.cut()
	})
	go func() {
		for {
			in, err := ln.Accept()
			if err != nil {
				return
			}
			out, err := net.Dial("tcp", gateway.Host)
			if err != nil {
				_ = in.Close()
				continue
			}
			c.mu.Lock()
			c.conns[in], c.conns[out] = true, true
			c.mu.Unlock()
			go c.pipe(in, out)
			go c.pipe(out, in)
		}
	}()
	return c
}

// pipe copies from one connection to the other until either closes.
func (c *cutter) pipe(dst, src net.Conn) {
	_, _ = io.Copy(dst, src)
	_ = dst.Close()
	_ = src.Close()
	c.mu.Lock()
	delete(c.conns, dst)
	delete(c.conns, src)
	c.mu.Unlock()
}

// endpoint is the URL that reaches the gateway through the cutter.
func (c *cutter) endpoint() string { return "http://" + c.ln.Addr().String() }

// cut closes every connection the cutter holds and returns how many.
func (c *cutter) cut() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	for conn := range c.conns {
		_ = conn.Close()
	}
	n := len(c.conns)
	clear(c.conns)
	return n
}

// refusal is what a surface reports for a call the API refused.
type refusal struct {
	Reason   string `json:"reason"`
	NextStep string `json:"next_step"`
}

// surface is one way to call the native API with one token: the
// generated command line or the generated MCP server. Requests and
// responses are the API's messages as JSON.
type surface interface {
	// call calls a unary tool and returns its response, or the refusal.
	call(ctx context.Context, tool string, req map[string]any) (map[string]any, *refusal)
	// watch reads one stream of a Watch tool and returns the messages it
	// delivered and the cursor after them, or after if it delivered none;
	// an error says the stream broke off.
	watch(ctx context.Context, tool string, req map[string]any, after string) ([]map[string]any, string, error)
	// tail follows a job's log until the job has ended, calling cut once
	// line 0300 has arrived until a stream has broken off, and returns
	// every byte it read.
	tail(ctx context.Context, job string, cut func()) []byte
}

// toolCommands is the generated command (docs/cli.md) of each MCP tool
// (docs/mcp.md) the milestone uses.
var toolCommands = map[string][]string{
	"create_token":              {"token", "create"},
	"list_tokens":               {"tokens", "list"},
	"list_clusters":             {"clusters", "list"},
	"get_pipeline":              {"pipeline", "get"},
	"create_cluster":            {"cluster", "create"},
	"create_queue":              {"queue", "create"},
	"list_queues":               {"queues", "list"},
	"set_limits":                {"limits", "set"},
	"get_limits":                {"limits", "get"},
	"get_usage":                 {"usage", "get"},
	"create_pipeline":           {"pipeline", "create"},
	"submit_build":              {"build", "submit"},
	"get_build":                 {"build", "get"},
	"list_builds":               {"builds", "list"},
	"cancel_build":              {"build", "cancel"},
	"list_jobs":                 {"jobs", "list"},
	"get_job":                   {"job", "get"},
	"unblock_job":               {"job", "unblock"},
	"retry_job":                 {"job", "retry"},
	"get_log":                   {"log", "get"},
	"watch_events":              {"events", "watch"},
	"list_artifacts":            {"artifacts", "list"},
	"get_artifact_download_url": {"artifact-download-url", "get"},
	"list_environments":         {"environments", "list"},
	"get_environment":           {"environment", "get"},
	"terminate_environment":     {"environment", "terminate"},
}

// cli runs the thresh binary with one token, through the cutter.
type cli struct{ endpoint, token string }

func (c cli) command(ctx context.Context, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, filepath.Join(s.Bin, "thresh"), args...)
	cmd.Env = append(os.Environ(), "THRESH_ENDPOINT="+c.endpoint, "THRESH_TOKEN="+c.token)
	return cmd
}

// run runs the tool's command with req as its --file, and returns its
// exit code, stdout and stderr.
func (c cli) run(ctx context.Context, tool string, req map[string]any) (int, []byte, []byte) {
	GinkgoHelper()
	args, ok := toolCommands[tool]
	Expect(ok).To(BeTrue(), "no command for %s", tool)
	body, err := json.Marshal(req)
	Expect(err).NotTo(HaveOccurred())
	args = append(args, "--file", "-")
	if tool == "create_token" {
		// thresh token create is handwritten, with flags of its own and
		// no --file (docs/cli.md).
		args = []string{
			"token", "create", "--description", text(req, "token", "description"),
			"--scope", strings.ToLower(strings.TrimPrefix(text(req, "token", "scope"), "SCOPE_")),
		}
	}
	cmd := c.command(ctx, append(args, "-o", "json")...)
	var stdout, stderr bytes.Buffer
	cmd.Stdin, cmd.Stdout, cmd.Stderr = bytes.NewReader(body), &stdout, &stderr
	err = cmd.Run()
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		return exit.ExitCode(), stdout.Bytes(), stderr.Bytes()
	}
	Expect(err).NotTo(HaveOccurred())
	return 0, stdout.Bytes(), stderr.Bytes()
}

func (c cli) call(ctx context.Context, tool string, req map[string]any) (map[string]any, *refusal) {
	GinkgoHelper()
	code, stdout, stderr := c.run(ctx, tool, req)
	switch code {
	case 0:
		return object(stdout), nil
	case 1:
		var r refusal
		Expect(json.Unmarshal(stderr, &r)).To(Succeed(), string(stderr))
		Expect(r.Reason).NotTo(BeEmpty(), string(stderr))
		return nil, &r
	}
	Fail("thresh " + strings.Join(toolCommands[tool], " ") + " exited " + strconv.Itoa(code) + ": " + string(stderr))
	return nil, nil
}

func (c cli) watch(ctx context.Context, tool string, req map[string]any, after string) ([]map[string]any, string, error) {
	GinkgoHelper()
	code, stdout, stderr := c.run(ctx, tool, with(req, "after", after))
	var got []map[string]any
	for line := range bytes.Lines(stdout) {
		m := object(line)
		got = append(got, m)
		after = text(m, "cursor")
	}
	if code != 0 {
		return got, after, errors.New(string(stderr))
	}
	return got, after, nil
}

// tail runs thresh log watch, which resumes after a disconnect itself
// and says so on stderr. A cut can fall between two of its streams, when
// it holds only idle connections, so from line 0300 it cuts again every
// 50 lines, about a second, until it has said a stream broke off.
func (c cli) tail(ctx context.Context, job string, cut func()) []byte {
	GinkgoHelper()
	// Text mode, the log's own bytes, is the default only on a terminal.
	cmd := c.command(ctx, "log", "watch", job, "-o", "text")
	var stderr syncBuffer
	cmd.Stderr = &stderr
	out, err := cmd.StdoutPipe()
	Expect(err).NotTo(HaveOccurred())
	Expect(cmd.Start()).To(Succeed())
	const brokeOff = "broke off at byte"
	var got []byte
	r := bufio.NewReader(out)
	sinceCut := -1
	for {
		line, err := r.ReadBytes('\n')
		got = append(got, line...)
		if sinceCut >= 0 {
			sinceCut++
		}
		if bytes.Contains(got, []byte("line 0300")) && !strings.Contains(stderr.String(), brokeOff) && (sinceCut < 0 || sinceCut >= 50) {
			Expect(got).NotTo(ContainSubstring("line 0900"), "a cut broke a stream off while the job was printing: %s", stderr.String())
			cut()
			sinceCut = 0
		}
		if errors.Is(err, io.EOF) {
			break
		}
		Expect(err).NotTo(HaveOccurred())
	}
	Expect(cmd.Wait()).To(Succeed(), stderr.String())
	Expect(strings.Count(stderr.String(), brokeOff)).To(BeNumerically(">=", 1), "log watch resumed a stream the cut broke off")
	return got
}

// syncBuffer is a bytes.Buffer a process writes while a spec reads it.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// mcpServer is a thresh mcp serve --stdio process with one token, through
// the cutter, and an MCP client session with it.
type mcpServer struct{ session *mcp.ClientSession }

// newMCPServer starts the server and connects to it until the spec ends.
func newMCPServer(ctx context.Context, endpoint, token string) mcpServer {
	GinkgoHelper()
	cmd := exec.Command(filepath.Join(s.Bin, "thresh"), "mcp", "serve", "--stdio")
	cmd.Env = append(os.Environ(), "THRESH_ENDPOINT="+endpoint, "THRESH_TOKEN="+token)
	cmd.Stderr = GinkgoWriter
	c := mcp.NewClient(&mcp.Implementation{Name: "test/e2e m5_test.go", Version: "v0"}, nil)
	session, err := c.Connect(ctx, &mcp.CommandTransport{Command: cmd}, nil)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(session.Close)
	return mcpServer{session}
}

// result calls a tool and returns its one line of text and whether the
// call failed.
func (m mcpServer) result(ctx context.Context, tool string, req map[string]any) (string, bool) {
	GinkgoHelper()
	res, err := m.session.CallTool(ctx, &mcp.CallToolParams{Name: tool, Arguments: req})
	Expect(err).NotTo(HaveOccurred())
	Expect(res.Content).To(HaveLen(1))
	t, ok := res.Content[0].(*mcp.TextContent)
	Expect(ok).To(BeTrue())
	Expect(t.Text).NotTo(ContainSubstring("\n"), "one line of JSON")
	return t.Text, res.IsError
}

func (m mcpServer) call(ctx context.Context, tool string, req map[string]any) (map[string]any, *refusal) {
	GinkgoHelper()
	out, failed := m.result(ctx, tool, req)
	if failed {
		var r refusal
		Expect(json.Unmarshal([]byte(out), &r)).To(Succeed(), out)
		Expect(r.Reason).NotTo(BeEmpty(), out)
		return nil, &r
	}
	return object([]byte(out)), nil
}

// watch makes one call of a streaming tool, which collects up to its
// bound of messages; a call the stream broke off delivers none.
func (m mcpServer) watch(ctx context.Context, tool string, req map[string]any, after string) ([]map[string]any, string, error) {
	GinkgoHelper()
	out, failed := m.result(ctx, tool, with(req, "after", after))
	if failed {
		return nil, after, errors.New(out)
	}
	var res struct {
		Messages []map[string]any `json:"messages"`
		Cursor   string           `json:"cursor"`
	}
	Expect(json.Unmarshal([]byte(out), &res)).To(Succeed(), out)
	if res.Cursor != "" {
		after = res.Cursor
	}
	return res.Messages, after, nil
}

// tail calls watch_log until the job has ended and its log is complete,
// cutting the connection under one call once line 0300 has arrived.
func (m mcpServer) tail(ctx context.Context, job string, cut func()) []byte {
	GinkgoHelper()
	var got []byte
	next, after, broken := int64(0), "", false
	for {
		var timer *time.Timer
		if !broken && bytes.Contains(got, []byte("line 0300")) {
			timer = time.AfterFunc(500*time.Millisecond, cut)
		}
		msgs, cursor, err := m.watch(ctx, "watch_log", map[string]any{"job_id": job}, after)
		if timer != nil {
			timer.Stop()
		}
		if err != nil {
			Expect(timer).NotTo(BeNil(), "only the cut breaks a stream off: %v", err)
			broken = true
			continue
		}
		for _, msg := range msgs {
			content := bytesOf(msg, "content")
			if len(content) > 0 {
				Expect(number(msg, "offset")).To(Equal(next), "bytes arrive in order with none missed or repeated")
				got = append(got, content...)
				next += int64(len(content))
			}
		}
		after = cursor
		if len(msgs) == 0 {
			r, refused := m.call(ctx, "get_log", map[string]any{"job_id": job, "offset": next, "max_bytes": 1})
			Expect(refused).To(BeNil())
			if r["complete"] == true {
				Expect(broken).To(BeTrue(), "the cut broke a call off")
				return got
			}
		}
	}
}

// object decodes one JSON object.
func object(b []byte) map[string]any {
	GinkgoHelper()
	var m map[string]any
	Expect(json.Unmarshal(b, &m)).To(Succeed(), string(b))
	return m
}

// with returns req with key set to v, unless v is empty.
func with(req map[string]any, key, v string) map[string]any {
	out := map[string]any{}
	for k, x := range req {
		out[k] = x
	}
	if v != "" {
		out[key] = v
	}
	return out
}

// field returns the value at a path of keys in a decoded message, or nil.
func field(m map[string]any, path ...string) any {
	var v any = m
	for _, k := range path {
		o, ok := v.(map[string]any)
		if !ok {
			return nil
		}
		v = o[k]
	}
	return v
}

// text returns the string at a path, or "".
func text(m map[string]any, path ...string) string {
	s, _ := field(m, path...).(string)
	return s
}

// enumPrefix is the prefix of an enum value's full name, which a surface
// may write instead of the short one.
var enumPrefix = regexp.MustCompile(`^(job_state|build_state|environment_state|limit_scope|job_type|scope)_`)

// enum returns the enum value at a path by its short, lowercase name,
// such as "running" for JOB_STATE_RUNNING, however the surface wrote it.
func enum(m map[string]any, path ...string) string {
	return enumPrefix.ReplaceAllString(strings.ToLower(text(m, path...)), "")
}

// number returns the integer at a path, which protobuf's JSON writes as a
// string for 64 bits and a number otherwise.
func number(m map[string]any, path ...string) int64 {
	GinkgoHelper()
	switch v := field(m, path...).(type) {
	case nil:
		return 0
	case float64:
		return int64(v)
	case string:
		n, err := strconv.ParseInt(v, 10, 64)
		Expect(err).NotTo(HaveOccurred())
		return n
	}
	Fail("not a number at " + strings.Join(path, "."))
	return 0
}

// bytesOf returns the bytes field at a path, which protobuf's JSON writes
// in base64.
func bytesOf(m map[string]any, path ...string) []byte {
	GinkgoHelper()
	b, err := base64.StdEncoding.DecodeString(text(m, path...))
	Expect(err).NotTo(HaveOccurred())
	return b
}

// list returns the objects of the array at a path.
func list(m map[string]any, path ...string) []map[string]any {
	a, _ := field(m, path...).([]any)
	out := make([]map[string]any, 0, len(a))
	for _, v := range a {
		if o, ok := v.(map[string]any); ok {
			out = append(out, o)
		}
	}
	return out
}
