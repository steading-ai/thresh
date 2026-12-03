package s3spike

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"net/url"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

// storeAlias is the store's name on the spike's Docker network, so the
// presigned URLs say http://store:<port>.
const storeAlias = "store"

// harness is one started candidate: its network, its container, and a
// client that reaches it from the host.
type harness struct {
	c         Candidate
	network   string
	container string
	// local is the host:port the store's port is published on.
	local  string
	signer signer
	http   *http.Client
}

func docker(ctx context.Context, args ...string) (string, error) {
	out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
	if err != nil {
		return string(out), fmt.Errorf("docker %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return string(out), nil
}

func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// start runs c on a fresh network and waits until it answers HTTP, then
// sets it up. stop removes the container and the network.
func start(ctx context.Context, c Candidate, dir string) (h *harness, stop func(), err error) {
	h = &harness{c: c, network: "s3spike-" + randomHex(4), http: &http.Client{Timeout: 30 * time.Second}}
	var cleanups []func()
	stop = func() {
		for i := len(cleanups) - 1; i >= 0; i-- {
			cleanups[i]()
		}
	}
	defer func() {
		if err != nil {
			stop()
		}
	}()
	if _, err = docker(ctx, "network", "create", h.network); err != nil {
		return nil, nil, err
	}
	cleanups = append(cleanups, func() { _, _ = docker(context.Background(), "network", "rm", h.network) })

	cr := newCreds()
	flags, cmd, err := c.start(dir, cr)
	if err != nil {
		return nil, nil, err
	}
	args := append([]string{
		"run", "-d", "--rm", "--network", h.network, "--network-alias", storeAlias,
		"-p", "127.0.0.1::" + strconv.Itoa(c.Port),
	}, flags...)
	args = append(append(args, c.Image), cmd...)
	id, err := docker(ctx, args...)
	if err != nil {
		return nil, nil, err
	}
	h.container = strings.TrimSpace(id)
	cleanups = append(cleanups, func() { _, _ = docker(context.Background(), "rm", "-f", h.container) })

	port, err := docker(ctx, "port", h.container, strconv.Itoa(c.Port)+"/tcp")
	if err != nil {
		return nil, nil, err
	}
	h.local = strings.TrimSpace(strings.Split(port, "\n")[0])
	h.signer = signer{
		access: cr.access, secret: cr.secret, region: region,
		host: storeAlias + ":" + strconv.Itoa(c.Port), now: time.Now,
	}

	if err = h.waitHTTP(ctx); err != nil {
		return nil, nil, err
	}
	if err = c.setup(ctx, h); err != nil {
		return nil, nil, fmt.Errorf("setting up %s: %w\n%s", c.Name, err, h.logs())
	}
	return h, stop, nil
}

func (h *harness) logs() string {
	out, _ := docker(context.Background(), "logs", "--tail", "40", h.container)
	return out
}

func (h *harness) exec(ctx context.Context, args ...string) (string, error) {
	return docker(ctx, append([]string{"exec", h.container}, args...)...)
}

func (h *harness) waitHTTP(ctx context.Context) error {
	deadline := time.Now().Add(90 * time.Second)
	for {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+h.local+"/", nil)
		resp, err := h.http.Do(req)
		if err == nil {
			_ = resp.Body.Close()
			// Garage answers before its layout exists; setup handles that.
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%s never answered on %s: %w\n%s", h.c.Name, h.local, err, h.logs())
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// do sends a presigned request from the host: it dials the published port
// but keeps the Host header the signature covers.
func (h *harness) do(ctx context.Context, method, presigned string, body []byte, contentType string) (*http.Response, []byte, error) {
	u, err := url.Parse(presigned)
	if err != nil {
		return nil, nil, err
	}
	signedHost := u.Host
	u.Host = h.local
	req, err := http.NewRequestWithContext(ctx, method, u.String(), bytes.NewReader(body))
	if err != nil {
		return nil, nil, err
	}
	req.Host = signedHost
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := h.http.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	return resp, data, err
}

func (h *harness) createBucket(ctx context.Context) error {
	resp, body, err := h.do(ctx, http.MethodPut, h.signer.presign(http.MethodPut, "/"+bucket, nil, time.Minute), nil, "")
	if err != nil {
		return err
	}
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("create bucket: %s: %s", resp.Status, body)
	}
	return nil
}

// createMultipart starts a multipart upload of key and returns its ID.
func (h *harness) createMultipart(ctx context.Context, key string) (string, error) {
	u := h.signer.presign(http.MethodPost, "/"+bucket+"/"+key, url.Values{"uploads": {""}}, time.Minute)
	resp, body, err := h.do(ctx, http.MethodPost, u, nil, "")
	if err != nil {
		return "", err
	}
	if resp.StatusCode/100 != 2 {
		return "", fmt.Errorf("create multipart upload: %s: %s", resp.Status, body)
	}
	var out struct {
		UploadID string `xml:"UploadId"`
	}
	if err := xml.Unmarshal(body, &out); err != nil || out.UploadID == "" {
		return "", fmt.Errorf("create multipart upload: no UploadId in %q: %w", body, err)
	}
	return out.UploadID, nil
}

// completedPart is one part as the agent reports it (JSON) and as
// CompleteMultipartUpload takes it (XML).
type completedPart struct {
	PartNumber int    `json:"part_number" xml:"PartNumber"`
	ETag       string `json:"etag" xml:"ETag"`
}

func (h *harness) completeMultipart(ctx context.Context, key, uploadID string, parts []completedPart) error {
	body, err := xml.Marshal(struct {
		XMLName xml.Name        `xml:"CompleteMultipartUpload"`
		Parts   []completedPart `xml:"Part"`
	}{Parts: parts})
	if err != nil {
		return err
	}
	u := h.signer.presign(http.MethodPost, "/"+bucket+"/"+key, url.Values{"uploadId": {uploadID}}, time.Minute)
	resp, out, err := h.do(ctx, http.MethodPost, u, body, "application/xml")
	if err != nil {
		return err
	}
	// S3 can report a failed completion inside a 200.
	if resp.StatusCode/100 != 2 || bytes.Contains(out, []byte("<Error>")) {
		return fmt.Errorf("complete multipart upload: %s: %s", resp.Status, out)
	}
	return nil
}

// size is the stored size of key, from a presigned HEAD.
func (h *harness) size(ctx context.Context, key string) (int64, error) {
	resp, _, err := h.do(ctx, http.MethodHead, h.signer.presign(http.MethodHead, "/"+bucket+"/"+key, nil, time.Minute), nil, "")
	if err != nil {
		return 0, err
	}
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("head %s: %s", key, resp.Status)
	}
	return resp.ContentLength, nil
}

// Refusal is one request a faithful store must refuse, and what the
// candidate answered.
type Refusal struct {
	Name    string
	Refused bool
	Answer  string
}

// refusals sends the requests AWS refuses and Thresh relies on being
// refused: its isolation rests on presigned URLs and POST policies
// (docs/security.md).
func (h *harness) refusals(ctx context.Context) []Refusal {
	key := "/" + bucket + "/refusals/object"
	answer := func(name string, resp *http.Response, body []byte, err error) Refusal {
		if err != nil {
			return Refusal{Name: name, Answer: err.Error()}
		}
		return Refusal{Name: name, Refused: resp.StatusCode/100 == 4, Answer: resp.Status + ": " + firstLine(string(body))}
	}
	var out []Refusal

	ok, ans, err := h.lengthRangeEnforced(ctx)
	if err != nil {
		ans = err.Error()
	}
	out = append(out, Refusal{Name: "POST over content-length-range", Refused: ok, Answer: ans})

	u := h.signer.presign(http.MethodPut, key, nil, time.Minute)
	tampered := u[:len(u)-1] + map[bool]string{true: "1", false: "0"}[u[len(u)-1] == '0']
	resp, body, err := h.do(ctx, http.MethodPut, tampered, []byte("x"), "")
	out = append(out, answer("PUT with a tampered signature", resp, body, err))

	old := h.signer
	old.now = func() time.Time { return time.Now().Add(-2 * time.Hour) }
	resp, body, err = h.do(ctx, http.MethodPut, old.presign(http.MethodPut, key, nil, time.Minute), []byte("x"), "")
	out = append(out, answer("PUT with an expired URL", resp, body, err))

	resp, body, err = h.do(ctx, http.MethodGet, h.signer.presign(http.MethodPut, key, nil, time.Minute), nil, "")
	out = append(out, answer("GET with a URL presigned for PUT", resp, body, err))

	resp, body, err = h.postForm(ctx, "allowed/", "elsewhere/object", 10, 5)
	out = append(out, answer("POST of a key outside the policy prefix", resp, body, err))
	return out
}

func firstLine(s string) string {
	s = strings.TrimSpace(s)
	if i := strings.Index(s, "<Message>"); i >= 0 {
		s = s[i+len("<Message>"):]
		if j := strings.Index(s, "</Message>"); j >= 0 {
			s = s[:j]
		}
	}
	line, _, _ := strings.Cut(s, "\n")
	return line
}

// postForm posts size bytes as key under a policy for keyPrefix and
// maxSize.
func (h *harness) postForm(ctx context.Context, keyPrefix, key string, maxSize int64, size int) (*http.Response, []byte, error) {
	fields := h.signer.postPolicy(bucket, keyPrefix, maxSize, time.Minute)
	fields["key"] = key
	var body bytes.Buffer
	w := multipart.NewWriter(&body)
	for k, v := range fields {
		if err := w.WriteField(k, v); err != nil {
			return nil, nil, err
		}
	}
	part, err := w.CreateFormFile("file", "object")
	if err != nil {
		return nil, nil, err
	}
	if _, err := part.Write(bytes.Repeat([]byte("x"), size)); err != nil {
		return nil, nil, err
	}
	if err := w.Close(); err != nil {
		return nil, nil, err
	}
	return h.do(ctx, http.MethodPost, "http://"+h.signer.host+"/"+bucket, body.Bytes(), w.FormDataContentType())
}

// lengthRangeEnforced posts a body larger than a POST policy's
// content-length-range allows, and reports whether the store refused it.
func (h *harness) lengthRangeEnforced(ctx context.Context) (bool, string, error) {
	resp, out, err := h.postForm(ctx, "range-check/", "range-check/too-big", 10, 100)
	if err != nil {
		return false, "", err
	}
	return resp.StatusCode/100 == 4, resp.Status + ": " + firstLine(string(out)), nil
}

// listen opens the stub's listener on every interface, so containers
// reach it through host.docker.internal.
func listen() (net.Listener, error) {
	l, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		return nil, errors.Join(errors.New("stub listener"), err)
	}
	return l, nil
}
