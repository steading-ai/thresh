package s3spike

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// FormResult is one upload form's outcome against a candidate.
type FormResult struct {
	Form     Form
	Upload   bool
	Download bool
	// Log is the agent's output and the stub's errors when anything failed.
	Log string
}

// Result is one candidate's outcome.
type Result struct {
	Candidate Candidate
	// StartErr is set when the store couldn't be started or set up.
	StartErr error
	Forms    []FormResult
	// Refusals are the requests the store must refuse.
	Refusals []Refusal
	// Ready is how long the store took from docker run to set up.
	Ready time.Duration
	// ImageSize is the image's size on disk, as docker reports it.
	ImageSize string
}

// Passed reports whether every form uploaded and downloaded.
func (r Result) Passed() bool {
	if r.StartErr != nil || len(r.Forms) != len(Forms) {
		return false
	}
	for _, f := range r.Forms {
		if !f.Upload || !f.Download {
			return false
		}
	}
	return true
}

// artifactSize is the size of each uploaded file: two multipart parts.
const artifactSize = 2*partSize + 12345

// Run starts c, then drives the agent in agentImage through every form.
// dir holds the candidate's config files.
func Run(ctx context.Context, c Candidate, agentImage, dir string) Result {
	res := Result{Candidate: c}
	if out, err := docker(ctx, "image", "inspect", "--format", "{{.Size}}", c.Image); err == nil {
		if n, err := strconv.ParseInt(strings.TrimSpace(out), 10, 64); err == nil {
			res.ImageSize = fmt.Sprintf("%d MB", n/1_000_000)
		}
	}
	began := time.Now()
	h, stop, err := start(ctx, c, dir)
	if err != nil {
		res.StartErr = err
		return res
	}
	defer stop()
	res.Ready = time.Since(began)
	res.Refusals = h.refusals(ctx)
	for _, f := range Forms {
		res.Forms = append(res.Forms, runForm(ctx, h, f, agentImage))
	}
	return res
}

// tail keeps the last n lines of s.
func tail(s string, n int) string {
	lines := strings.Split(s, "\n")
	if len(lines) > n {
		lines = append([]string{"..."}, lines[len(lines)-n:]...)
	}
	return strings.Join(lines, "\n")
}

func runForm(ctx context.Context, h *harness, f Form, agentImage string) FormResult {
	st := &stub{h: h, form: f, artifacts: map[string]*stubArtifact{}}
	l, err := listen()
	if err != nil {
		return FormResult{Form: f, Log: err.Error()}
	}
	srv := &http.Server{Handler: st, ReadHeaderTimeout: 10 * time.Second}
	go func() { _ = srv.Serve(l) }()
	defer func() { _ = srv.Close() }()
	port := strconv.Itoa(l.Addr().(*net.TCPAddr).Port)

	ctx, cancel := context.WithTimeout(ctx, 4*time.Minute)
	defer cancel()
	script := `set -eu
cd "$HOME"
head -c ` + strconv.Itoa(artifactSize) + ` /dev/urandom > artifact.bin
echo "uploaded $(sha256sum artifact.bin | cut -d' ' -f1)"
buildkite-agent artifact upload artifact.bin && echo UPLOAD-OK
mkdir out
buildkite-agent artifact download artifact.bin out && echo "downloaded $(sha256sum out/artifact.bin | cut -d' ' -f1)"
`
	// A timeout kills the docker CLI, not the container, so the container
	// is named and removed whatever happens.
	name := "s3spike-agent-" + randomHex(4)
	defer func() { _, _ = docker(context.Background(), "rm", "-f", name) }()
	out, runErr := docker(ctx, "run", "--rm", "--name", name, "--network", h.network,
		"--add-host", "host.docker.internal:host-gateway", "--entrypoint", "sh",
		"-e", "BUILDKITE_AGENT_ACCESS_TOKEN=spike",
		"-e", "BUILDKITE_AGENT_ENDPOINT=http://host.docker.internal:"+port+"/v3",
		"-e", "BUILDKITE_JOB_ID=0190d0d0-0000-7000-8000-000000000001",
		"-e", "BUILDKITE_BUILD_ID=0190d0d0-0000-7000-8000-000000000002",
		agentImage, "-c", script)

	r := FormResult{Form: f}
	r.Upload = strings.Contains(out, "UPLOAD-OK")
	var uploadedSum, downloadedSum string
	for line := range strings.Lines(out) {
		if v, ok := strings.CutPrefix(strings.TrimSpace(line), "uploaded "); ok {
			uploadedSum = v
		}
		if v, ok := strings.CutPrefix(strings.TrimSpace(line), "downloaded "); ok {
			downloadedSum = v
		}
	}
	r.Download = r.Upload && downloadedSum != "" && downloadedSum == uploadedSum

	// The object must be in the store, whole.
	st.mu.Lock()
	var keys []string
	for _, a := range st.artifacts {
		if a.Finished {
			keys = append(keys, a.Key)
		}
	}
	errs := append([]string(nil), st.errs...)
	st.mu.Unlock()
	if r.Upload {
		if len(keys) != 1 {
			r.Upload = false
			errs = append(errs, fmt.Sprintf("%d artifacts finished, want 1", len(keys)))
		} else if n, err := h.size(ctx, keys[0]); err != nil || n != artifactSize {
			r.Upload = false
			errs = append(errs, fmt.Sprintf("stored size %d, want %d: %v", n, artifactSize, err))
		}
	}
	if !r.Upload || !r.Download || runErr != nil {
		r.Log = tail(strings.TrimSpace(out), 12)
		if len(errs) > 0 {
			r.Log += "\nstub: " + errs[0]
			if len(errs) > 1 {
				r.Log += fmt.Sprintf("\nstub: and %d more", len(errs)-1)
			}
		}
	}
	return r
}
