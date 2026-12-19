// Package testsupport holds what every Thresh spec shares: the label
// vocabulary from AGENTS.md, the guard that keeps unit specs off the
// network, and the wrapping that has a job upload a pipeline, which the
// e2e and aws suites' Milestone 2 specs both submit.
package testsupport

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strconv"

	"github.com/onsi/ginkgo/v2"
)

// The test labels. Every spec carries exactly one of them.
const (
	Unit        = "unit"        // no container runtime
	Integration = "integration" // emulators in the Compose stack
	E2E         = "e2e"         // the real pinned agent
	Load        = "load"        // synthetic agents at scale
	Acceptance  = "acceptance"  // milestone demonstrations
	AWS         = "aws"         // a deployment in AWS, through THRESH_AWS_PROFILE
)

// Docs marks a spec, besides its label above, as one that checks a
// document of the repository.
const Docs = "docs"

// Smoke marks an aws spec, besides its label, as one of the quick checks
// that a deployment's basic paths work.
const Smoke = "smoke"

// EC2Scope marks an aws spec, besides its label, as the one that shows an
// EC2 environment's bootstrap identity reads only its own acquisition
// token. It launches instances, so it costs a little and takes minutes.
const EC2Scope = "ec2scope"

// EC2 marks an aws spec, besides its label, as one that runs a job on an
// EC2 environment the deployment's ec2 backend launches. It needs a
// deployment whose backend is ec2 and an environment image built for the
// arch; it costs a Spot instance for minutes.
const EC2 = "ec2"

// Signing marks an aws spec, besides its label, as the one that signs and
// attests an image with a KMS key from a job on an EC2 environment, through
// workload identity (docs/signing.md). It needs what EC2 needs, an amd64
// image, and a key whose policy admits the spec's pipeline; it costs two
// Spot instances for minutes.
const Signing = "signing"

// Req is the label naming requirement Rn of docs/requirements.md.
func Req(n int) string { return "req:R" + strconv.Itoa(n) }

// Op is the label naming an operation of docs/specs/coverage-manifest.yaml,
// such as "job.acquire".
func Op(id string) string { return "op:" + id }

// ErrNetworkForbidden is returned by every dial a unit spec attempts.
var ErrNetworkForbidden = errors.New("testsupport: unit specs may not use the network")

// ForbidNetwork makes the default HTTP transport and the default resolver
// fail for the rest of the current spec, and restores them afterwards. Call
// it from a BeforeEach in unit suites. Code that builds its own dialer is
// not covered; such code belongs in integration specs.
func ForbidNetwork() {
	ginkgo.DeferCleanup(blockNetwork())
}

// blockNetwork swaps in the failing transport and resolver and returns the
// function that puts the originals back.
func blockNetwork() (restore func()) {
	dial := func(context.Context, string, string) (net.Conn, error) {
		return nil, ErrNetworkForbidden
	}

	transport := http.DefaultTransport
	if t, ok := transport.(*http.Transport); ok {
		blocked := t.Clone()
		blocked.DialContext = dial
		blocked.Proxy = nil
		http.DefaultTransport = blocked
	}
	resolver := net.DefaultResolver
	net.DefaultResolver = &net.Resolver{PreferGo: true, Dial: dial}

	return func() {
		http.DefaultTransport = transport
		net.DefaultResolver = resolver
	}
}

// Streaming marks an aws spec, besides its label, as the one that holds a
// server-streaming procedure open through the deployment's REST API
// stream mapping for longer than its idle timeout. It takes about seven
// minutes and costs a few Lambda seconds.
const Streaming = "streaming"

// Ingress marks an aws spec, besides its label, as one that proves how the
// deployment's API Gateway delivers requests to its functions: encoded
// bodies, escaped paths and payload limits (docs/local-limitations.md).
// It runs one synthetic job and costs a few Lambda seconds.
const Ingress = "ingress"

// Dataplane marks an aws spec, besides its label, as one that proves on
// AWS a data-plane or IAM behaviour the emulators can't show
// (docs/local-limitations.md). It costs a few API calls.
const Dataplane = "dataplane"

// Idle marks an aws acceptance spec, besides its labels, as the one that
// waits out an idle window once the work drains and checks that no
// function is invoked, no instance of the deployment runs and the
// reconciler's schedule doesn't exist through it (R17). It takes about 25
// minutes and the window, 30 minutes unless THRESH_AWS_IDLE_MINUTES says
// otherwise.
const Idle = "idle"
