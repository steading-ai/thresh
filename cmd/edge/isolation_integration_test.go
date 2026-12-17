package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/buildkite/agent/v4/api"
	"github.com/buildkite/agent/v4/logger"
	"github.com/google/uuid"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/adapters/blobs"
	"github.com/steading-ai/thresh/internal/adapters/secrets"
	"github.com/steading-ai/thresh/internal/compat"
	"github.com/steading-ai/thresh/internal/creds"
	domainbuild "github.com/steading-ai/thresh/internal/domain/build"
	"github.com/steading-ai/thresh/internal/domain/cache"
	"github.com/steading-ai/thresh/internal/domain/cancel"
	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/ids"
	"github.com/steading-ai/thresh/internal/domain/logs"
	"github.com/steading-ai/thresh/internal/domain/secret"
	domainstate "github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/edge"
	edgeannotations "github.com/steading-ai/thresh/internal/edge/annotations"
	edgeartifacts "github.com/steading-ai/thresh/internal/edge/artifacts"
	edgecache "github.com/steading-ai/thresh/internal/edge/cache"
	"github.com/steading-ai/thresh/internal/edge/jobs"
	edgelogs "github.com/steading-ai/thresh/internal/edge/logs"
	edgemetadata "github.com/steading-ai/thresh/internal/edge/metadata"
	edgeoidc "github.com/steading-ai/thresh/internal/edge/oidc"
	edgepipelines "github.com/steading-ai/thresh/internal/edge/pipelines"
	edgesecrets "github.com/steading-ai/thresh/internal/edge/secrets"
	edgesteps "github.com/steading-ai/thresh/internal/edge/steps"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
)

// The cross-references a row attempts, from job J1 of build A1 of
// pipeline A (docs/security.md "Isolation").
const (
	// sameBuild is job J2, or build A1 itself, or a step of it.
	sameBuild = "another job of the same build"
	// otherBuild is job K of build A2, of the same pipeline.
	otherBuild = "a job of another build of the same pipeline"
	// otherPipeline is job L of build B1, of pipeline B.
	otherPipeline = "a job of another pipeline"
	// missing is a job, build and step that don't exist.
	missing = "a job that doesn't exist"
)

// crossReferences are the kinds every row of a job-addressed operation
// attempts, in order.
var crossReferences = []string{sameBuild, otherBuild, otherPipeline, missing}

// target is what a cross-reference names: a job, its build, a step of the
// build by key, and objects the fixture made there.
type target struct {
	job, build, step string
	// upload is a pipeline upload's UUID, artifact an artifact's ID and
	// cacheAddress an entry's address, each made by the target's job.
	upload, artifact string
	cacheAddress     cache.Address
	// cacheUpload is a cache upload the target's job created and never
	// committed.
	cacheUpload string
}

// outcome is what a row expects. A refusal has a status and message, and
// its target is unchanged; a permitted cross-reference names the
// docs/security.md rule that permits it, and expects a 2xx unless status
// says otherwise.
type outcome struct {
	status  int
	message string
	rule    string
	// scoped marks a permitted request that acts in the caller's own
	// scope alone, so the target, outside it, is unchanged.
	scoped bool
}

// refused expects status and message, the same for a target that exists
// and one that doesn't.
func refused(status int, message string) outcome { return outcome{status: status, message: message} }

// permitted expects the call to succeed by rule.
func permitted(rule string) outcome { return outcome{rule: rule} }

// operation is one supported job-token operation: how the agent calls it
// against a target, and what each cross-reference expects.
type operation struct {
	id string
	// variant names a second row of one operation, such as another path
	// form; empty for the first.
	variant string
	call    func(ctx context.Context, c *api.Client, t target)
	// agent is the answer to an agent token of an environment holding no
	// job: the router's wrong-kind 401 unless the route admits agent
	// tokens, when it is the route's refusal of a job the environment
	// doesn't hold.
	agent outcome
	// expect is each cross-reference's outcome; one absent isn't
	// attempted, and selfScoped says why an operation has none.
	expect     map[string]outcome
	selfScoped string
}

// name is the row's Describe text.
func (o operation) name() string {
	if o.variant == "" {
		return o.id
	}
	return o.id + " (" + o.variant + ")"
}

// The refusals the edge answers, each package with its own message.
var (
	jobForbidden        = refused(http.StatusForbidden, jobs.MsgForbidden)
	logForbidden        = refused(http.StatusForbidden, edgelogs.MsgForbidden)
	uploadForbidden     = refused(http.StatusForbidden, edgepipelines.MsgForbidden)
	artifactForbidden   = refused(http.StatusForbidden, edgeartifacts.MsgForbidden)
	metaDataForbidden   = refused(http.StatusForbidden, edgemetadata.MsgForbidden)
	annotationForbidden = refused(http.StatusForbidden, edgeannotations.MsgForbidden)
	stepForbidden       = refused(http.StatusForbidden, edgesteps.MsgForbidden)
	oidcForbidden       = refused(http.StatusForbidden, edgeoidc.MsgForbidden)
	noSecret            = refused(http.StatusNotFound, edgesecrets.MsgUnavailable)
	cacheMiss           = refused(http.StatusNotFound, edgecache.MsgEntryNotFound)
	cacheNoUpload       = refused(http.StatusNotFound, edgecache.MsgUploadNotFound)
	invalidCredential   = refused(http.StatusUnauthorized, edge.MsgInvalidCredential)
	wrongCredential     = refused(http.StatusUnauthorized, edge.MsgWrongCredential)
)

// The rules of docs/security.md "Isolation" that permit a cross-reference.
const (
	ruleBuildMetaData   = "2. its own build: meta-data through jobs/{id}/data/* with any job of its build, or builds/{id}/data/* with its build"
	ruleBuildArtifacts  = "2. its own build: artifact search across the build"
	ruleBuildSteps      = "2. its own build: step.get, step.update and step.cancel on steps of the build"
	ruleBuildCancel     = "2. its own build: build.cancel of the build"
	ruleBuildAnnotation = "2. its own build: build-scoped annotations"
	rulePipelineCache   = "4. its pipeline's cache scope, which crosses builds of one pipeline"
)

// cacheScoped is a cache request naming another pipeline's entry: it acts
// on the caller's own pipeline's scope, where that address holds nothing
// of the other's, and leaves the other's entry as it was.
var cacheScoped = outcome{rule: "4. its pipeline's cache scope, which the server derives from the job, never from the request", scoped: true}

// unchangedState is everything of a target build and job that a refused
// request could change, read through the domain layer.
type unchangedState struct {
	Snapshot    any
	MetaData    map[string]string
	Annotations any
	Artifacts   any
	Log         []byte
	Cache       any
	CacheUpload any
	Errors      []string
}

// recorder keeps the last response the agent's client received, its body
// read and put back.
type recorder struct {
	next   http.RoundTripper
	status int
	header http.Header
	body   []byte
}

func (r *recorder) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := r.next.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	b, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		return nil, err
	}
	r.status, r.header, r.body = resp.StatusCode, resp.Header, b
	resp.Body = io.NopCloser(bytes.NewReader(b))
	return resp, nil
}

// bearer sets the agent scheme's Authorization header on every request.
type bearer struct {
	next  http.RoundTripper
	token string
}

func (b bearer) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	req.Header.Set("Authorization", "Token "+b.token)
	return b.next.RoundTrip(req)
}

// isolationSecret is the key each pipeline of the suite holds a secret
// under.
const isolationSecret = "ISOLATION"

// isolationPipelines seeds pipelines A and B, named by run, in one
// cluster, so they share its cache registry and differ only in pipeline,
// on a queue of synthetic agents, which acquire and start their jobs
// through the stack's edge.
func isolationPipelines(run string) string {
	return fmt.Sprintf(`
global: {environments: 10, spending_micros: 1000000}
clusters:
  - name: isolation-%[1]s
    queues:
      - {key: synthetic, default: true, backend: synthetic, image: synthetic, milli_cpu: 100, memory_mib: 64, arch: arm64}
pipelines:
  - {slug: isolation-a-%[1]s, cluster: isolation-%[1]s, repository: git://git/fixture.git, default_branch: main}
  - {slug: isolation-b-%[1]s, cluster: isolation-%[1]s, repository: git://git/fixture.git, default_branch: main}
`, run)
}

// isolationBuild runs one job per key, each of which runs for ten minutes
// logging nothing, so its log and state hold still while specs probe them;
// each step is keyed so a step route can name it.
func isolationBuild(keys ...string) string {
	var b strings.Builder
	b.WriteString("steps:\n")
	for _, k := range keys {
		fmt.Fprintf(&b, "  - {key: %s, command: \"synthetic:normal:600s:0bps\"}\n", k)
	}
	return b.String()
}

var _ = Describe("One job's credentials against every other job's state", Ordered, ContinueOnFailure, Label(testsupport.Integration, "isolation", testsupport.Req(25)), func() {
	var (
		w        wiredEdge
		snapshot func(ctx context.Context, build string) (any, error)
		metadata items.MetaDataStore
		notes    items.Annotations
		arts     items.Artifacts
		logRead  *logs.Service
		caches   *cache.Service
		// cacheStore reads a cache upload, which no use case returns.
		cacheStore items.Caches
		jobStore   items.Jobs
		canceler   *cancel.Service

		// j1 is the job every cross-reference is made from, and finished
		// a job of its build that has an outcome.
		j1, finished    target
		j1Token         string
		finishedToken   string
		agentToken      string
		targets         = map[string]target{}
		tokens          = map[string]string{}
		permittedCancel target
	)

	submit := func(ctx context.Context, pipeline string, keys ...string) domainbuild.Submitted {
		GinkgoHelper()
		u := &domainbuild.Submitter{Store: items.Submissions{Table: w.table}, NewID: func() string { return ids.ULID(time.Now()) }}
		out, err := u.Submit(ctx, domainbuild.Submission{PipelineSlug: pipeline, Branch: "main", Message: "isolation_integration_test.go", YAML: isolationBuild(keys...)})
		Expect(err).NotTo(HaveOccurred())
		Expect(out.JobIDs).To(HaveLen(len(keys)))
		DeferCleanup(func(ctx SpecContext) {
			Expect(canceler.CancelBuild(ctx, out.BuildID, domainbuild.Cancel{Reason: "spec ended", Actor: "isolation_integration_test.go"}, nil)).To(Succeed())
		})
		return out
	}

	// client is the agent's API client for token, recording each answer.
	client := func(token string) (*api.Client, *recorder) {
		rec := &recorder{next: bearer{next: http.DefaultTransport, token: token}}
		return api.NewClient(logger.Discard, api.Config{
			Endpoint: w.srv.URL + edge.Base + "/", Token: token,
			HTTPClient: &http.Client{Transport: rec},
		}), rec
	}

	// seed makes, as t's own job with its own token, the objects a
	// cross-reference to t names: meta-data, an annotation, an artifact,
	// a pipeline upload and a cache entry.
	seed := func(ctx context.Context, t *target, token string) {
		GinkgoHelper()
		c, rec := client(token)
		_, err := c.SetMetaData(ctx, t.job, &api.MetaData{Key: "isolation", Value: t.job})
		Expect(err).NotTo(HaveOccurred(), string(rec.body))
		_, err = c.Annotate(ctx, t.job, &api.Annotation{Body: "seeded", Context: "isolation", Style: "info"})
		Expect(err).NotTo(HaveOccurred(), string(rec.body))
		created, _, err := c.CreateArtifacts(ctx, t.job, &api.ArtifactBatch{
			ID: ids.ULID(time.Now()), Artifacts: []*api.Artifact{{Path: "seeded.txt", AbsolutePath: "/tmp/seeded.txt", GlobPath: "seeded.txt", FileSize: 1, Sha1Sum: strings.Repeat("a", 40), Sha256Sum: strings.Repeat("a", 64)}},
		})
		Expect(err).NotTo(HaveOccurred(), string(rec.body))
		t.artifact = created.ArtifactIDs[0]
		t.upload = uuid.NewString()
		_, err = c.UploadPipeline(ctx, t.job, &api.PipelineChange{UUID: t.upload, Pipeline: map[string]any{"steps": []any{map[string]any{"command": "true"}}}})
		Expect(err).NotTo(HaveOccurred(), string(rec.body))
		t.cacheAddress = cache.Address{Paths: []string{"node_modules"}, Key: []cache.KeyPart{{Value: "isolation-" + t.job, Mandatory: true}}}
		up, err := caches.Create(ctx, t.job, cache.DefaultSlug, cache.Create{Address: t.cacheAddress, Blobs: []cache.Blob{{Algorithm: "sha256", Digest: strings.Repeat("ab", 32), FileSize: 1, Compression: "zip"}}, Platform: "linux/arm64"})
		Expect(err).NotTo(HaveOccurred())
		Expect(caches.Commit(ctx, t.job, cache.DefaultSlug, up.ID)).To(Succeed())
		_, err = caches.Peek(ctx, t.job, cache.DefaultSlug, t.cacheAddress)
		Expect(err).NotTo(HaveOccurred(), "the target's own entry is a hit")
		pending, err := caches.Create(ctx, t.job, cache.DefaultSlug, cache.Create{
			Address:  cache.Address{Paths: []string{"node_modules"}, Key: []cache.KeyPart{{Value: "isolation-pending-" + t.job, Mandatory: true}}},
			Blobs:    []cache.Blob{{Algorithm: "sha256", Digest: strings.Repeat("ef", 32), FileSize: 1, Compression: "zip"}},
			Platform: "linux/arm64",
		})
		Expect(err).NotTo(HaveOccurred())
		t.cacheUpload = pending.ID
	}

	// state reads everything of t a refused request could change.
	state := func(ctx context.Context, t target) unchangedState {
		GinkgoHelper()
		var s unchangedState
		note := func(err error) {
			if err != nil {
				s.Errors = append(s.Errors, err.Error())
			}
		}
		var err error
		s.Snapshot, err = snapshot(ctx, t.build)
		note(err)
		keys, err := metadata.Keys(ctx, t.build)
		note(err)
		s.MetaData = map[string]string{}
		for _, k := range keys {
			v, err := metadata.Get(ctx, t.build, k)
			note(err)
			s.MetaData[k] = v
		}
		s.Annotations, err = notes.List(ctx, t.build)
		note(err)
		s.Artifacts, err = arts.Artifacts(ctx, t.build)
		note(err)
		p, err := logRead.Read(ctx, t.job, 0, 1<<20)
		note(err)
		s.Log = p.Data
		if len(t.cacheAddress.Key) > 0 {
			s.Cache, err = caches.Peek(ctx, t.job, cache.DefaultSlug, t.cacheAddress)
			note(err)
		}
		if t.cacheUpload != "" {
			s.CacheUpload, err = cacheStore.Upload(ctx, t.cacheUpload)
			note(err)
		}
		return s
	}

	BeforeAll(func(ctx SpecContext) {
		w = wireWith(ctx, func(s *settings) {
			s.OIDCIssuer, s.OIDCInsecure = "http://shim-gateway:8080", true
		}, "edge", "api", "reactor", "synthetic")
		bucket, err := blobs.Open(ctx, w.s.Bucket, true, "")
		Expect(err).NotTo(HaveOccurred())
		b := items.Builds{Table: w.table, Blobs: bucket}
		snapshot = func(ctx context.Context, build string) (any, error) { return b.Snapshot(ctx, build) }
		metadata, notes, arts = items.MetaDataStore{Table: w.table}, items.Annotations{Table: w.table}, items.Artifacts{Table: w.table}
		logRead = &logs.Service{Store: items.Logs{Table: w.table}, Blobs: bucket}
		cacheStore = items.Caches{Table: w.table}
		caches = &cache.Service{Store: cacheStore, Retention: cache.DefaultRetention}
		canceler = &cancel.Service{Store: b}

		run := strings.ToLower(ids.ULID(time.Now()))
		pipelineA, pipelineB := "isolation-a-"+run, "isolation-b-"+run
		f, err := config.Parse([]byte(isolationPipelines(run)))
		Expect(err).NotTo(HaveOccurred())
		cfg := items.Config{Table: w.table}
		Expect((&config.Service{Store: cfg}).Seed(ctx, f)).To(Succeed())
		pipelineIDs := map[string]string{}
		Eventually(ctx, func(g Gomega) {
			for _, slug := range []string{pipelineA, pipelineB} {
				p, err := cfg.PipelineSlugged(ctx, slug)
				g.Expect(err).NotTo(HaveOccurred())
				qs, err := cfg.Queues(ctx, p.ClusterID)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(qs).NotTo(BeEmpty())
				pipelineIDs[slug] = p.ID
			}
		}).WithTimeout(10 * time.Second).Should(Succeed())

		// Each pipeline holds the secret the rows ask for, so a refusal
		// is the cross-reference's, never a missing key's.
		values, err := secrets.Open(ctx)
		Expect(err).NotTo(HaveOccurred())
		vault := &secret.Service{Values: values, Meta: items.Secrets{Table: w.table}}
		for _, slug := range []string{pipelineA, pipelineB} {
			scope := secret.Scope{Kind: secret.Pipeline, ID: pipelineIDs[slug]}
			Expect(vault.Put(ctx, scope, isolationSecret, "value-of-"+slug)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) { Expect(vault.Delete(ctx, scope, isolationSecret, nil)).To(Succeed()) })
		}

		a1 := submit(ctx, pipelineA, "own", "sibling", "spare", "done")
		a2 := submit(ctx, pipelineA, "other-build")
		b1 := submit(ctx, pipelineB, "other-pipeline")
		j1 = target{job: a1.JobIDs[0], build: a1.BuildID, step: "own"}
		targets[sameBuild] = target{job: a1.JobIDs[1], build: a1.BuildID, step: "sibling"}
		targets[otherBuild] = target{job: a2.JobIDs[0], build: a2.BuildID, step: "other-build"}
		targets[otherPipeline] = target{job: b1.JobIDs[0], build: b1.BuildID, step: "other-pipeline"}
		targets[missing] = target{job: ids.ULID(time.Now()), build: ids.ULID(time.Now()), step: "no-such-step"}
		permittedCancel = target{job: a1.JobIDs[2], build: a1.BuildID, step: "spare"}
		finished = target{job: a1.JobIDs[3], build: a1.BuildID, step: "done"}

		// Each job runs on its synthetic agent, and a spec acts as the job
		// with a token issued, as acquire issues one, for the job and the
		// environment that runs it.
		jobStore = items.Jobs{Table: w.table}
		issue := func(t target) string {
			GinkgoHelper()
			var envID string
			Eventually(ctx, func(g Gomega) {
				j, err := jobStore.Job(ctx, t.job)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(j.State).To(Equal(domainstate.JobRunning))
				envID = j.EnvID
			}).WithTimeout(3 * time.Minute).WithPolling(time.Second).Should(Succeed())
			token, err := w.tokens.IssueJob(ctx, envID, t.job)
			Expect(err).NotTo(HaveOccurred())
			return token
		}
		j1Token = issue(j1)
		// The objects a request about j1 or finished names exist nowhere,
		// so a refused request is refused for its credential alone.
		for _, t := range []*target{&j1, &finished} {
			t.upload, t.artifact = uuid.NewString(), ids.ULID(time.Now())
		}
		for _, k := range []string{sameBuild, otherBuild, otherPipeline} {
			t := targets[k]
			tokens[k] = issue(t)
			seed(ctx, &t, tokens[k])
			targets[k] = t
		}
		missingTarget := targets[missing]
		missingTarget.upload, missingTarget.artifact = uuid.NewString(), ids.ULID(time.Now())
		missingTarget.cacheAddress = cache.Address{Paths: []string{"node_modules"}, Key: []cache.KeyPart{{Value: "isolation-missing", Mandatory: true}}}
		missingTarget.cacheUpload = ids.ULID(time.Now())
		targets[missing] = missingTarget

		// The finished job's token: the job is canceled, its agent
		// finishes it, and the reactor revokes its tokens.
		finishedToken = issue(finished)
		Expect(canceler.CancelJob(ctx, finished.job, domainbuild.Cancel{Reason: "finished", Actor: "isolation_integration_test.go"})).To(Succeed())
		Eventually(ctx, func(g Gomega) {
			j, err := jobStore.Job(ctx, finished.job)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(j.State).To(Equal(domainstate.JobCanceled))
		}).WithTimeout(3 * time.Minute).WithPolling(time.Second).Should(Succeed())

		// Its environment's termination then revokes it for finish too
		// (docs/security.md "Credentials").
		Eventually(ctx, func() error {
			_, _, err := w.tokens.ResolveJob(ctx, finishedToken)
			return err
		}).WithTimeout(3 * time.Minute).WithPolling(time.Second).Should(MatchError(creds.ErrTokenRevoked))

		agentToken, err = w.tokens.IssueAgent(ctx, "env-isolation-agent")
		Expect(err).NotTo(HaveOccurred())
	})

	operations := isolationOperations(func() target { return j1 }, func() target { return permittedCancel })

	It("has a row for every supported job-token operation of the coverage manifest", func() {
		manifest, err := compat.LoadManifest("../../docs/specs/coverage-manifest.yaml")
		Expect(err).NotTo(HaveOccurred())
		m, err := compat.LoadMatrix("../../docs/compatibility/matrix.yaml")
		Expect(err).NotTo(HaveOccurred())
		Expect(uncovered(operations, compat.Supported(manifest, m, compat.JobToken))).To(BeEmpty())
	})

	// expectRefusal checks the last answer is want's status and message,
	// in the protocol's error shape.
	expectRefusal := func(rec *recorder, want outcome, what string) {
		GinkgoHelper()
		Expect(rec.status).To(Equal(want.status), "%s: %s", what, rec.body)
		Expect(rec.header.Get("Content-Type")).To(HavePrefix("application/json"), what)
		var body map[string]any
		Expect(json.Unmarshal(rec.body, &body)).To(Succeed(), "%s: %s", what, rec.body)
		Expect(body).To(HaveKeyWithValue("message", want.message), what)
	}

	// tokenStates are credentials no operation accepts for the target
	// each names: the token of a job whose outcome is known and whose
	// environment is terminated, against its own job; an agent token of
	// an environment that holds no job, and a token that isn't one,
	// against the caller's job.
	tokenStates := []struct {
		name   string
		token  func() string
		target func() target
		// answer is the refusal op gets with the state.
		answer func(op operation) outcome
		// skip is why an operation isn't tried with the state.
		skip map[string]string
	}{
		{
			name: "a finished job's token", token: func() string { return finishedToken }, target: func() target { return finished },
			answer: func(operation) outcome { return invalidCredential },
		},
		{
			name: "an agent token of an environment holding no job", token: func() string { return agentToken }, target: func() target { return j1 },
			answer: func(op operation) outcome {
				if op.agent.status == 0 {
					return wrongCredential
				}
				return op.agent
			},
			skip: map[string]string{"agent.stop": "an agent token stops its own environment's agent, which names no target"},
		},
		{
			name: "a malformed job token", token: func() string { return "bkaj_isolation-not-a-token" }, target: func() target { return j1 },
			answer: func(operation) outcome { return invalidCredential },
		},
	}

	for _, op := range operations {
		Describe(op.name()+" with a credential it doesn't accept", Label(testsupport.Op(op.id)), func() {
			for _, ts := range tokenStates {
				if _, skip := ts.skip[op.id]; skip {
					continue
				}
				want := ts.answer(op)
				It(fmt.Sprintf("refuses %s with %d %q and changes nothing", ts.name, want.status, want.message), func(ctx SpecContext) {
					t := ts.target()
					c, rec := client(ts.token())
					before := state(ctx, t)
					op.call(ctx, c, t)
					expectRefusal(rec, want, ts.name)
					Expect(state(ctx, t)).To(Equal(before), "the target is unchanged")
				})
			}
		})
	}

	It("answers the caller its own secret, so a refused secret row is refused for its job, not a missing key", Label(testsupport.Op("secrets.get")), func(ctx SpecContext) {
		c, rec := client(j1Token)
		got, _, err := c.GetSecret(ctx, &api.GetSecretRequest{Key: isolationSecret, JobID: j1.job})
		Expect(err).NotTo(HaveOccurred(), string(rec.body))
		Expect(got.Value).To(HavePrefix("value-of-isolation-a-"))
	})

	It("answers the caller its own cluster's default cache registry", Label(testsupport.Op("cache.registry.get")), func(ctx SpecContext) {
		c, rec := client(j1Token)
		_, _, err := c.CacheRegistry(ctx, cache.DefaultSlug)
		Expect(err).NotTo(HaveOccurred(), string(rec.body))
		Expect(rec.status).To(Equal(http.StatusOK))
	})

	// effects show a permitted call did what it was permitted to, through
	// the domain layer.
	effects := map[string]func(ctx context.Context, t target){
		"metadata.set": func(ctx context.Context, t target) {
			Expect(metadata.Get(ctx, t.build, "isolation")).To(Equal("intruder"))
		},
		"metadata.set_batch": func(ctx context.Context, t target) {
			Expect(metadata.Get(ctx, t.build, "isolation-batch")).To(Equal("intruder"))
		},
		"annotations.create": func(ctx context.Context, t target) {
			Expect(notes.List(ctx, t.build)).To(ContainElement(HaveField("Context", "isolation-intruder")))
		},
		"step.cancel": func(ctx context.Context, _ target) {
			Eventually(ctx, func(g Gomega) {
				j, err := jobStore.Job(ctx, permittedCancel.job)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(j.State).To(BeElementOf(domainstate.JobCanceling, domainstate.JobCanceled))
			}).WithTimeout(time.Minute).WithPolling(time.Second).Should(Succeed())
		},
	}

	// The rows run in order. The permitted rows of step.cancel and
	// build.cancel, last, end jobs of the caller's own build: every row
	// before them needs its build's state to hold still, and its jobs
	// running.
	for _, op := range operations {
		Describe(op.name(), Label(testsupport.Op(op.id)), func() {
			for _, k := range crossReferences {
				want, ok := op.expect[k]
				if !ok {
					continue
				}
				It(fmt.Sprintf("answers a cross-reference to %s: %s", k, describe(want)), func(ctx SpecContext) {
					t := targets[k]
					c, rec := client(j1Token)
					if want.rule != "" {
						var before unchangedState
						if want.scoped {
							before = state(ctx, t)
						}
						op.call(ctx, c, t)
						Expect(rec.status).To(Equal(cmpStatus(want)), "%s, permitted by %s: %s", k, want.rule, rec.body)
						if want.scoped {
							Expect(state(ctx, t)).To(Equal(before), "the target, outside the caller's scope, is unchanged")
						}
						if effect, ok := effects[op.id]; ok && op.variant == "" {
							effect(ctx, t)
						}
						return
					}
					before := state(ctx, t)
					op.call(ctx, c, t)
					expectRefusal(rec, want, k)
					Expect(state(ctx, t)).To(Equal(before), "the target is unchanged")
				})
			}
		})
	}
})

// describe names a row's outcome.
func describe(o outcome) string {
	if o.rule != "" {
		return "permitted by " + o.rule
	}
	return fmt.Sprintf("refused %d %q", o.status, o.message)
}

// cmpStatus is the status a permitted row expects: 200 unless it says.
func cmpStatus(o outcome) int {
	if o.status != 0 {
		return o.status
	}
	return http.StatusOK
}

// uncovered returns the operations of ids with no row in ops.
func uncovered(ops []operation, ids []string) []string {
	var out []string
	for _, id := range ids {
		if !slices.ContainsFunc(ops, func(o operation) bool { return o.id == id && (len(o.expect) > 0 || o.selfScoped != "") }) {
			out = append(out, id)
		}
	}
	return out
}

// isolationOperations are the supported job-token operations, each called
// as the agent calls it. self is the caller's own job, and spare a step of
// its build that a permitted step cancel may end.
func isolationOperations(self, spare func() target) []operation {
	every := func(o outcome) map[string]outcome {
		return map[string]outcome{sameBuild: o, otherBuild: o, otherPipeline: o, missing: o}
	}
	buildScoped := func(same, denied outcome) map[string]outcome {
		return map[string]outcome{sameBuild: same, otherBuild: denied, otherPipeline: denied, missing: denied}
	}
	now := time.Now().UTC().Format(time.RFC3339)
	return []operation{
		{id: "agent.stop", selfScoped: "the request names no object: a job token reaches only its own environment's agent", call: func(ctx context.Context, c *api.Client, _ target) {
			_, _ = c.Stop(ctx, &api.AgentStopRequest{})
		}},
		{id: "job.start", agent: refused(http.StatusUnauthorized, jobs.MsgNotYours), expect: every(jobForbidden), call: func(ctx context.Context, c *api.Client, t target) {
			_, _ = c.StartJob(ctx, &api.Job{ID: t.job, StartedAt: now})
		}},
		{id: "job.state", agent: refused(http.StatusUnauthorized, jobs.MsgNotYours), expect: every(jobForbidden), call: func(ctx context.Context, c *api.Client, t target) {
			_, _, _ = c.GetJobState(ctx, t.job)
		}},
		{id: "job.finish", agent: refused(http.StatusUnauthorized, jobs.MsgNotYours), expect: every(jobForbidden), call: func(ctx context.Context, c *api.Client, t target) {
			_, _ = c.FinishJob(ctx, &api.Job{ID: t.job, ExitStatus: "0", FinishedAt: now}, nil)
		}},
		{id: "job.promise_failure", agent: jobForbidden, expect: every(jobForbidden), call: func(ctx context.Context, c *api.Client, t target) {
			_, _ = c.PromiseFailure(ctx, t.job, &api.JobPromiseFailureRequest{ExitStatus: 42})
		}},
		{id: "job.errors.capture", agent: jobForbidden, expect: every(jobForbidden), call: func(ctx context.Context, c *api.Client, t target) {
			_, _ = c.CaptureJobError(ctx, t.job, &api.JobCapturedError{Code: "isolation", Message: "x", Timestamp: time.Now(), IdempotencyKey: ids.ULID(time.Now())})
		}},
		{id: "job.update", agent: jobForbidden, expect: every(jobForbidden), call: func(ctx context.Context, c *api.Client, t target) {
			_, _, _ = c.UpdateJob(ctx, t.job, map[string]string{"timeout": "5"})
		}},
		{id: "logs.chunk.upload", agent: refused(http.StatusUnauthorized, edgelogs.MsgNotYours), expect: every(logForbidden), call: func(ctx context.Context, c *api.Client, t target) {
			_, _ = c.UploadChunk(ctx, t.job, &api.Chunk{Data: []byte("intruder\n"), Sequence: 2, Offset: 7, Size: 9})
		}},
		{id: "artifacts.batch.create", agent: artifactForbidden, expect: every(artifactForbidden), call: func(ctx context.Context, c *api.Client, t target) {
			_, _, _ = c.CreateArtifacts(ctx, t.job, &api.ArtifactBatch{ID: ids.ULID(time.Now()), Artifacts: []*api.Artifact{{Path: "intruder.txt", AbsolutePath: "/tmp/intruder.txt", GlobPath: "intruder.txt", FileSize: 1, Sha1Sum: strings.Repeat("b", 40), Sha256Sum: strings.Repeat("b", 64)}}})
		}},
		{id: "artifacts.batch.update", agent: artifactForbidden, expect: every(artifactForbidden), call: func(ctx context.Context, c *api.Client, t target) {
			_, _ = c.UpdateArtifacts(ctx, t.job, []api.ArtifactState{{ID: t.artifact, State: "error"}})
		}},
		{id: "artifacts.search", agent: artifactForbidden, expect: buildScoped(permitted(ruleBuildArtifacts), artifactForbidden), call: func(ctx context.Context, c *api.Client, t target) {
			_, _, _ = c.SearchArtifacts(ctx, t.build, &api.ArtifactSearchOptions{Query: "*"})
		}},
		{id: "pipeline.upload", agent: refused(http.StatusUnauthorized, edgepipelines.MsgNotYours), expect: every(uploadForbidden), call: func(ctx context.Context, c *api.Client, t target) {
			_, _ = c.UploadPipeline(ctx, t.job, &api.PipelineChange{UUID: uuid.NewString(), Pipeline: map[string]any{"steps": []any{map[string]any{"command": "intruder"}}}})
		}},
		{id: "pipeline.upload_status", agent: refused(http.StatusNotFound, edgepipelines.MsgNotFound), expect: every(uploadForbidden), call: func(ctx context.Context, c *api.Client, t target) {
			_, _, _ = c.PipelineUploadStatus(ctx, t.job, t.upload)
		}},
		{id: "metadata.set", agent: metaDataForbidden, expect: buildScoped(outcome{rule: ruleBuildMetaData, status: http.StatusNoContent}, metaDataForbidden), call: func(ctx context.Context, c *api.Client, t target) {
			_, _ = c.SetMetaData(ctx, t.job, &api.MetaData{Key: "isolation", Value: "intruder"})
		}},
		{id: "metadata.set_batch", agent: metaDataForbidden, expect: buildScoped(outcome{rule: ruleBuildMetaData, status: http.StatusNoContent}, metaDataForbidden), call: func(ctx context.Context, c *api.Client, t target) {
			_, _ = c.SetMetaDataBatch(ctx, t.job, &api.MetaDataBatch{Items: []api.MetaData{{Key: "isolation-batch", Value: "intruder"}}})
		}},
		{id: "metadata.get", agent: metaDataForbidden, expect: buildScoped(permitted(ruleBuildMetaData), metaDataForbidden), call: func(ctx context.Context, c *api.Client, t target) {
			_, _, _ = c.GetMetaData(ctx, "job", t.job, "isolation")
		}},
		{id: "metadata.exists", agent: metaDataForbidden, expect: buildScoped(permitted(ruleBuildMetaData), metaDataForbidden), call: func(ctx context.Context, c *api.Client, t target) {
			_, _, _ = c.ExistsMetaData(ctx, "build", t.build, "isolation")
		}},
		{id: "metadata.keys", agent: metaDataForbidden, expect: buildScoped(permitted(ruleBuildMetaData), metaDataForbidden), call: func(ctx context.Context, c *api.Client, t target) {
			_, _, _ = c.MetaDataKeys(ctx, "job", t.job)
		}},
		{id: "metadata.get", variant: "builds/{id}/data", agent: metaDataForbidden, expect: buildScoped(permitted(ruleBuildMetaData), metaDataForbidden), call: func(ctx context.Context, c *api.Client, t target) {
			_, _, _ = c.GetMetaData(ctx, "build", t.build, "isolation")
		}},
		{id: "metadata.exists", variant: "jobs/{id}/data", agent: metaDataForbidden, expect: buildScoped(permitted(ruleBuildMetaData), metaDataForbidden), call: func(ctx context.Context, c *api.Client, t target) {
			_, _, _ = c.ExistsMetaData(ctx, "job", t.job, "isolation")
		}},
		{id: "metadata.keys", variant: "builds/{id}/data", agent: metaDataForbidden, expect: buildScoped(permitted(ruleBuildMetaData), metaDataForbidden), call: func(ctx context.Context, c *api.Client, t target) {
			_, _, _ = c.MetaDataKeys(ctx, "build", t.build)
		}},
		{id: "annotations.create", agent: annotationForbidden, expect: buildScoped(outcome{rule: ruleBuildAnnotation, status: http.StatusNoContent}, annotationForbidden), call: func(ctx context.Context, c *api.Client, t target) {
			_, _ = c.Annotate(ctx, t.job, &api.Annotation{Body: "intruder", Context: "isolation-intruder", Style: "error"})
		}},
		{id: "annotations.remove", agent: annotationForbidden, expect: buildScoped(outcome{rule: ruleBuildAnnotation, status: http.StatusNoContent}, annotationForbidden), call: func(ctx context.Context, c *api.Client, t target) {
			_, _ = c.AnnotationRemove(ctx, t.job, "isolation", "")
		}},
		{id: "step.export", agent: stepForbidden, expect: buildScoped(permitted(ruleBuildSteps), stepForbidden), call: func(ctx context.Context, c *api.Client, t target) {
			_, _, _ = c.StepExport(ctx, t.step, &api.StepExportRequest{Attribute: "label", Build: t.build})
		}},
		{id: "step.export", variant: "no build_id, so the caller's own build", agent: stepForbidden, expect: buildScoped(permitted(ruleBuildSteps), stepForbidden), call: func(ctx context.Context, c *api.Client, t target) {
			_, _, _ = c.StepExport(ctx, t.step, &api.StepExportRequest{Attribute: "label"})
		}},
		{id: "step.update", agent: stepForbidden, expect: buildScoped(permitted(ruleBuildSteps), stepForbidden), call: func(ctx context.Context, c *api.Client, t target) {
			_, _ = c.StepUpdate(ctx, t.step, &api.StepUpdate{IdempotencyUUID: uuid.NewString(), Build: t.build, Attribute: "label", Value: "intruder"})
		}},
		{id: "secrets.get", expect: every(noSecret), call: func(ctx context.Context, c *api.Client, t target) {
			_, _, _ = c.GetSecret(ctx, &api.GetSecretRequest{Key: isolationSecret, JobID: t.job})
		}},
		{id: "oidc.token", expect: every(oidcForbidden), call: func(ctx context.Context, c *api.Client, t target) {
			_, _, _ = c.OIDCToken(ctx, &api.OIDCTokenRequest{Job: t.job})
		}},
		{id: "cache.registry.get", selfScoped: "the registry is the token's own cluster's default, scoped by the server to its job's pipeline (rule 4)", call: func(ctx context.Context, c *api.Client, _ target) {
			_, _, _ = c.CacheRegistry(ctx, cache.DefaultSlug)
		}},
		{id: "cache.entry.peek", expect: map[string]outcome{sameBuild: permitted(rulePipelineCache), otherBuild: permitted(rulePipelineCache), otherPipeline: cacheMiss}, call: func(ctx context.Context, c *api.Client, t target) {
			_, _, _, _ = c.CacheEntryPeekExists(ctx, cache.DefaultSlug, api.CacheEntryPeekReq{TargetPaths: t.cacheAddress.Paths, CacheKey: wireKey(t.cacheAddress)})
		}},
		{id: "cache.entry.retrieve", expect: map[string]outcome{sameBuild: permitted(rulePipelineCache), otherBuild: permitted(rulePipelineCache), otherPipeline: cacheMiss}, call: func(ctx context.Context, c *api.Client, t target) {
			_, _, _, _ = c.CacheEntryRetrieve(ctx, cache.DefaultSlug, api.CacheEntryRetrieveReq{TargetPaths: t.cacheAddress.Paths, CacheKey: wireKey(t.cacheAddress)})
		}},
		{id: "cache.entry.expire", expect: map[string]outcome{otherPipeline: cacheScoped}, call: func(ctx context.Context, c *api.Client, t target) {
			_, _, _ = c.CacheEntryExpire(ctx, cache.DefaultSlug, api.CacheEntryExpireReq{TargetPaths: t.cacheAddress.Paths, CacheKey: wireKey(t.cacheAddress)})
		}},
		{id: "cache.entry.confirm", expect: map[string]outcome{otherPipeline: cacheScoped}, call: func(ctx context.Context, c *api.Client, t target) {
			_, _, _ = c.CacheEntryConfirm(ctx, cache.DefaultSlug, api.CacheEntryConfirmReq{TargetPaths: t.cacheAddress.Paths, CacheKey: wireKey(t.cacheAddress)})
		}},
		{id: "cache.entry.create", expect: map[string]outcome{otherPipeline: cacheScoped}, call: func(ctx context.Context, c *api.Client, t target) {
			_, _, _ = c.CacheEntryCreate(ctx, cache.DefaultSlug, api.CacheEntryCreateReq{TargetPaths: t.cacheAddress.Paths, CacheKey: wireKey(t.cacheAddress), Blobs: []api.CacheBlob{{Digest: api.CacheDigest{Algorithm: "sha256", Value: strings.Repeat("cd", 32)}, FileSize: 1, Compression: "zip"}}, Platform: "linux/arm64"})
		}},
		{id: "cache.entry.commit", expect: map[string]outcome{otherPipeline: cacheNoUpload}, call: func(ctx context.Context, c *api.Client, t target) {
			_, _, _ = c.CacheEntryCommit(ctx, cache.DefaultSlug, api.CacheEntryCommitReq{UploadID: t.cacheUpload})
		}},
		{id: "step.cancel", agent: stepForbidden, expect: buildScoped(permitted(ruleBuildSteps), stepForbidden), call: func(ctx context.Context, c *api.Client, t target) {
			if t.build == self().build {
				t = spare()
			}
			_, _, _ = c.StepCancel(ctx, t.step, &api.StepCancel{Build: t.build})
		}},
		{id: "build.cancel", agent: stepForbidden, expect: buildScoped(permitted(ruleBuildCancel), stepForbidden), call: func(ctx context.Context, c *api.Client, t target) {
			_, _, _ = c.CancelBuild(ctx, t.build)
		}},
	}
}

// wireKey is an address's key as the agent sends it.
func wireKey(a cache.Address) []api.CacheKeyPart {
	out := make([]api.CacheKeyPart, len(a.Key))
	for i, p := range a.Key {
		out[i] = api.CacheKeyPart{Value: p.Value, Mandatory: p.Mandatory}
	}
	return out
}
