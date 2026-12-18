package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/adapters/provision"
	"github.com/steading-ai/thresh/internal/creds/apitoken"
	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

// devFile is the local stack's configuration, relative to this package.
const devFile = "../../config/dev.yaml"

var _ = Describe("threshctl's command line", Label(testsupport.Unit, testsupport.Req(12)), func() {
	BeforeEach(testsupport.ForbidNetwork)

	DescribeTable("refuses with status 2 and its usage",
		func(args ...string) {
			var stderr bytes.Buffer
			Expect(run(context.Background(), args, strings.NewReader(""), &bytes.Buffer{}, &stderr)).To(Equal(2))
			Expect(stderr.String()).To(ContainSubstring("usage: threshctl [-aws] seed"))
		},
		Entry("no command"),
		Entry("an unknown command", "frobnicate"),
		Entry("seed without a file", "seed"),
		Entry("seed with two files", "seed", "a.yaml", "b.yaml"),
		Entry("secret without an action", "secret"),
		Entry("secret with an unknown action", "secret", "show", "-cluster", "c", "K"),
		Entry("secret put without a scope", "secret", "put", "K"),
		Entry("secret put with both scopes", "secret", "put", "-cluster", "c", "-pipeline", "p", "K"),
		Entry("secret delete without a key", "secret", "delete", "-pipeline", "p"),
		Entry("dump with an argument", "dump", "extra"),
		Entry("capacity with an argument", "capacity", "extra"),
		Entry("capacity both watching and auditing", "capacity", "-watch", "1s", "-audit"),
		Entry("token with an argument", "token", "extra"),
		Entry("-aws alone", "-aws"),
	)

	It("refuses a token scope it doesn't know", func() {
		var stderr bytes.Buffer
		Expect(run(context.Background(), []string{"token", "-scopes", "admin"}, strings.NewReader(""), &bytes.Buffer{}, &stderr)).To(Equal(2))
		Expect(stderr.String()).To(ContainSubstring("threshctl token:"))
	})

	// The SDK is pointed at a closed loopback port, so neither run leaves
	// the machine.
	It("uses the local stack with no endpoint set, and the SDK's own configuration with -aws", func() {
		GinkgoT().Setenv("AWS_ENDPOINT_URL_DYNAMODB", "")
		GinkgoT().Setenv("AWS_ENDPOINT_URL", "http://127.0.0.1:1")
		GinkgoT().Setenv("AWS_REGION", "us-east-1")
		GinkgoT().Setenv("AWS_ACCESS_KEY_ID", "test")
		GinkgoT().Setenv("AWS_SECRET_ACCESS_KEY", "test")
		GinkgoT().Setenv("THRESH_PROJECT", "thresh-none-such")
		GinkgoT().Setenv("AWS_PROFILE", "")
		GinkgoT().Setenv("AWS_CONFIG_FILE", "/dev/null")
		GinkgoT().Setenv("AWS_SHARED_CREDENTIALS_FILE", "/dev/null")

		var stderr bytes.Buffer
		Expect(run(context.Background(), []string{"token", "-table", "none"}, strings.NewReader(""), &bytes.Buffer{}, &stderr)).To(Equal(1))
		Expect(stderr.String()).To(ContainSubstring("thresh-none-such"))

		stderr.Reset()
		Expect(run(context.Background(), []string{"-aws", "token", "-table", "none"}, strings.NewReader(""), &bytes.Buffer{}, &stderr)).To(Equal(1))
		Expect(stderr.String()).To(ContainSubstring("127.0.0.1:1"))
		Expect(stderr.String()).NotTo(ContainSubstring("thresh-none-such"))
	})

	It("fails a file it can't read before reaching any table", func() {
		var stderr bytes.Buffer
		Expect(run(context.Background(), []string{"seed", "-table", "none", "testdata/missing.yaml"}, strings.NewReader(""), &bytes.Buffer{}, &stderr)).To(Equal(1))
		Expect(stderr.String()).To(ContainSubstring("missing.yaml"))
	})
})

var _ = Describe("threshctl token against the stack", Label(testsupport.Integration, testsupport.Req(12)), func() {
	It("issues a token into the table whose bearer verifies, with the scope and pipelines it was given", func(ctx SpecContext) {
		e := stack.Use(ctx)
		for _, kv := range e.Env() {
			k, v, _ := strings.Cut(kv, "=")
			GinkgoT().Setenv(k, v)
		}
		db := provision.NewClients(e.Provision(), devstack.Credentials()).DynamoDB
		def := defs.Thresh
		def.Name = testkit.RunName("thresh-token")
		_, err := provision.EnsureTable(ctx, db, def)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) {
			Expect(provision.DropTable(ctx, db, def.Name)).To(Succeed())
		})

		var stdout, stderr bytes.Buffer
		Expect(run(ctx, []string{"token", "-table", def.Name, "-scopes", "read", "-pipeline", "web", "-description", "spec"}, strings.NewReader(""), &stdout, &stderr)).To(Equal(0), stderr.String())
		bearer := strings.TrimSpace(stdout.String())
		Expect(bearer).NotTo(BeEmpty())

		svc := &apitoken.Service{Store: items.APITokens{Table: store.New(db, def.Name)}}
		t, err := svc.Verify(ctx, bearer)
		Expect(err).NotTo(HaveOccurred())
		Expect(t.Scope).To(Equal(apitoken.Read))
		Expect(t.Pipelines).To(Equal([]string{"web"}))
		full, err := svc.Store.Get(ctx, t.ID)
		Expect(err).NotTo(HaveOccurred())
		Expect(full.Description).To(Equal("spec"))
	})
})

var _ = Describe("threshctl seed against the stack", Label(testsupport.Integration, "config", testsupport.Req(12)), func() {
	It("seeds the local stack's file into a table, with the image it is given, and reports its capacity counters and their drift", Label(testsupport.Req(11)), func(ctx SpecContext) {
		e := stack.Use(ctx)
		for _, kv := range e.Env() {
			k, v, _ := strings.Cut(kv, "=")
			GinkgoT().Setenv(k, v)
		}
		db := provision.NewClients(e.Provision(), devstack.Credentials()).DynamoDB
		def := defs.Thresh
		def.Name = testkit.RunName("thresh-seed")
		_, err := provision.EnsureTable(ctx, db, def)
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func(ctx SpecContext) {
			Expect(provision.DropTable(ctx, db, def.Name)).To(Succeed())
		})

		var stdout, stderr bytes.Buffer
		Expect(run(ctx, []string{"seed", "-table", def.Name, "-image", "thresh-agent:built", devFile}, strings.NewReader(""), &stdout, &stderr)).To(Equal(0), stderr.String())
		Expect(stdout.String()).To(ContainSubstring("matches"))

		cfg := items.Config{Table: store.New(db, def.Name)}
		c, err := cfg.ClusterNamed(ctx, "default")
		Expect(err).NotTo(HaveOccurred())
		q, err := cfg.QueueKeyed(ctx, c.ID, "default")
		Expect(err).NotTo(HaveOccurred())
		Expect(q.Template.Image).To(Equal("thresh-agent:built"))
		Expect(q.Default).To(BeTrue())

		stdout.Reset()
		Expect(run(ctx, []string{"dump", "-table", def.Name}, strings.NewReader(""), &stdout, &stderr)).To(Equal(0), stderr.String())
		var deploy map[string]any
		for line := range strings.Lines(stdout.String()) {
			var it map[string]any
			Expect(json.Unmarshal([]byte(line), &it)).To(Succeed(), line)
			Expect(it).To(HaveKey("pk"))
			if it["key"] == "deploy" && it["sk"] == "QUEUE" {
				deploy = it
			}
		}
		Expect(deploy).To(HaveKeyWithValue("workload_identity", true), "the dump holds every item, the deploy queue among them")

		stdout.Reset()
		Expect(run(ctx, []string{"capacity", "-audit", "-table", def.Name}, strings.NewReader(""), &stdout, &stderr)).To(Equal(0), stderr.String())
		var counted counts
		Expect(json.Unmarshal(stdout.Bytes(), &counted)).To(Succeed())
		Expect(counted.Drift).To(BeEmpty())
		Expect(counted.ShareDrift).To(BeEmpty())

		By("an environment no counter accounts for is reported as drift")
		it, err := items.Encode(items.Environment{ID: "E", State: state.EnvBooting, Version: state.First, Holds: []string{"GLOBAL"}})
		Expect(err).NotTo(HaveOccurred())
		Expect(cfg.Table.Create(ctx, it)).To(Succeed())
		stdout.Reset()
		stderr.Reset()
		Expect(run(ctx, []string{"capacity", "-audit", "-table", def.Name}, strings.NewReader(""), &stdout, &stderr)).To(Equal(1))
		Expect(json.Unmarshal(stdout.Bytes(), &counted)).To(Succeed())
		Expect(counted.Environments).NotTo(HaveKey("global"))
		Expect(counted.Drift).To(ConsistOf("environments global: stored 0, expected 1"))
		Expect(counted.ShareDrift).To(BeEmpty())
		Expect(stderr.String()).To(And(ContainSubstring("1 counters drifted"), Not(ContainSubstring("shares drifted"))))

		By("a pipeline's fair share of a queue is listed, and its drift reported apart from the counters'")
		ghost, err := items.Encode(keyedShare{key: items.ShareKey(q.ID, "ghost"), Share: items.Share{Runnable: 2}})
		Expect(err).NotTo(HaveOccurred())
		Expect(cfg.Table.Create(ctx, ghost)).To(Succeed())
		stdout.Reset()
		stderr.Reset()
		Expect(run(ctx, []string{"capacity", "-table", def.Name}, strings.NewReader(""), &stdout, &stderr)).To(Equal(0), stderr.String())
		var listed counts
		Expect(json.Unmarshal(stdout.Bytes(), &listed)).To(Succeed())
		Expect(listed.Shares).To(HaveKeyWithValue(q.ID+"/ghost", share{Runnable: 2}))
		Expect(listed.ShareDrift).To(BeEmpty(), "no audit, no drift")
		stdout.Reset()
		Expect(run(ctx, []string{"capacity", "-audit", "-table", def.Name}, strings.NewReader(""), &stdout, &stderr)).To(Equal(1))
		var audited counts
		Expect(json.Unmarshal(stdout.Bytes(), &audited)).To(Succeed())
		Expect(audited.ShareDrift).To(ConsistOf(fmt.Sprintf("runnable share %s/ghost: stored 2, expected 0", q.ID)))
		Expect(audited.Drift).To(ConsistOf("environments global: stored 0, expected 1"), "the counter's drift, under its own name")
		Expect(stderr.String()).To(And(ContainSubstring("1 counters drifted"), ContainSubstring("1 fair shares drifted")))

		By("watching prints the counters with their limits, a line each interval, until stopped")
		watchCtx, stop := context.WithTimeout(ctx, 1200*time.Millisecond)
		defer stop()
		stdout.Reset()
		stderr.Reset()
		Expect(run(watchCtx, []string{"capacity", "-watch", "300ms", "-table", def.Name}, strings.NewReader(""), &stdout, &stderr)).To(Equal(0), stderr.String())
		lines := slices.Collect(strings.Lines(stdout.String()))
		Expect(len(lines)).To(BeNumerically(">=", 3))
		var watched struct {
			Counters []struct {
				Name  string `json:"name"`
				InUse int    `json:"in_use"`
				Limit int    `json:"limit"`
			} `json:"counters"`
		}
		Expect(json.Unmarshal([]byte(lines[0]), &watched)).To(Succeed())
		Expect(watched.Counters).To(ContainElement(And(HaveField("Name", "global"), HaveField("InUse", 0), HaveField("Limit", 10))))
	})
})

// keyedShare is a share item at key.
type keyedShare struct {
	items.Share
	key store.Key
}

func (s keyedShare) Key() store.Key { return s.key }
