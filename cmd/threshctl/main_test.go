package main

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/steading-ai/workshop/testkit"

	"github.com/steading-ai/thresh/internal/adapters/provision"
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
			Expect(stderr.String()).To(ContainSubstring("usage: threshctl seed"))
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
	)

	It("fails a file it can't read before reaching any table", func() {
		var stderr bytes.Buffer
		Expect(run(context.Background(), []string{"seed", "-table", "none", "testdata/missing.yaml"}, strings.NewReader(""), &bytes.Buffer{}, &stderr)).To(Equal(1))
		Expect(stderr.String()).To(ContainSubstring("missing.yaml"))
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
		Expect(stderr.String()).To(ContainSubstring("1 counters drifted"))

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
