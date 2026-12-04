package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/domain/config"
	"github.com/steading-ai/thresh/internal/domain/state"
	"github.com/steading-ai/thresh/internal/infra/defs"
	"github.com/steading-ai/thresh/internal/store"
	"github.com/steading-ai/thresh/internal/store/items"
	"github.com/steading-ai/thresh/internal/testsupport"
	"github.com/steading-ai/thresh/internal/testsupport/stack"
)

var _ = Describe("thresh-dev against the stack", Label(testsupport.Integration, testsupport.Req(30), testsupport.Req(34)), func() {
	It("unblocks a blocked block step, which passes with its field's value in the build's meta-data", func(ctx SpecContext) {
		e := stack.Use(ctx, "api", "reactor")
		vars := map[string]string{}
		for _, kv := range e.Env() {
			k, v, _ := strings.Cut(kv, "=")
			vars[k] = v
			GinkgoT().Setenv(k, v)
		}
		table, err := store.Open(ctx, store.Options{Table: defs.Thresh.Name})
		Expect(err).NotTo(HaveOccurred())
		f, err := config.Load("../../config/dev.yaml")
		Expect(err).NotTo(HaveOccurred())
		Expect((&config.Service{Store: items.Config{Table: table}}).Seed(ctx, f)).To(Succeed())

		cli := func(args ...string) string {
			GinkgoHelper()
			var out, errOut bytes.Buffer
			Expect(run(ctx, args, func(k string) string { return vars[k] }, &out, &errOut)).To(BeZero(), errOut.String())
			return out.String()
		}
		file := filepath.Join(GinkgoT().TempDir(), "gate.yml")
		Expect(os.WriteFile(file, []byte("steps:\n  - block: Release\n    key: gate\n    fields:\n      - {text: Version, key: release}\n"), 0o600)).To(Succeed())
		buildID := strings.TrimSpace(cli("submit", file))

		builds := items.Builds{Table: table}
		var jobID string
		Eventually(func() state.JobState {
			s, err := builds.Snapshot(ctx, buildID)
			Expect(err).NotTo(HaveOccurred())
			for _, jobs := range s.Jobs {
				for _, j := range jobs {
					jobID = j.ID
					return j.State
				}
			}
			return ""
		}).WithTimeout(30 * time.Second).Should(Equal(state.JobBlocked))

		Expect(cli("unblock", jobID, "-field", "release=v1.2")).To(Equal("unblocked " + jobID + "\n"))
		Eventually(func() state.BuildState {
			s, err := builds.Snapshot(ctx, buildID)
			Expect(err).NotTo(HaveOccurred())
			return s.State
		}).WithTimeout(30 * time.Second).Should(Equal(state.BuildPassed))
		it, err := table.Get(ctx, items.MetaDataKey(buildID, "release"), true)
		Expect(err).NotTo(HaveOccurred())
		m, err := items.Decode[items.MetaData](it)
		Expect(err).NotTo(HaveOccurred())
		Expect(m.Value).To(Equal("v1.2"))

		By("refusing to unblock it again")
		var out, errOut bytes.Buffer
		Expect(run(ctx, []string{"unblock", jobID}, func(k string) string { return vars[k] }, &out, &errOut)).To(Equal(1))
		Expect(errOut.String()).To(ContainSubstring("422"))
	}, SpecTimeout(5*time.Minute))
})
