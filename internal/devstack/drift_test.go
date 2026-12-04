package devstack_test

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/devstack"
	"github.com/steading-ai/thresh/internal/testsupport"
)

var _ = Describe("Stale services", Label(testsupport.Unit, testsupport.Req(34)), func() {
	current := map[string]string{"dynamodb": "a1", "sqs": "b1", "reactor": "c1"}

	It("names no service whose every container has the current hash", func() {
		Expect(devstack.Stale(current, map[string][]string{"dynamodb": {"a1"}, "reactor": {"c1", "c1"}})).To(BeEmpty())
	})

	It("names, sorted, each service with a container of another hash or none", func() {
		Expect(devstack.Stale(current, map[string][]string{
			"sqs":      {"b0"},
			"reactor":  {"c1", ""},
			"dynamodb": {"a1"},
		})).To(Equal([]string{"reactor", "sqs"}))
	})

	It("leaves a service the Compose files no longer name to Compose", func() {
		Expect(devstack.Stale(current, map[string][]string{"retired": {"z9"}})).To(BeEmpty())
	})
})

var _ = Describe("A reused stack", Label(testsupport.Integration, testsupport.Req(34)), Ordered, func() {
	var root, project string

	BeforeAll(func(ctx SpecContext) {
		var err error
		root, err = devstack.Root()
		Expect(err).NotTo(HaveOccurred())
		project = devstack.NewProject()
		DeferCleanup(devstack.Down, root, project)
		_, err = devstack.Up(ctx, root, project, devstack.Mode{})
		Expect(err).NotTo(HaveOccurred())
	})

	It("shows no drift while its containers match compose.yaml", func(ctx SpecContext) {
		Expect(devstack.CheckDrift(ctx, root, project, devstack.Mode{})).To(Succeed())
	})

	It("names a service recreated from another definition, and Ensure refuses to start profiles on it", func(ctx SpecContext) {
		override := filepath.Join(GinkgoT().TempDir(), "override.yaml")
		Expect(os.WriteFile(override, []byte("services:\n  shim-timers:\n    environment:\n      THRESH_DRIFT_PROBE: \"1\"\n"), 0o644)).To(Succeed())
		recreate := exec.CommandContext(ctx, "docker-compose", "--project-name", project,
			"--file", filepath.Join(root, "compose.yaml"), "--file", override, "up", "--detach", "--no-deps", "shim-timers")
		recreate.Dir = root
		out, err := recreate.CombinedOutput()
		Expect(err).NotTo(HaveOccurred(), "%s", out)

		err = devstack.CheckDrift(ctx, root, project, devstack.Mode{})
		var drift *devstack.DriftError
		Expect(errors.As(err, &drift)).To(BeTrue(), "%v", err)
		Expect(drift.Services).To(Equal([]string{"shim-timers"}))
		Expect(err.Error()).To(ContainSubstring("THRESH_PROJECT=" + project + " mise run dev:down"))

		err = devstack.Ensure(ctx, root, project, devstack.Mode{}, "compactor")
		Expect(errors.As(err, &drift)).To(BeTrue(), "%v", err)
	})
})
