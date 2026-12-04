// Package stack gives integration suites a local Compose stack
// (internal/devstack). Call Use from a BeforeSuite:
//
//	var endpoints devstack.Endpoints
//	var _ = BeforeSuite(func(ctx SpecContext) { endpoints = stack.Use(ctx) })
//
// It reuses the stack THRESH_PROJECT names, or else the one `mise run
// dev:up` last started in this checkout. With neither, it starts a stack
// for the suite and removes it when the suite ends. A suite that needs a
// Compose profile's services, such as the compactor's, names the profile,
// and Use starts any of them the stack it reuses isn't running.
package stack

import (
	"context"
	"os"
	"slices"
	"sync"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	"github.com/steading-ai/thresh/internal/devstack"
)

// reused holds, for this process, the stack Use found running and the
// profiles it has ensured, so a suite calling Use before each spec asks
// Docker once rather than per spec.
var reused struct {
	sync.Mutex
	project  string
	e        devstack.Endpoints
	profiles []string
}

// Use returns the endpoints of the suite's stack, starting one if needed,
// with profiles' services running.
func Use(ctx context.Context, profiles ...string) devstack.Endpoints {
	ginkgo.GinkgoHelper()
	root, err := devstack.Root()
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	project := os.Getenv("THRESH_PROJECT")
	if project == "" {
		project, _ = devstack.Current(root)
	}
	if project != "" {
		reused.Lock()
		defer reused.Unlock()
		if reused.project != project {
			e, err := devstack.Load(root, project)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			running, err := devstack.Running(ctx, root, project, e.Mode)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(running).To(gomega.BeTrue(),
				"stack %s is recorded in .thresh but not running; remove it with THRESH_PROJECT=%s mise run dev:down", project, project)
			gomega.Expect(devstack.CheckDrift(ctx, root, project, e.Mode)).To(gomega.Succeed())
			reused.project, reused.e, reused.profiles = project, e, nil
		}
		var missing []string
		for _, p := range profiles {
			if !slices.Contains(reused.profiles, p) {
				missing = append(missing, p)
			}
		}
		gomega.Expect(devstack.Ensure(ctx, root, project, reused.e.Mode, missing...)).To(gomega.Succeed())
		reused.profiles = append(reused.profiles, missing...)
		return reused.e
	}

	project = devstack.NewProject()
	ginkgo.DeferCleanup(func(ctx context.Context) {
		gomega.Expect(devstack.Down(ctx, root, project)).To(gomega.Succeed())
	})
	e, err := devstack.Up(ctx, root, project, devstack.Mode{}, profiles...)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	return e
}
